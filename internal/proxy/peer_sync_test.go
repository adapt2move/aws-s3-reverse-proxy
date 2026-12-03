package proxy

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Kriechi/aws-s3-reverse-proxy/internal/cache"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/listcache"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/listindex"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/peersync"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/peersync/peerpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Two real handlers, each with its own cache, listing fallback and peer
// listener, in front of one object store, synced using gRPC over TLS — the
// deployment internal/peersync is for, minus Kubernetes.

const peerToken = "peer-token-0123456789abcdef"

// pki writes a CA and a server-only certificate it issued for 127.0.0.1.
func pki(t *testing.T) (certFile, keyFile, caFile string) {
	t.Helper()
	dir := t.TempDir()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "peer test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	require.NoError(t, err)
	ca, err := x509.ParseCertificate(caDER)
	require.NoError(t, err)

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	leaf := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "peer"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leaf, ca, &key.PublicKey, caKey)
	require.NoError(t, err)
	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)

	write := func(name, kind string, der []byte) string {
		path := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0o600))
		return path
	}
	return write("tls.crt", "CERTIFICATE", leafDER), write("tls.key", "EC PRIVATE KEY", keyDER), write("ca.crt", "CERTIFICATE", caDER)
}

// peerStore is an object store with one mutable object per key and a switch
// for an outage.
type peerStore struct {
	mu      sync.Mutex
	objects map[string]string
	version int
	down    bool
}

func newPeerStore(u *fakeUpstream) *peerStore {
	s := &peerStore{objects: map[string]string{}}
	u.mu.Lock()
	u.respond = func(w http.ResponseWriter, r *http.Request) { s.serve(w, r, u) }
	u.mu.Unlock()
	return s
}

func (s *peerStore) set(down bool) {
	s.mu.Lock()
	s.down = down
	s.mu.Unlock()
}

func (s *peerStore) put(path, body string) {
	s.mu.Lock()
	s.objects[path] = body
	s.version++
	s.mu.Unlock()
}

func (s *peerStore) serve(w http.ResponseWriter, r *http.Request, u *fakeUpstream) {
	s.mu.Lock()
	down := s.down
	s.mu.Unlock()
	if down {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `<Error><Code>ServiceUnavailable</Code><Message>down</Message></Error>`)
		return
	}
	switch {
	case r.Method == http.MethodPut:
		s.put(r.URL.Path, u.latest().body)
		w.Header().Set("Etag", fmt.Sprintf(`"v%d"`, s.version))
		w.WriteHeader(http.StatusOK)
	case r.Method == http.MethodDelete:
		s.mu.Lock()
		delete(s.objects, r.URL.Path)
		s.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	case r.URL.Query().Has("list-type"):
		prefix := r.URL.Query().Get("prefix")
		var out strings.Builder
		out.WriteString(`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>bucket</Name><Prefix>` + prefix + `</Prefix>`)
		s.mu.Lock()
		for path := range s.objects {
			if key := strings.TrimPrefix(path, "/bucket/"); strings.HasPrefix(key, prefix) {
				out.WriteString(`<Contents><Key>` + key + `</Key><Size>1</Size></Contents>`)
			}
		}
		s.mu.Unlock()
		out.WriteString(`</ListBucketResult>`)
		w.Header().Set("Content-Type", "application/xml")
		_, _ = io.WriteString(w, out.String())
	default:
		s.mu.Lock()
		body, ok := s.objects[r.URL.Path]
		s.mu.Unlock()
		if !ok {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `<Error><Code>NoSuchKey</Code><Message>no</Message></Error>`)
			return
		}
		w.Header().Set("Content-Type", "text/csv")
		w.Header().Set("X-Amz-Meta-Origin", "peer-test")
		w.Header().Set("Etag", fmt.Sprintf(`"%x"`, len(body)))
		http.ServeContent(w, r, "", time.Time{}, strings.NewReader(body))
	}
}

// gate decides which peer requests a pod's listener answers: a path can be
// refused, or held until released.
type gate struct {
	mu      sync.Mutex
	refused map[string]bool
	held    map[string]chan struct{}
	arrived chan string
}

func newGate() *gate {
	return &gate{refused: map[string]bool{}, held: map[string]chan struct{}{}, arrived: make(chan string, 64)}
}

func (g *gate) refuse(path string, refused bool) {
	g.mu.Lock()
	g.refused[path] = refused
	g.mu.Unlock()
}

func (g *gate) hold(path string) chan struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()
	release := make(chan struct{})
	g.held[path] = release
	return release
}

func (g *gate) wait(ctx context.Context, method string) error {
	g.mu.Lock()
	refused, held := g.refused[method] || g.refused["*"], g.held[method]
	g.mu.Unlock()
	if refused {
		return status.Error(codes.Unavailable, "refused by the test")
	}
	if held != nil {
		select {
		case g.arrived <- method:
		default:
		}
		select {
		case <-held:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (g *gate) unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	if err := g.wait(ctx, info.FullMethod); err != nil {
		return nil, err
	}
	return next(ctx, req)
}

func (g *gate) stream(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) error {
	if err := g.wait(stream.Context(), info.FullMethod); err != nil {
		return err
	}
	return next(srv, stream)
}

// lateSync is the PeerSync a handler is built with before its syncer exists.
type lateSync struct {
	s atomic.Pointer[peersync.Syncer]
}

func (l *lateSync) Invalidate(keys ...string) { l.s.Load().Invalidate(keys...) }
func (l *lateSync) Unresolved(keys ...string) { l.s.Load().Unresolved(keys...) }
func (l *lateSync) Stored(key string)         { l.s.Load().Stored(key) }

type pod struct {
	name     string
	h        *Handler
	cache    *cache.Cache
	listings *listcache.Cache
	sync     *peersync.Syncer
	gate     *gate
	server   *grpc.Server
	listener net.Listener
	closed   bool
}

type podSetup struct {
	cfg  func(*Config)
	sync func(*peersync.Options)
}

// cluster is the two pods and their shared object store.
type cluster struct {
	t        *testing.T
	upstream *fakeUpstream
	store    *peerStore
	certFile string
	keyFile  string
	caFile   string
	addrs    map[string]string
	setups   map[string]podSetup
	running  map[string]*pod
}

func newCluster(t *testing.T, setups map[string]podSetup) (*cluster, *pod, *pod) {
	t.Helper()
	upstream := newFakeUpstream(t)
	c := &cluster{t: t, upstream: upstream, store: newPeerStore(upstream), addrs: map[string]string{}, setups: setups, running: map[string]*pod{}}
	if c.setups == nil {
		c.setups = map[string]podSetup{}
	}
	c.certFile, c.keyFile, c.caFile = pki(t)
	listeners := map[string]net.Listener{}
	for _, name := range []string{"a", "b"} {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		listeners[name] = l
		c.addrs[name] = l.Addr().String()
	}
	a := c.start("a", listeners["a"])
	b := c.start("b", listeners["b"])
	return c, a, b
}

// start runs one pod on l, or, with l nil, restarts it on the address it had.
func (c *cluster) start(name string, l net.Listener) *pod {
	t := c.t
	t.Helper()
	if l == nil {
		var err error
		for range 50 {
			if l, err = net.Listen("tcp", c.addrs[name]); err == nil {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		require.NoError(t, err)
	}
	objectCache, err := cache.New(cache.Options{Dir: t.TempDir(), MaxBytes: 8 << 20, MaxObjectSize: 1 << 20, MaxAge: time.Hour})
	require.NoError(t, err)
	listings := listcache.New(listcache.Options{MaxBytes: 1 << 20, MaxAge: time.Hour})
	forwarder := &lateSync{}
	cfg := testConfig(t, c.upstream.server.URL)
	cfg.Cache = objectCache
	cfg.CacheWrites = true
	cfg.CacheRangeFills = true
	cfg.ListFallback = listings
	cfg.ListFallbackTimeout = 500 * time.Millisecond
	cfg.Peers = forwarder
	setup := c.setups[name]
	if setup.cfg != nil {
		setup.cfg(&cfg)
	}
	h, err := New(cfg)
	require.NoError(t, err)

	serverTLS, clientTLS, err := peersync.LoadTLS(c.certFile, c.keyFile, c.caFile)
	require.NoError(t, err)
	opts := peersync.Options{
		Self:                 name,
		Peers:                []string{"a=https://" + c.addrs["a"], "b=https://" + c.addrs["b"]},
		Token:                peerToken,
		ServerTLS:            serverTLS,
		ClientTLS:            clientTLS,
		Cache:                objectCache,
		Listings:             listings,
		OnListingsDropped:    h.RefreshListings,
		OnGap:                h.ForgetListIndex,
		Replicate:            true,
		ReplicateConcurrency: 2,
		// Off unless a test is about it: a warm-up copies on its own
		// schedule, and would race what the other tests stage.
		WarmupMaxEntries: 0,
		Heartbeat:        50 * time.Millisecond,
		UnresolvedHold:   200 * time.Millisecond,
	}
	if setup.sync != nil {
		setup.sync(&opts)
	}
	syncer, err := peersync.New(opts)
	require.NoError(t, err)
	if cfg.Peers != nil {
		forwarder.s.Store(syncer)
	}
	p := &pod{name: name, h: h, cache: objectCache, listings: listings, sync: syncer, gate: newGate(), listener: l}
	p.server = syncer.GRPCServer(grpc.UnaryInterceptor(p.gate.unary), grpc.StreamInterceptor(p.gate.stream))
	go func() { _ = p.server.Serve(l) }()
	syncer.Start()
	c.running[name] = p
	t.Cleanup(func() { p.stop(false) })
	return p
}

// stop shuts a pod down: cleanly, handing over what it queued, or as a crash
// would, without a word.
func (p *pod) stop(clean bool) {
	if p.closed {
		return
	}
	p.closed = true
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if clean {
		p.sync.Close(ctx, true)
	} else {
		// Crash: the peer is not told anything. Closing the syncer with an
		// expired context delivers nothing.
		expired, cancelExpired := context.WithCancel(context.Background())
		cancelExpired()
		p.server.Stop()
		p.sync.Close(expired, false)
	}
	p.server.Stop()
	p.h.Close()
	_ = p.cache.Close()
}

func (p *pod) get(t *testing.T, target string, header http.Header) *http.Response {
	t.Helper()
	return getObject(t, p.h, tenantA, "rw", target, header)
}

func (p *pod) put(t *testing.T, target, body string) *http.Response {
	t.Helper()
	return do(t, p.h, clientRequest{method: http.MethodPut, target: target, body: []byte(body), tenant: tenantA, level: "rw"}).Result()
}

func (p *pod) has(target string) bool {
	return p.cache.Has(peerKey(target))
}

// peerKey is the cache key of tenant A's object at a client path.
func peerKey(target string) string {
	return "bucket/" + tenantA + "/" + strings.TrimPrefix(target, "/bucket/")
}

func upstreamPath(target string) string {
	return "/bucket/" + tenantA + "/" + strings.TrimPrefix(target, "/bucket/")
}

func eventually(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

const peerObject = "/bucket/datasets/2026/peer.csv"

func plaintextPeers() map[string]podSetup {
	setup := podSetup{sync: func(o *peersync.Options) {
		o.AllowPlaintext = true
		o.ServerTLS, o.ClientTLS = nil, nil
		for i, peer := range o.Peers {
			o.Peers[i] = strings.Replace(peer, "https://", "http://", 1)
		}
	}}
	return map[string]podSetup{"a": setup, "b": setup}
}

// The point of it all: one pod caches an object and a listing, the other
// copies both, and keeps answering them — whole, in ranges, and listed — when
// the object store is down.
func TestAPeerCopyAnswersThroughAnOutage(t *testing.T) {
	t.Run("TLS", func(t *testing.T) { peerCopyAnswersThroughAnOutage(t, nil) })
	t.Run("plaintext opt-in", func(t *testing.T) { peerCopyAnswersThroughAnOutage(t, plaintextPeers()) })
}

func peerCopyAnswersThroughAnOutage(t *testing.T, setups map[string]podSetup) {
	t.Helper()
	c, a, b := newCluster(t, setups)
	c.store.put(upstreamPath(peerObject), "id,value\n1,one\n2,two\n")

	warm := a.get(t, peerObject, nil)
	require.Equal(t, http.StatusOK, warm.StatusCode)
	require.Equal(t, "MISS", warm.Header.Get("X-Cache"))
	require.Equal(t, http.StatusOK, list(t, a.h, tenantA, "rw").StatusCode)

	eventually(t, "b to copy the object", func() bool { return b.has(peerObject) })
	eventually(t, "b to copy the listing", func() bool { return b.listings.Stats().Entries == 1 })
	requestsBefore := c.upstream.count()

	original, _ := a.cache.Get(peerKey(peerObject))
	require.NotNil(t, original)
	copied, _ := b.cache.Get(peerKey(peerObject))
	require.NotNil(t, copied)
	assert.WithinDuration(t, original.StoredAt, copied.StoredAt, 100*time.Millisecond, "a copy keeps the age it had")
	_ = original.Close()
	_ = copied.Close()

	c.store.set(true)

	whole := b.get(t, peerObject, nil)
	require.Equal(t, http.StatusOK, whole.StatusCode)
	assert.Equal(t, "HIT", whole.Header.Get("X-Cache"))
	assert.Equal(t, "text/csv", whole.Header.Get("Content-Type"))
	assert.Equal(t, "peer-test", whole.Header.Get("X-Amz-Meta-Origin"))
	assert.Equal(t, warm.Header.Get("Etag"), whole.Header.Get("Etag"))
	assert.Equal(t, "id,value\n1,one\n2,two\n", readBody(t, whole))

	ranged := b.get(t, peerObject, http.Header{"Range": {"bytes=9-13"}})
	require.Equal(t, http.StatusPartialContent, ranged.StatusCode)
	assert.Equal(t, "1,one", readBody(t, ranged))

	listed := list(t, b.h, tenantA, "rw")
	require.Equal(t, http.StatusOK, listed.StatusCode)
	assert.Equal(t, "FALLBACK", listed.Header.Get("X-Cache"))
	assert.Contains(t, readBody(t, listed), "<Key>datasets/2026/peer.csv</Key>")
	assert.Equal(t, requestsBefore+1, c.upstream.count(), "only the listing went to the object store, and failed")
}

// A write through one pod drops what the other cached, for objects and
// listings both, and the written body is copied over.
func TestAWriteThroughOnePodInvalidatesTheOther(t *testing.T) {
	c, a, b := newCluster(t, nil)
	c.store.put(upstreamPath(peerObject), "old")
	require.Equal(t, http.StatusOK, b.get(t, peerObject, nil).StatusCode)
	require.Equal(t, http.StatusOK, list(t, b.h, tenantA, "rw").StatusCode)
	require.True(t, b.has(peerObject))

	a.gate.refuse(peerpb.CacheSync_GetObject_FullMethodName, true) // b only learns of the write, it cannot copy yet
	require.Equal(t, http.StatusOK, a.put(t, peerObject, "new").StatusCode)

	eventually(t, "b to drop the old object", func() bool { return !b.has(peerObject) })
	eventually(t, "b to drop the listing", func() bool { return b.listings.Stats().Entries == 0 })
	read := b.get(t, peerObject, nil)
	assert.Equal(t, "new", readBody(t, read))
}

// Uploads, copies, batch deletes and multipart completions are all
// announced — the copy the other way, too, as the written body.
func TestEveryKindOfWriteReachesThePeer(t *testing.T) {
	c, a, b := newCluster(t, nil)
	for _, name := range []string{"one", "two", "src"} {
		c.store.put(upstreamPath("/bucket/datasets/"+name+".csv"), name)
		require.Equal(t, http.StatusOK, b.get(t, "/bucket/datasets/"+name+".csv", nil).StatusCode)
	}

	// Copy onto one.csv.
	copied := do(t, a.h, copyRequest(tenantA, "rw", "datasets/src.csv", "datasets/one.csv")).Result()
	require.Equal(t, http.StatusOK, copied.StatusCode)
	eventually(t, "the copy's destination to be dropped or replaced on b", func() bool {
		entry, _ := b.cache.Get(peerKey("/bucket/datasets/one.csv"))
		if entry == nil {
			return true
		}
		defer entry.Close()
		body, _ := io.ReadAll(entry.Body())
		return string(body) == "src"
	})

	// Batch delete of two.csv and src.csv.
	echoDeleteResult(c.upstream)
	batch := do(t, a.h, clientRequest{
		method: http.MethodPost, target: "/bucket?delete", body: deleteBatchBody("datasets/two.csv", "datasets/src.csv"),
		tenant: tenantA, level: "rw",
	}).Result()
	require.Equal(t, http.StatusOK, batch.StatusCode)
	eventually(t, "the batch delete to reach b", func() bool {
		return !b.has("/bucket/datasets/two.csv") && !b.has("/bucket/datasets/src.csv")
	})
}

// The point of not waiting: a peer that does not answer, or never answers in
// time, costs a write nothing.
func TestADeadOrSlowPeerDoesNotHoldUpWrites(t *testing.T) {
	c, a, b := newCluster(t, nil)
	c.store.put(upstreamPath(peerObject), "x")
	release := b.gate.hold(peerpb.CacheSync_Deliver_FullMethodName) // b accepts deliveries and never finishes them
	defer close(release)

	start := time.Now()
	for i := range 20 {
		require.Equal(t, http.StatusOK, a.put(t, peerObject, fmt.Sprintf("v%d", i)).StatusCode)
	}
	assert.Less(t, time.Since(start), time.Second, "twenty writes against a hung peer")

	b.stop(false)
	start = time.Now()
	require.Equal(t, http.StatusOK, a.put(t, peerObject, "after").StatusCode)
	assert.Less(t, time.Since(start), 500*time.Millisecond, "a write against a dead peer")
}

// Announcements that could not be delivered and were dropped are a gap: the
// receiver cannot know which keys they named, so everything it holds is
// stale. With the default policy, it is still served while the object store
// cannot be asked; with the strict one it is not.
func TestLostAnnouncementsMakeThePeerRevalidate(t *testing.T) {
	for _, strict := range []bool{false, true} {
		t.Run(fmt.Sprintf("strict=%v", strict), func(t *testing.T) {
			policy := peersync.GapRevalidate
			if strict {
				policy = peersync.GapStrict
			}
			const prefix = "untouched/"
			index, err := listindex.New(listindex.Options{
				Scopes:   []listindex.Scope{{Bucket: "bucket", Prefix: prefix}},
				MaxBytes: 1024, MaxAge: time.Minute, CursorSecret: testPepper,
			})
			require.NoError(t, err)
			index.Observe("bucket", url.Values{"list-type": {"2"}, "prefix": {prefix}}).
				Complete(http.StatusOK, []byte(`<ListBucketResult><Name>bucket</Name><Prefix>untouched/</Prefix><IsTruncated>false</IsTruncated></ListBucketResult>`))
			require.True(t, index.Covers("bucket", prefix))
			c, a, b := newCluster(t, map[string]podSetup{
				"a": {sync: func(o *peersync.Options) { o.QueueLimit = 2 }},
				"b": {cfg: func(cfg *Config) { cfg.ListIndex = index }, sync: func(o *peersync.Options) { o.Gap = policy }},
			})
			c.store.put(upstreamPath(peerObject), "kept")
			require.Equal(t, http.StatusOK, b.get(t, peerObject, nil).StatusCode)
			require.Equal(t, http.StatusOK, list(t, b.h, tenantA, "rw").StatusCode)

			b.gate.refuse("*", true)
			for i := range 5 {
				require.Equal(t, http.StatusOK, a.put(t, fmt.Sprintf("/bucket/workspaces/w1/other-%d.csv", i), "x").StatusCode)
			}
			eventually(t, "a to drop its queue", func() bool { return a.sync.Stats().Overflows > 0 })
			b.gate.refuse("*", false)
			eventually(t, "b to learn of the gap", func() bool { return b.sync.Stats().Gaps > 0 && !index.Covers("bucket", prefix) })

			// The object store is up: one HEAD confirms the entry.
			revalidated := b.get(t, peerObject, nil)
			assert.Equal(t, "REVALIDATED", revalidated.Header.Get("X-Cache"))

			c.store.set(true)
			b.cache.ExpireAll(!strict) // another gap, now that nothing can be asked
			outage := b.get(t, peerObject, nil)
			listed := list(t, b.h, tenantA, "rw")
			if strict {
				assert.Equal(t, http.StatusServiceUnavailable, outage.StatusCode)
				assert.Equal(t, 0, b.listings.Stats().Entries)
				assert.NotEqual(t, "FALLBACK", listed.Header.Get("X-Cache"))
			} else {
				require.Equal(t, http.StatusOK, outage.StatusCode)
				assert.Equal(t, "UNVERIFIED", outage.Header.Get("X-Cache"))
				assert.Equal(t, "kept", readBody(t, outage))
				assert.Equal(t, "FALLBACK", listed.Header.Get("X-Cache"), "a gap keeps remembered listings under this policy")
			}
		})
	}
}

// A pod that crashes takes what it had queued with it; when it is back, its
// peer treats that as a gap. One that shut down cleanly said goodbye, and its
// return is not one.
func TestARestartIsAGapUnlessItWasClean(t *testing.T) {
	for _, clean := range []bool{true, false} {
		t.Run(fmt.Sprintf("clean=%v", clean), func(t *testing.T) {
			c, a, b := newCluster(t, nil)
			eventually(t, "a to be heard from", func() bool { return a.sync.Stats().Connected && b.sync.Stats().Connected })
			a.stop(clean)
			c.start("a", nil)
			time.Sleep(300 * time.Millisecond)
			if clean {
				assert.Zero(t, b.sync.Stats().Gaps)
			} else {
				eventually(t, "b to count a gap", func() bool { return b.sync.Stats().Gaps > 0 })
			}
		})
	}
}

func TestAnUndrainedPodDoesNotAnnounceACleanHandover(t *testing.T) {
	c, a, b := newCluster(t, nil)
	eventually(t, "a to be heard from", func() bool { return a.sync.Stats().Connected && b.sync.Stats().Connected })

	// The peer is reachable and the handover has time to send its queue,
	// but the public listener could still have a write in flight.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	a.sync.Close(ctx, false)
	a.stop(false)
	c.start("a", nil)
	eventually(t, "b to count a gap", func() bool { return b.sync.Stats().Gaps > 0 })
}

// A pod that starts copies what its peer holds.
func TestAStartingPodWarmsUpFromItsPeer(t *testing.T) {
	c, a, _ := newCluster(t, map[string]podSetup{"b": {sync: func(o *peersync.Options) { o.Replicate = false }}})
	const objects = 130 // Spans more than one Protobuf catalog page.
	multiChunk := strings.Repeat("warm 3 ", 26000)
	for i := range objects {
		target := fmt.Sprintf("/bucket/datasets/warm-%d.csv", i)
		body := fmt.Sprintf("warm %d", i)
		if i == 3 {
			body = multiChunk
		}
		c.store.put(upstreamPath(target), body)
		require.Equal(t, http.StatusOK, a.get(t, target, nil).StatusCode)
	}
	require.Equal(t, http.StatusOK, list(t, a.h, tenantA, "rw").StatusCode)

	c.setups["b"] = podSetup{sync: func(o *peersync.Options) { o.WarmupMaxEntries = objects }}
	c.running["b"].stop(true)
	b := c.start("b", nil)
	eventually(t, "b to warm up", func() bool {
		return b.cache.Stats().Entries == objects && b.listings.Stats().Entries == 1
	})
	c.store.set(true)
	read := b.get(t, "/bucket/datasets/warm-3.csv", nil)
	assert.Equal(t, "HIT", read.Header.Get("X-Cache"))
	assert.Equal(t, multiChunk, readBody(t, read))
}

// A copy the peer serves before it has applied a write announced here
// describes the version that write replaced, and is refused.
func TestACopyThatPredatesAWriteHereIsRefused(t *testing.T) {
	c, a, b := newCluster(t, map[string]podSetup{"b": {cfg: func(cfg *Config) { cfg.CacheWrites = false }}})
	c.store.put(upstreamPath(peerObject), "old")
	a.gate.refuse(peerpb.CacheSync_Deliver_FullMethodName, true) // a does not hear about b's write
	require.Equal(t, http.StatusOK, b.put(t, peerObject, "new").StatusCode)

	// a still has the old version to offer, as if it cached it just before
	// the write: it is simply served the old bytes here.
	c.store.put(upstreamPath(peerObject), "old")
	require.Equal(t, http.StatusOK, a.get(t, peerObject, nil).StatusCode)
	eventually(t, "b to refuse a's copy", func() bool { return b.sync.Stats().ImportsRejected > 0 })
	assert.False(t, b.has(peerObject))

	a.gate.refuse(peerpb.CacheSync_Deliver_FullMethodName, false)
	eventually(t, "a to apply b's write", func() bool { return !a.has(peerObject) })
}

// A copy that is still on its way when the key is invalidated here — by a
// write, a peer's announcement or a purge — is thrown away when it lands.
func TestACopyOvertakenByAnInvalidationIsThrownAway(t *testing.T) {
	for _, overtake := range []string{"write", "invalidation", "purge"} {
		t.Run(overtake, func(t *testing.T) {
			c, a, b := newCluster(t, map[string]podSetup{"b": {cfg: func(cfg *Config) { cfg.CacheWrites = false }}})
			c.store.put(upstreamPath(peerObject), "old")
			// a keeps what it has: nothing b announces reaches it.
			a.gate.refuse(peerpb.CacheSync_Deliver_FullMethodName, true)
			release := a.gate.hold(peerpb.CacheSync_GetObject_FullMethodName)
			require.Equal(t, http.StatusOK, a.get(t, peerObject, nil).StatusCode)
			<-a.gate.arrived // b asked a for the copy, and waits

			switch overtake {
			case "write":
				require.Equal(t, http.StatusOK, b.put(t, peerObject, "new").StatusCode)
			case "invalidation":
				// What applying an announcement from a peer does.
				b.cache.Invalidate(peerKey(peerObject))
			case "purge":
				require.NoError(t, b.cache.Purge())
			}
			close(release)
			eventually(t, "the copy to be thrown away", func() bool {
				s := b.sync.Stats()
				if overtake == "write" {
					// Refused by the announcement memory, or by the ticket,
					// whichever looks first.
					return s.Superseded+s.ImportsRejected > 0
				}
				return s.Superseded > 0
			})
			assert.False(t, b.has(peerObject))
		})
	}
}

// A purge on one pod is a purge on both.
func TestAPurgeReachesThePeer(t *testing.T) {
	c, a, b := newCluster(t, nil)
	c.store.put(upstreamPath(peerObject), "x")
	require.Equal(t, http.StatusOK, b.get(t, peerObject, nil).StatusCode)
	require.NoError(t, a.cache.Purge())
	a.sync.Purged()
	eventually(t, "b to purge", func() bool { return b.cache.Stats().Entries == 0 })
}

// A trusted TLS server can be reached without client certificates. Cache
// access still requires the shared token and the configured sender name.
func TestThePeerListenerIsClosedToEverybodyElse(t *testing.T) {
	c, a, _ := newCluster(t, nil)
	c.store.put(upstreamPath(peerObject), "secret plaintext")
	require.Equal(t, http.StatusOK, a.get(t, peerObject, nil).StatusCode)
	_, clientTLS, err := peersync.LoadTLS(c.certFile, c.keyFile, c.caFile)
	require.NoError(t, err)

	untrustedTLS := clientTLS.Clone()
	untrustedTLS.RootCAs = x509.NewCertPool()
	for _, tc := range []struct {
		name, peer, token string
		transport         credentials.TransportCredentials
		want              codes.Code
	}{
		{"trusted TLS and signed request", "b", peerToken, credentials.NewTLS(clientTLS), codes.OK},
		{"missing secret", "b", "", credentials.NewTLS(clientTLS), codes.Unauthenticated},
		{"wrong secret", "b", "not-the-peer-token-at-all", credentials.NewTLS(clientTLS), codes.Unauthenticated},
		{"unknown peer", "c", peerToken, credentials.NewTLS(clientTLS), codes.PermissionDenied},
		{"untrusted server", "b", peerToken, credentials.NewTLS(untrustedTLS), codes.Unavailable},
		{"cleartext", "b", "", insecure.NewCredentials(), codes.Unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, err := grpc.NewClient(c.addrs["a"], grpc.WithTransportCredentials(tc.transport))
			require.NoError(t, err)
			defer conn.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			ctx = metadata.AppendToOutgoingContext(ctx, "x-peer-from", tc.peer, "x-peer-boot", "test")
			if tc.token != "" {
				ctx = metadata.AppendToOutgoingContext(ctx, "x-peer-token-bin", tc.token)
			}
			// The index proves access without changing which entries are copied.
			stream, err := peerpb.NewCacheSyncClient(conn).GetIndex(ctx, &peerpb.IndexRequest{Limit: 10})
			var index *peerpb.IndexPage
			if err == nil {
				index, err = stream.Recv()
			}
			require.Equal(t, tc.want, status.Code(err), "%v", err)
			if tc.want != codes.OK {
				require.Nil(t, index)
				return
			}
			require.Len(t, index.Objects, 1)
			require.Equal(t, peerKey(peerObject), string(index.Objects[0].Key))
		})
	}
}

func TestPlaintextPeerRPCStillRequiresTheSecret(t *testing.T) {
	c, _, _ := newCluster(t, plaintextPeers())
	conn, err := grpc.NewClient(c.addrs["a"], grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx, "x-peer-from", "b", "x-peer-boot", "test")
	client := peerpb.NewCacheSyncClient(conn)
	for _, token := range []string{"", "wrong-secret"} {
		attempt := ctx
		if token != "" {
			attempt = metadata.AppendToOutgoingContext(attempt, "x-peer-token-bin", token)
		}
		_, err := client.Deliver(attempt, &peerpb.Batch{})
		require.Equal(t, codes.Unauthenticated, status.Code(err))
	}
}

// Peer sync refuses to start without TLS and a token, and with plain http.
func TestPeerSyncRefusesAnInsecureConfiguration(t *testing.T) {
	certFile, keyFile, caFile := pki(t)
	serverTLS, clientTLS, err := peersync.LoadTLS(certFile, keyFile, caFile)
	require.NoError(t, err)
	objectCache, err := cache.New(cache.Options{Dir: t.TempDir()})
	require.NoError(t, err)
	defer objectCache.Close()
	base := peersync.Options{Self: "a", Peers: []string{"b=https://127.0.0.1:1"}, Token: peerToken,
		ServerTLS: serverTLS, ClientTLS: clientTLS, Cache: objectCache}
	syncer, err := peersync.New(base)
	require.NoError(t, err)
	defer syncer.Close(t.Context(), false)

	for name, change := range map[string]func(*peersync.Options){
		"plain http":                  func(o *peersync.Options) { o.Peers = []string{"b=http://127.0.0.1:1"} },
		"plaintext with TLS settings": func(o *peersync.Options) { o.AllowPlaintext = true },
		"TLS URL with plaintext opt-in": func(o *peersync.Options) {
			o.AllowPlaintext = true
			o.ServerTLS, o.ClientTLS = nil, nil
		},
		"no tls":      func(o *peersync.Options) { o.ServerTLS = nil },
		"short token": func(o *peersync.Options) { o.Token = "short" },
		"no peer":     func(o *peersync.Options) { o.Peers = []string{"a=https://127.0.0.1:1"} },
		"two peers":   func(o *peersync.Options) { o.Peers = []string{"b=https://127.0.0.1:1", "c=https://127.0.0.1:2"} },
	} {
		opts := base
		change(&opts)
		_, err := peersync.New(opts)
		assert.Error(t, err, name)
	}
}
