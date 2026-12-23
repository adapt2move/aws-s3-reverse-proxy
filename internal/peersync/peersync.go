// Package peersync keeps the caches of two proxy pods in step, without ever
// making a request wait for the other pod.
//
// It does two things, on two paths of different priority:
//
//   - Invalidations. Every write through one pod is announced to the other as
//     it starts and again once its outcome is known, and the other drops what
//     its object cache and listing fallback hold for the keys involved. These
//     are small, deduplicated per key, sent before anything else, and never
//     waited for: a write is acknowledged to its client whether or not the
//     peer has heard of it, which is the eventual consistency this package
//     accepts.
//   - Copies. Whatever one pod caches — an object with its headers, a
//     remembered listing — is announced as available, and the other pulls it
//     in the background, bounded in size, number and concurrency, keeping the
//     age it had. So when one pod fails while the object store is also
//     unreachable, the remaining one has a warm cache to answer from. A pod
//     that starts also pulls an index of what its peer holds and copies it.
//
// # What keeps a copy from reviving an old version
//
// A copy is the peer's current entry at the moment it is served, so the
// question is only whether that entry predates something this pod knows and
// the peer does not yet. Three things close that:
//
//   - Before a copy is asked for, a ticket is taken for its key (see
//     cache.Watch, listcache.BeginImport). Any invalidation here between then
//     and the commit — a local write, a peer's announcement, a purge, a gap —
//     makes the copy be thrown away, however late it arrives.
//   - Every announcement this pod makes carries a sequence number, and it
//     remembers the latest one per key. The peer serves a copy together with
//     the highest of this pod's sequence numbers it had applied before it
//     opened the entry. A copy of a key this pod announced a later change to
//     is refused. That is what covers a write through this pod whose
//     announcement is still on its way while the peer serves its old entry.
//   - Announcements are never echoed: what a pod applies or imports on a
//     peer's behalf is not announced again.
//
// # Gaps
//
// An announcement can be lost: the queue for an unreachable peer overflows,
// or the peer crashes with announcements still queued. The receiver notices
// — the sender says it dropped some, or the sender comes back under a new boot
// id without having said goodbye — and then cannot know which keys are
// affected. What it does is the GapPolicy, and it is the trade-off between
// bounded staleness and reading while the object store is down. See the
// constants.
//
// Only two pods are supported. With more, a copy from one peer could predate
// an invalidation a third announced, which this package does not track.
package peersync

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Kriechi/aws-s3-reverse-proxy/internal/cache"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/listcache"
)

// GapPolicy is what a pod does when it learns it may have missed a peer's
// invalidations.
type GapPolicy string

const (
	// GapRevalidate makes every cached object stale as of the gap, keeping
	// its bytes: the next read asks the object store with a HEAD whether it
	// changed. When the object store cannot be asked, an object that would
	// otherwise still be fresh is served anyway, so a pod keeps answering
	// from a warm cache through an outage. Remembered listings are kept;
	// they are only ever served while the object store does not answer.
	// Staleness stays bounded by --cache-max-age and
	// --list-fallback-max-age, as it is without peer sync; an immutable
	// object has no such bound (see cache.Options.Immutable).
	GapRevalidate GapPolicy = "revalidate"
	// GapStrict makes every cached object stale and does not serve it until
	// the object store confirmed it, and drops every remembered listing. No
	// missed invalidation is ever served; a gap during an outage costs the
	// warm cache.
	GapStrict GapPolicy = "strict"
)

// Options configures a Syncer.
type Options struct {
	// Self is this pod's name. A peer URL whose host starts with it is this
	// pod, and skipped, so every pod can be given the same list.
	Self string
	// Peers are the base URLs of the peer listeners, each
	// optionally preceded by `name=` when the pod name is not the first
	// label of its host.
	Peers []string
	// Token authenticates every peer RPC. At least 16 bytes.
	Token string
	// AllowPlaintext relies on the operator to secure the network path.
	AllowPlaintext bool
	// ServerTLS and ClientTLS secure the listener and verify the server.
	ServerTLS *tls.Config
	ClientTLS *tls.Config

	Cache    *cache.Cache
	Listings *listcache.Cache
	// OnListingsDropped is handed listings a peer's write dropped, to be
	// asked for again once writes settle.
	OnListingsDropped func([]listcache.Stale)
	// OnGap drops the local prefix index after a possible missed invalidation.
	OnGap func()

	// QueueLimit is how many distinct keys may wait to be announced to a
	// peer. Beyond it, they are dropped and the peer is told it missed
	// some. Default 4096.
	QueueLimit int

	// Replicate copies objects and listings, not just invalidations.
	Replicate bool
	// ReplicateQueue bounds the announcements of available copies waiting
	// to be sent, and the copies waiting to be fetched. Default 1024.
	ReplicateQueue int
	// ReplicateConcurrency bounds the copies fetched at once. Default 2.
	ReplicateConcurrency int
	// ReplicateMaxObjectSize is the largest object copied. Default 16 MiB,
	// and never more than the cache takes.
	ReplicateMaxObjectSize int64
	// MaxListingSize is the largest listing copied. Default 8 MiB.
	MaxListingSize int64

	// WarmupMaxEntries is how many objects, and how many listings, a
	// starting pod copies from its peer. 0 turns warm-up off.
	WarmupMaxEntries int

	Gap GapPolicy

	// UnresolvedHold is how long after a write that was never answered its
	// keys are invalidated once more, here and on the peer. Default 2m.
	UnresolvedHold time.Duration

	// Heartbeat is how often an idle peer is told this pod is alive.
	// Default 2s.
	Heartbeat time.Duration

	Logf func(format string, args ...any)
}

const (
	defaultQueueLimit      = 4096
	defaultReplicateQueue  = 1024
	defaultReplicateMax    = 16 << 20
	defaultMaxListingSize  = 8 << 20
	defaultUnresolvedHold  = 2 * time.Minute
	defaultHeartbeat       = 2 * time.Second
	maxDelayedInvalidation = 4096
	minTokenLength         = 16

	sendTimeout   = 5 * time.Second
	importTimeout = 2 * time.Minute
	warmupWindow  = 10 * time.Minute

	// lostGrace is how much earlier than this pod's start a reported loss
	// must be to be ignored: the network delay between the two clocks.
	lostGrace = 2 * time.Second
)

// Syncer is one pod's side of the sync. Its methods are safe for concurrent
// use, and every method a request calls is nil-safe and returns at once.
type Syncer struct {
	opts    Options
	boot    string
	started time.Time
	peer    *link

	// mu guards the sequence and the memory of what this pod announced.
	mu  sync.Mutex
	seq uint64
	// mem is the sequence number of the latest announcement per key, and
	// memFloor one that stands for every key not in it — after a purge, or
	// once mem was too large to keep.
	mem      map[string]uint64
	memFloor uint64
	delayed  map[*time.Timer]struct{}

	// rmu guards what this pod knows about its peer as a sender.
	rmu    sync.Mutex
	sender *sender

	imports *importer

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	closed atomic.Bool

	stats counters
}

// sender is what this pod knows of one boot of its peer.
type sender struct {
	boot    string
	final   bool
	applyMu sync.Mutex
	applied atomic.Uint64
}

type counters struct {
	sent, sendFailures, received, gaps, overflows     atomic.Uint64
	hintsDropped, imported, importedBytes, rejected   atomic.Uint64
	importFailures, superseded, served, warmupEntries atomic.Uint64
	importsDropped                                    atomic.Uint64
}

// New validates opts and builds a Syncer. Nothing runs until Start.
func New(opts Options) (*Syncer, error) {
	if opts.Self == "" {
		return nil, errors.New("peersync: no name for this pod")
	}
	if len(opts.Token) < minTokenLength {
		return nil, fmt.Errorf("peersync: the peer token must be at least %d bytes", minTokenLength)
	}
	scheme, defaultPort := "https", "443"
	if opts.AllowPlaintext {
		if opts.ServerTLS != nil || opts.ClientTLS != nil {
			return nil, errors.New("peersync: plaintext mode cannot use peer TLS settings")
		}
		scheme, defaultPort = "http", "80"
	} else if opts.ServerTLS == nil || opts.ClientTLS == nil || opts.ClientTLS.InsecureSkipVerify {
		return nil, errors.New("peersync: peer traffic needs verified TLS unless plaintext is explicitly enabled")
	}
	if opts.Cache == nil && opts.Listings == nil {
		return nil, errors.New("peersync: there is neither an object cache nor a listing fallback to sync")
	}
	switch opts.Gap {
	case "":
		opts.Gap = GapRevalidate
	case GapRevalidate, GapStrict:
	default:
		return nil, fmt.Errorf("peersync: unknown gap policy %q", opts.Gap)
	}
	if opts.QueueLimit <= 0 {
		opts.QueueLimit = defaultQueueLimit
	}
	if opts.ReplicateQueue <= 0 {
		opts.ReplicateQueue = defaultReplicateQueue
	}
	if opts.ReplicateConcurrency <= 0 {
		opts.ReplicateConcurrency = 2
	}
	if opts.ReplicateMaxObjectSize <= 0 {
		opts.ReplicateMaxObjectSize = defaultReplicateMax
	}
	if opts.Cache != nil && opts.ReplicateMaxObjectSize > opts.Cache.MaxObjectSize() {
		opts.ReplicateMaxObjectSize = opts.Cache.MaxObjectSize()
	}
	if opts.MaxListingSize <= 0 {
		opts.MaxListingSize = defaultMaxListingSize
	}
	if opts.UnresolvedHold <= 0 {
		opts.UnresolvedHold = defaultUnresolvedHold
	}
	if opts.Heartbeat <= 0 {
		opts.Heartbeat = defaultHeartbeat
	}
	if opts.Logf == nil {
		opts.Logf = func(string, ...any) {}
	}

	var peers, names []string
	for _, raw := range opts.Peers {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		name, address, named := strings.Cut(raw, "=")
		if !named {
			address = raw
		}
		u, err := url.Parse(strings.TrimSuffix(address, "/"))
		if err != nil || u.Hostname() == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
			return nil, fmt.Errorf("peersync: %q is not a peer URL", raw)
		}
		if u.Scheme != scheme {
			return nil, fmt.Errorf("peersync: peer %q must use %s in the configured transport mode", raw, scheme)
		}
		if !named {
			name = peerName(u)
		}
		if name == opts.Self {
			continue
		}
		port := u.Port()
		if port == "" {
			port = defaultPort
		}
		peers = append(peers, net.JoinHostPort(u.Hostname(), port))
		names = append(names, name)
	}
	if len(peers) != 1 {
		return nil, fmt.Errorf("peersync: exactly one peer besides %q is supported, %d configured", opts.Self, len(peers))
	}

	boot := make([]byte, 12)
	if _, err := rand.Read(boot); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &Syncer{
		opts:    opts,
		boot:    hex.EncodeToString(boot),
		started: time.Now(),
		mem:     make(map[string]uint64),
		delayed: make(map[*time.Timer]struct{}),
		ctx:     ctx,
		cancel:  cancel,
	}
	var err error
	s.peer, err = newLink(s, names[0], peers[0])
	if err != nil {
		cancel()
		return nil, err
	}
	s.imports = newImporter(s)
	return s, nil
}

// peerName is the first label of a peer URL's host: the pod name, for a
// StatefulSet behind a headless Service.
func peerName(u *url.URL) string {
	host := u.Hostname()
	if i := strings.IndexByte(host, '.'); i >= 0 {
		return host[:i]
	}
	return host
}

// Start begins delivering announcements, copying, and warming up from the
// peer.
func (s *Syncer) Start() {
	if s.opts.Replicate {
		if s.opts.Cache != nil {
			s.opts.Cache.SetStoreHook(s.Stored)
		}
		if s.opts.Listings != nil {
			s.opts.Listings.SetStoreHook(s.listingStored)
		}
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.peer.run(s.ctx)
	}()
	if s.opts.Replicate {
		s.imports.start(s.ctx, &s.wg)
		if s.opts.WarmupMaxEntries > 0 {
			s.wg.Add(1)
			go func() {
				defer s.wg.Done()
				s.warmup(s.ctx)
			}()
		}
	}
}

// Close stops the sync. It first stops everything running, then delivers what
// is still queued within ctx. It reports a clean handover only if the
// caller drained all requests and no unresolved invalidations remain.
func (s *Syncer) Close(ctx context.Context, drained bool) {
	if s == nil || !s.closed.CompareAndSwap(false, true) {
		return
	}
	if s.opts.Cache != nil {
		s.opts.Cache.SetStoreHook(nil)
	}
	if s.opts.Listings != nil {
		s.opts.Listings.SetStoreHook(nil)
	}
	s.mu.Lock()
	pendingDelayed := len(s.delayed) > 0
	for timer := range s.delayed {
		if timer.Stop() {
			s.wg.Done()
		}
	}
	clear(s.delayed)
	s.mu.Unlock()
	s.cancel()
	s.wg.Wait()
	defer s.peer.conn.Close()
	if !s.peer.flush(ctx, drained && !pendingDelayed) {
		s.opts.Logf("peersync: could not hand everything over to %s before shutting down; it will revalidate", s.peer.name)
	}
}

// Invalidate announces that these keys are about to change or have changed.
func (s *Syncer) Invalidate(keys ...string) {
	if s == nil || len(keys) == 0 || s.closed.Load() {
		return
	}
	s.mu.Lock()
	for _, key := range keys {
		s.seq++
		s.rememberLocked(key, s.seq)
		s.peer.addInvalidation(key, s.seq)
	}
	s.mu.Unlock()
	s.peer.poke()
}

// Unresolved has these keys invalidated once more, here and on the peer, once
// UnresolvedHold has passed: a write that was never answered may still land.
func (s *Syncer) Unresolved(keys ...string) {
	if s == nil || len(keys) == 0 || s.closed.Load() {
		return
	}
	keys = append([]string(nil), keys...)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed.Load() {
		return
	}
	if len(s.delayed) >= maxDelayedInvalidation {
		// Not invalidating later is missing an invalidation, and the peer
		// is told so.
		s.peer.markLost()
		return
	}
	var timer *time.Timer
	s.wg.Add(1)
	timer = time.AfterFunc(s.opts.UnresolvedHold, func() {
		defer s.wg.Done()
		defer func() {
			s.mu.Lock()
			delete(s.delayed, timer)
			s.mu.Unlock()
		}()
		s.mu.Lock()
		_, live := s.delayed[timer]
		s.mu.Unlock()
		if !live || s.closed.Load() {
			return
		}
		if s.opts.Cache != nil {
			s.opts.Cache.Invalidate(keys...)
		}
		if s.opts.Listings != nil {
			s.dropped(s.opts.Listings.Invalidate(keys...))
		}
		s.Invalidate(keys...)
	})
	s.delayed[timer] = struct{}{}
}

// Purged announces that the caches here were emptied.
func (s *Syncer) Purged() {
	if s == nil || s.closed.Load() {
		return
	}
	s.mu.Lock()
	s.seq++
	s.memFloor = s.seq
	clear(s.mem)
	s.peer.addPurge(s.seq)
	s.mu.Unlock()
	s.peer.poke()
}

// Stored announces that an object is cached here and may be copied.
func (s *Syncer) Stored(key string) {
	if s == nil || !s.opts.Replicate || s.closed.Load() || s.opts.Cache == nil {
		return
	}
	s.peer.addHint(event{Op: opObject, Key: key})
}

func (s *Syncer) listingStored(key, scope string) {
	if s.closed.Load() {
		return
	}
	s.peer.addHint(event{Op: opListing, Key: key, Scope: scope})
}

// rememberLocked records the latest announcement for a key, keeping the
// memory bounded. The floor keeps copies already in flight from passing the
// checks when their key's announcement has been compacted.
func (s *Syncer) rememberLocked(key string, seq uint64) {
	s.mem[key] = seq
	limit := 4 * s.opts.QueueLimit
	if len(s.mem) <= limit {
		return
	}
	acked := s.peer.acked.Load()
	for k, v := range s.mem {
		if v <= acked {
			s.memFloor = max(s.memFloor, v)
			delete(s.mem, k)
		}
	}
	if len(s.mem) > limit {
		s.memFloor = s.seq
		clear(s.mem)
	}
}

// settledKey reports whether a copy the peer served after applying this
// pod's announcements up to applied can predate none of them for key.
func (s *Syncer) settledKey(key string, applied uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.memFloor <= applied && s.mem[key] <= applied
}

// settledScope is settledKey for a listing: no announced key under scope may
// be newer than what the peer applied.
func (s *Syncer) settledScope(scope string, applied uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.memFloor > applied {
		return false
	}
	for key, seq := range s.mem {
		if seq > applied && strings.HasPrefix(key, scope) {
			return false
		}
	}
	return true
}

// senderFor returns what this pod knows of the peer's boot, noting a restart.
// A restart without a goodbye is a gap: whatever it had queued for this pod
// is gone.
func (s *Syncer) senderFor(boot string) *sender {
	s.rmu.Lock()
	defer s.rmu.Unlock()
	current := s.sender
	if current != nil && current.boot == boot {
		return current
	}
	next := &sender{boot: boot}
	s.sender = next
	if current != nil && !current.final {
		s.gap(fmt.Sprintf("%s restarted without handing over what it had queued", s.peer.name))
	}
	return next
}

// gap applies the gap policy.
func (s *Syncer) gap(reason string) {
	s.opts.Logf("peersync: invalidations from %s may have been missed (%s); applying gap policy %q", s.peer.name, reason, s.opts.Gap)
	if s.opts.Cache != nil {
		s.opts.Cache.ExpireAll(s.opts.Gap == GapRevalidate)
	}
	if s.opts.OnGap != nil {
		s.opts.OnGap()
	}
	if s.opts.Listings != nil && s.opts.Gap == GapStrict {
		_ = s.opts.Listings.Purge()
	}
	s.stats.gaps.Add(1)
}

// receive applies one delivery from the peer and returns the watermark.
func (s *Syncer) receive(boot string, b batch) uint64 {
	st := s.senderFor(boot)
	// A loss from before this pod started was about nothing its cache could
	// hold, which is what a peer that was down for a while comes back to.
	if b.Lost && time.Duration(b.LostAgoMs)*time.Millisecond <= time.Since(s.started)+lostGrace {
		s.gap(fmt.Sprintf("%s dropped announcements", s.peer.name))
	}
	st.applyMu.Lock()
	var stale []listcache.Stale
	for _, e := range b.Events {
		switch e.Op {
		case opInvalidate:
			if s.opts.Cache != nil {
				s.opts.Cache.Invalidate(e.Key)
			}
			if s.opts.Listings != nil {
				stale = append(stale, s.opts.Listings.Invalidate(e.Key)...)
			}
		case opPurge:
			if s.opts.Cache != nil {
				_ = s.opts.Cache.Purge()
			}
			if s.opts.Listings != nil {
				_ = s.opts.Listings.Purge()
			}
			stale = nil
		case opObject, opListing:
			if s.opts.Replicate {
				s.imports.offer(e)
			}
			continue
		default:
			continue
		}
		s.stats.received.Add(1)
		if e.Seq > st.applied.Load() {
			st.applied.Store(e.Seq)
		}
	}
	applied := st.applied.Load()
	st.applyMu.Unlock()
	if b.Final {
		s.rmu.Lock()
		st.final = true
		s.rmu.Unlock()
	}
	s.dropped(stale)
	return applied
}

func (s *Syncer) dropped(stale []listcache.Stale) {
	if len(stale) > 0 && s.opts.OnListingsDropped != nil {
		s.opts.OnListingsDropped(stale)
	}
}

// Stats is what the sync has done since it started.
type Stats struct {
	Connected       bool
	Queued          int
	Sent            uint64
	SendFailures    uint64
	Received        uint64
	Gaps            uint64
	Overflows       uint64
	HintsDropped    uint64
	Imported        uint64
	ImportedBytes   uint64
	ImportsRejected uint64
	ImportFailures  uint64
	ImportsDropped  uint64
	Superseded      uint64
	Served          uint64
	WarmupEntries   uint64
}

func (s *Syncer) Stats() Stats {
	return Stats{
		Connected:       s.peer.up.Load(),
		Queued:          s.peer.queued(),
		Sent:            s.stats.sent.Load(),
		SendFailures:    s.stats.sendFailures.Load(),
		Received:        s.stats.received.Load(),
		Gaps:            s.stats.gaps.Load(),
		Overflows:       s.stats.overflows.Load(),
		HintsDropped:    s.stats.hintsDropped.Load(),
		Imported:        s.stats.imported.Load(),
		ImportedBytes:   s.stats.importedBytes.Load(),
		ImportsRejected: s.stats.rejected.Load(),
		ImportFailures:  s.stats.importFailures.Load(),
		ImportsDropped:  s.stats.importsDropped.Load(),
		Superseded:      s.stats.superseded.Load(),
		Served:          s.stats.served.Load(),
		WarmupEntries:   s.stats.warmupEntries.Load(),
	}
}
