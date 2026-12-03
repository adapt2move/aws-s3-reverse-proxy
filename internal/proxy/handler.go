// Package proxy is the request lifecycle, and only the lifecycle.
//
// One request travels through it in a fixed order — classify, authenticate,
// authorize, scope, re-sign, forward, rewrite — and every step of that order
// is delegated: the S3 protocol to internal/s3, the signatures to
// internal/sigv4, the decisions to internal/policy, the reporting to
// internal/observability. What is left here is the sequence itself, which is
// the part worth reading in one piece.
package proxy

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"sync/atomic"
	"time"

	log "github.com/sirupsen/logrus"

	"github.com/Kriechi/aws-s3-reverse-proxy/internal/cache"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/listcache"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/listindex"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/observability"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/policy"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/s3"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/sigv4"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/ssec"
)

// PolicySource hands out the policy in force at the moment it is asked.
//
// A request reads it exactly once, so a hot reload can never split one
// request across two policies. *policy.Store is the implementation; the
// interface is what keeps this package from depending on there being a file
// on disk at all.
type PolicySource interface {
	Current() *policy.Policy
}

// Limits cap the three places where a body cannot be streamed and has to be
// held in memory instead. Each one is a bound on what a single request may
// make this process allocate.
type Limits struct {
	// ChunkedBody caps an aws-chunked body buffered to recover a checksum
	// trailer.
	ChunkedBody int64
	// DeleteBody caps a DeleteObjects request body, which is parsed and
	// rebuilt key by key.
	DeleteBody int64
	// RewriteBody caps an XML document buffered to rewrite it: a response,
	// to strip the tenant prefix back out of it, or a multipart completion,
	// to put its part ETags into canonical form.
	RewriteBody int64
}

// Config is everything a Handler needs. It is passed once to New and never
// mutated afterwards — the only thing that changes at runtime is the policy,
// and that arrives through PolicySource.
type Config struct {
	// Debug includes the rejection reason in error responses. It never
	// includes credentials or signatures.
	Debug bool

	// ReadOnly rejects every mutating method regardless of policy — a
	// deployment-wide kill switch for maintenance windows, independent of
	// the file on disk.
	ReadOnly bool

	// UpstreamScheme is http or https, derived from the configured endpoint.
	UpstreamScheme string

	// UpstreamEndpoint is the object store's host[:port]; empty auto-detects
	// AWS S3 from UpstreamRegion.
	UpstreamEndpoint string

	// UpstreamRegion is the region upstream requests are signed for, and the
	// one an auto-detected AWS S3 endpoint is built from.
	//
	// It is deliberately unrelated to the region scope the client signed
	// with: that one only ever verifies the client's own signature, and
	// clients differ on it (DuckDB's httpfs leaves it empty). Deriving the
	// upstream signature from it would make one tenant's SDK configuration
	// decide how this proxy talks to the object store.
	UpstreamRegion string

	// AllowedSourceEndpoint is the Host header incoming requests must carry,
	// and therefore the host their signature has to cover.
	AllowedSourceEndpoint string

	// AllowedSourceSubnet lists the networks requests may come from.
	AllowedSourceSubnet []*net.IPNet

	// Policy is the authorization model in force.
	Policy PolicySource

	// Pepper keys the HMAC that derives a client's secret. It comes from the
	// environment or a mounted secret, never from the policy file.
	Pepper []byte

	// GlobalAccess is the operator's general-access credential, nil when none
	// is configured. A request signed with it is not scoped to a tenant and
	// not held to the rule list, but takes every other step a tenant's does —
	// the cache and the SSE-C key included. See policy.GlobalAccess.
	GlobalAccess *policy.GlobalAccess

	// UpstreamSigner re-signs requests with the credentials only this
	// process holds. Clients never see them.
	UpstreamSigner *sigv4.Signer

	// MaxClockSkew bounds how far an X-Amz-Date may be from this clock in
	// either direction.
	MaxClockSkew time.Duration

	// Limits bound the bodies that cannot stream.
	Limits Limits

	// TenantMetricLabel adds the tenant id as a Prometheus label. Off by
	// default: tenant count is unbounded and each one would mint a new time
	// series.
	TenantMetricLabel bool

	// Cache holds object reads on local disk. Nil — the default — disables
	// every cache path in this package, and the proxy behaves exactly as it
	// did before there was one.
	//
	// It is consulted only after a request has been authenticated and
	// authorized, and keyed by the upstream object rather than by what the
	// client asked for, so it can neither answer a request that policy would
	// refuse nor hand one tenant another tenant's object. See
	// internal/proxy/cache.go.
	Cache *cache.Cache

	// CacheWrites tees an accepted upload into the cache, so that writing an
	// object leaves it cached rather than merely uncached.
	CacheWrites bool

	// CacheRangeFills fetches the whole object in the background after a
	// ranged read missed. Without it a client that only ever reads ranges —
	// DuckDB's httpfs over Parquet is the case in mind — would never fill
	// the cache at all.
	CacheRangeFills bool

	// ListFallback remembers the last answer the object store gave to each
	// listing, and serves it when the object store does not answer the same
	// listing within ListFallbackTimeout or fails it with a server error.
	// Nil — the default — leaves every listing to the object store alone.
	//
	// It is never consulted while the object store answers, and every write
	// through this proxy drops the listings it may have changed before the
	// write is acknowledged. See internal/proxy/listing.go.
	ListFallback *listcache.Cache

	// ListFallbackTimeout is how long to wait for the object store before
	// answering a listing locally. Zero prefers a usable prefix index.
	ListFallbackTimeout time.Duration

	// ListFallbackRefreshDelay is how long writes under a prefix have to
	// settle before the listings they dropped are asked for again in the
	// background. Zero leaves a dropped listing dropped until a client lists
	// it again. See listing_refresh.go.
	ListFallbackRefreshDelay time.Duration

	// ListIndex keeps an inventory of configured prefixes for answering
	// listings. It uses ListFallback's write tracking. Nil disables it.
	ListIndex *listindex.Index

	// UpstreamSSECKey, when set, is the customer key every object is stored
	// under upstream (SSE-C). The proxy adds it to the object operations
	// that take one — client requests and its own background requests alike
	// — and clients never see it or send one. Nil leaves upstream encryption
	// to the bucket. It requires an https upstream. See encryption.go.
	UpstreamSSECKey *ssec.Key

	// RepairPlaintext lets a read that finds an object stored in plaintext
	// have it rewritten in place under the key. Off, such objects are served
	// and left as they are.
	//
	// It is a statement about the deployment, which is why it is the
	// operator's to make: the rewrite is conditional on the object's ETag,
	// and a writer that stores byte-identical content with different
	// metadata — without the key, so its ETag is unchanged — in the moment
	// before the replacement lands would have that metadata overwritten. No
	// object store offers a condition that covers metadata, so the guarantee
	// rests on nothing writing the bucket without the key. Writes through
	// this proxy always carry it.
	RepairPlaintext bool

	// Peers is told about every write this handler sends upstream, so that
	// other proxy pods can drop what it changes from their caches. Nil — the
	// default — tells nobody. See peer.go.
	Peers PeerSync

	// rootCAs replaces the system roots for the upstream connection. Tests
	// set it to trust an httptest TLS server; a deployment uses
	// SSL_CERT_FILE instead.
	rootCAs *x509.CertPool
}

// Handler is a multi-tenant S3 reverse proxy. Every request carries its own
// identity: the access-key id names the tenant and the access level, the
// secret is derived from a deployment-wide pepper, and the tenant's key
// prefix is injected by the proxy rather than sent by the client. Nothing
// tenant-specific is configured anywhere, so onboarding a tenant is a no-op
// here.
type Handler struct {
	cfg      Config
	verifier *sigv4.Verifier
	access   *observability.Recorder

	// proxy is built once and shared: it carries the connection pool, so
	// re-creating it per request would throw away every keep-alive.
	proxy *httputil.ReverseProxy

	// transport is the same one the reverse proxy uses, kept for the
	// background cache fills, which are upstream requests nobody made.
	transport *http.Transport

	// fillSlots bounds those fills. Work nobody asked for must not crowd out
	// work somebody did.
	fillSlots chan struct{}

	// repairs encrypts legacy plaintext objects in the background when a
	// customer key is configured; nil otherwise.
	repairs *repairer

	// listingRefresh re-lists what writes dropped from the listing
	// fallback; nil when there is no fallback or refreshing is off.
	listingRefresh *listingRefresher

	// listingWork is the background listing the fallback does — refreshes,
	// and listings finished after their client was answered from memory;
	// nil when there is no fallback.
	listingWork *listingWork
}

// New validates the configuration and wires up the shared reverse proxy.
//
// The transport keeps a generous idle-connection pool: Go's default of two
// per host would force a fresh TCP (and TLS) handshake on most requests,
// which alone would blow the added-latency budget.
func New(cfg Config) (*Handler, error) {
	if cfg.Policy == nil {
		return nil, errors.New("proxy: no policy source configured")
	}
	if len(cfg.Pepper) == 0 {
		return nil, errors.New("proxy: no credential pepper configured")
	}
	if cfg.UpstreamSigner == nil {
		return nil, errors.New("proxy: no upstream signer configured")
	}
	if cfg.GlobalAccess != nil {
		if err := cfg.GlobalAccess.Validate(); err != nil {
			return nil, fmt.Errorf("proxy: %v", err)
		}
	}
	if cfg.UpstreamSSECKey != nil && cfg.UpstreamScheme != "https" {
		// S3 refuses SSE-C over plain http, and rightly: the key would cross
		// the network in the clear on every request. Refusing here means a
		// misconfigured deployment fails at startup instead of on its first
		// upload — or worse, against a store that does not refuse it.
		return nil, errors.New("proxy: an upstream SSE-C key requires an https upstream endpoint")
	}
	if cfg.ListFallback != nil && cfg.ListFallbackTimeout < 0 {
		return nil, errors.New("proxy: a listing fallback needs a non-negative timeout")
	}
	if cfg.ListIndex != nil && cfg.ListFallback == nil {
		return nil, errors.New("proxy: the list index needs the listing fallback")
	}

	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConns = 512
	transport.MaxIdleConnsPerHost = 128
	transport.IdleConnTimeout = 90 * time.Second
	if cfg.rootCAs != nil {
		transport.TLSClientConfig = &tls.Config{RootCAs: cfg.rootCAs, MinVersion: tls.VersionTLS12}
	}

	h := &Handler{
		cfg: cfg,
		verifier: &sigv4.Verifier{
			Host:         cfg.AllowedSourceEndpoint,
			MaxClockSkew: cfg.MaxClockSkew,
		},
		access:    &observability.Recorder{TenantLabel: cfg.TenantMetricLabel},
		transport: transport,
		fillSlots: make(chan struct{}, maxConcurrentFills),
	}
	if cfg.UpstreamSSECKey != nil {
		h.repairs = newRepairer(h)
	}
	if cfg.ListFallback != nil {
		h.listingWork = newListingWork()
		if cfg.ListFallbackRefreshDelay > 0 {
			h.listingRefresh = newListingRefresher(h, cfg.ListFallbackRefreshDelay)
		}
	}
	h.proxy = &httputil.ReverseProxy{
		// The request handed to ServeHTTP already carries the absolute
		// upstream URL, so there is nothing left to direct.
		Director: func(*http.Request) {},
		// Every upstream response to an object read goes through
		// inspectRead, which is where a legacy plaintext object is told
		// apart from an encrypted one. See encryption.go. Listings take a
		// detour first when there is a fallback for them, see listing.go.
		Transport:      roundTripperFunc(h.forward),
		FlushInterval:  -1, // flush every write: object downloads stream
		ModifyResponse: h.modifyResponse,
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			if st := requestStateFrom(r.Context()); st != nil && neverSent(err) {
				// The object store never saw this request, so a write in it
				// changed nothing — see Write.End in internal/listcache.
				st.settleWrite(listcache.Refused)
			}
			log.WithError(err).Warn("upstream request failed")
			s3.WriteError(w, http.StatusBadGateway, "InternalError", "The proxy could not reach the object store.")
		},
	}
	return h, nil
}

// Close stops the background work the handler started on its own — the
// encryption repairs and the listing refreshes — and waits for it to let go
// of what it holds upstream. Call it after the listeners have shut down and
// before the cache is closed.
func (h *Handler) Close() {
	// Repairs first: finishing one drops listings, which schedules refreshes.
	// Then nothing new is scheduled, and what is running is cancelled.
	h.repairs.close()
	h.listingRefresh.close()
	h.listingWork.close()
}

// ListFallback is the listing fallback this handler was configured with, or
// nil, for a caller that has to offer a way to purge it.
func (h *Handler) ListFallback() *listcache.Cache { return h.cfg.ListFallback }

// UpstreamAddr is the endpoint this handler forwards to, for a caller that
// has to report it at startup. Empty means "auto-detect from the region".
func (h *Handler) UpstreamAddr() (scheme, endpoint string) {
	return h.cfg.UpstreamScheme, h.cfg.UpstreamEndpoint
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	rec := observability.NewStatusRecorder(w)
	entry := &observability.AccessLog{Method: r.Method, Path: r.URL.Path}

	proxyReq, st, err := h.prepare(rec, r, entry)
	if err != nil || proxyReq == nil {
		h.access.Finish(entry, rec.Status(), time.Since(start))
		return
	}
	// The claim a write puts on its key is released here rather than in the
	// response hook, because this is the one place that runs whatever
	// happened to the request — including the upstream being unreachable.
	if st.mutation != nil {
		defer st.mutation.End()
	}
	defer func() { h.endListingWrite(st.listingWrite, st.listingWriteOutcome(), st.droppedListings...) }()
	defer h.peerEnd(st)
	defer st.readTicket.Release()

	if h.serveCachedRead(rec, r, proxyReq, st) {
		entry.Cache = st.cacheResult
		h.access.Finish(entry, rec.Status(), time.Since(start))
		return
	}

	if st.operation.Kind == s3.GetBucketLocation {
		h.serveBucketLocation(rec)
		h.access.Finish(entry, rec.Status(), time.Since(start))
		return
	}

	if st.operation.Kind == s3.CopyObject {
		h.serveCopy(rec, proxyReq.WithContext(r.Context()), st)
		h.access.Finish(entry, rec.Status(), time.Since(start))
		return
	}

	if h.serveConditionalPutOverPlaintext(rec, proxyReq, st) {
		h.access.Finish(entry, rec.Status(), time.Since(start))
		return
	}

	h.proxy.ServeHTTP(rec, proxyReq.WithContext(withRequestState(r.Context(), st)))
	entry.Cache = st.cacheResult
	h.access.Finish(entry, rec.Status(), time.Since(start))
}

// prepare runs the whole per-request lifecycle up to the point where the
// request is ready to be forwarded: verify, resolve, inject, authorize,
// re-sign. It returns (nil, nil, nil) when it has already answered the
// request itself — a rejection, or a batch delete in which policy refused
// every key.
func (h *Handler) prepare(w http.ResponseWriter, r *http.Request, entry *observability.AccessLog) (*http.Request, *requestState, error) {
	if err := h.validateSourceIP(r); err != nil {
		h.reject(w, entry, http.StatusForbidden, "AccessDenied", err)
		return nil, nil, err
	}

	// Classify before authenticating: an operation this proxy does not
	// implement is refused whether or not the caller holds a valid
	// credential, so an unsupported call can never fall through to the
	// upstream by accident.
	op, err := s3.Classify(r)
	if errors.Is(err, s3.ErrCustomerKey) {
		// The one refusal worth explaining outside debug mode: the client
		// can fix it, and the message is fixed text that never repeats a
		// header value.
		entry.Allowed, entry.Reason = false, err.Error()
		s3.WriteError(w, http.StatusBadRequest, "InvalidRequest", s3.CustomerKeyMessage)
		return nil, nil, err
	}
	if err != nil {
		status := http.StatusForbidden
		if errors.Is(err, s3.ErrInvalidKey) {
			status = http.StatusBadRequest
		}
		h.reject(w, entry, status, "AccessDenied", err)
		return nil, nil, err
	}
	entry.Operation = string(op.Kind)
	entry.Key, entry.SourceKey = op.Key, op.SourceKey
	if op.Kind == s3.ListObjects {
		entry.Key = op.ListPrefix
	}

	if h.cfg.ReadOnly && !isReadMethod(r.Method) {
		err := fmt.Errorf("proxy is in read-only mode")
		h.reject(w, entry, http.StatusForbidden, "AccessDenied", err)
		return nil, nil, err
	}

	current := h.cfg.Policy.Current()
	identity, err := h.authenticate(current, r)
	if err != nil {
		h.reject(w, entry, http.StatusForbidden, "AccessDenied", err)
		return nil, nil, err
	}
	entry.Tenant, entry.Level = identity.Tenant, identity.Level

	st := &requestState{
		policy:         current,
		identity:       identity,
		operation:      op,
		maxRewriteSize: h.cfg.Limits.RewriteBody,
	}

	// A batch delete is authorized key by key inside prepareBody, because
	// its keys live in the request body. Everything else has exactly one
	// subject: the object key, or the prefix of a listing.
	switch {
	case op.Kind == s3.DeleteObjects:
	case op.NamesNoKey():
		// About the bucket, not about anything in it: authenticating the
		// caller is the whole check. The bucket is shared by every tenant,
		// so that it exists is not any one tenant's to hide.
		entry.Allowed = true
	case op.Kind == s3.CopyObject:
		// Two keys, two decisions: reading the source and writing the
		// destination, each under its own rule. The access log names the
		// rule that refused, or the destination's when both allow.
		if err := h.authorize(w, entry, current, identity, op.SourceKey, http.MethodGet); err != nil {
			return nil, nil, err
		}
		if err := h.authorize(w, entry, current, identity, op.Key, http.MethodPut); err != nil {
			return nil, nil, err
		}
	default:
		subject := op.Key
		if op.Kind == s3.ListObjects {
			subject = op.ListPrefix
		}
		if err := h.authorize(w, entry, current, identity, subject, r.Method); err != nil {
			return nil, nil, err
		}
	}

	h.beginCaching(st)

	proxyReq, err := h.buildUpstreamRequest(r, st)
	if op.Kind == s3.DeleteObjects && err == nil {
		h.peerBegin(st, st.deletedKeys...)
	}
	if h.cfg.Cache != nil && op.Kind == s3.DeleteObjects && len(st.deletedKeys) > 0 {
		// A batch delete's keys only become known while its body is being
		// authorized, which is why this one claim happens after the request
		// has been built rather than before.
		st.mutation = h.cfg.Cache.BeginMutation(st.deletedKeys...)
	}
	if op.Kind == s3.DeleteObjects && err == nil {
		h.beginListingWrite(st, st.deletedKeys...)
	}
	if op.Kind == s3.DeleteObjects {
		// A batch delete is authorized inside the body preparation, so its
		// outcome only becomes known here.
		entry.Rule = st.rule
		entry.DeniedKeys = len(st.deniedDeletes)
		entry.Allowed = err == nil
	}
	if err != nil {
		st.readTicket.Release()
		if st.mutation != nil {
			// Nothing is going upstream, so nothing is going to release
			// this claim later.
			st.mutation.End()
			st.mutation = nil
		}
		// Nothing is going upstream, so nothing can have changed.
		st.listingWrite.End(listcache.Refused)
		if errors.Is(err, errAllKeysDenied) {
			// Nothing survived authorization, so there is no upstream call
			// to make — answer with the per-key AccessDenied entries S3
			// would have returned.
			entry.Reason = err.Error()
			s3.WriteDeleteResult(w, st.deniedDeletes)
			return nil, nil, nil
		}
		status := http.StatusBadRequest
		code := "InvalidRequest"
		if errors.Is(err, s3.ErrUnsupportedOperation) {
			status, code = http.StatusForbidden, "AccessDenied"
		}
		if errors.Is(err, listindex.ErrBadToken) {
			code = "InvalidArgument"
		}
		h.reject(w, entry, status, code, err)
		return nil, nil, err
	}
	return proxyReq, st, nil
}

// authorize decides one key for one method, records the decision on the
// access log, and answers the request when it is refused.
func (h *Handler) authorize(w http.ResponseWriter, entry *observability.AccessLog, current *policy.Policy, identity *policy.Identity, subject, method string) error {
	decision := current.AuthorizeIdentity(identity, subject, method)
	entry.Rule, entry.Allowed = decision.Rule, decision.Allowed
	if !decision.Allowed {
		err := fmt.Errorf("policy denies %s on %q for level %q", method, subject, identity.Level)
		h.reject(w, entry, http.StatusForbidden, "AccessDenied", err)
		return err
	}
	return nil
}

// reject answers a refused request. The body is an S3-shaped error so SDK
// clients surface something meaningful; the internal reason is logged, and
// only echoed to the client in debug mode.
func (h *Handler) reject(w http.ResponseWriter, entry *observability.AccessLog, status int, code string, err error) {
	entry.Allowed = false
	entry.Reason = err.Error()
	message := "Access Denied."
	if h.cfg.Debug {
		message = err.Error()
	}
	s3.WriteError(w, status, code, message)
}

// authenticate verifies the inbound SigV4 header signature and resolves the
// identity behind it.
//
// The secret is never stored: it is recomputed from the pepper for this one
// access-key id, the client's canonical request is reconstructed with it, and
// the two Authorization headers are compared in constant time. An anonymous
// request has no Authorization header and fails at the first step; an unknown
// access-key id fails at resolution; a forged signature fails at the
// comparison. All three are the same 403 to the client.
//
// The global credential, when there is one, is looked at first: its id is
// fixed rather than derived, and it takes precedence over a tenant id the
// pattern would also have matched.
func (h *Handler) authenticate(current *policy.Policy, r *http.Request) (*policy.Identity, error) {
	cred, err := h.verifier.ReadCredential(r)
	if err != nil {
		return nil, err
	}
	identity := h.cfg.GlobalAccess.Resolve(cred.AccessKeyID)
	if identity == nil {
		if identity, err = current.ResolveIdentity(cred.AccessKeyID, h.cfg.Pepper); err != nil {
			return nil, err
		}
	}
	if err := h.verifier.Verify(r, cred, identity.SecretAccessKey); err != nil {
		return nil, err
	}
	return identity, nil
}

func (h *Handler) validateSourceIP(req *http.Request) error {
	ip, _, _ := net.SplitHostPort(req.RemoteAddr)
	userIP := net.ParseIP(ip)
	for _, subnet := range h.cfg.AllowedSourceSubnet {
		if subnet.Contains(userIP) {
			return nil
		}
	}
	return fmt.Errorf("source IP %s not allowed", ip)
}

// isReadMethod reports whether an HTTP method is a non-mutating S3 read.
func isReadMethod(method string) bool {
	return method == http.MethodGet || method == http.MethodHead
}

// requestState is everything the response side needs to know about a request
// it is answering. It travels on the upstream request's context so that one
// shared ReverseProxy can serve every tenant.
type requestState struct {
	policy    *policy.Policy
	identity  *policy.Identity
	operation *s3.Operation

	// deniedDeletes are the batch-delete keys (client-facing) policy
	// refused. They are merged back into the upstream response as per-key
	// AccessDenied entries, which is what S3 itself does for a key the
	// caller may not delete.
	deniedDeletes []string

	// rule is the policy rule a body-level authorization matched, for the
	// access log — the URL-level path records it directly on the entry.
	rule string

	// maxRewriteSize mirrors Limits.RewriteBody so the response rewrite
	// needs nothing but this struct.
	maxRewriteSize int64

	// cacheKey names the upstream object this request addresses, empty when
	// the operation addresses no single object or there is no cache.
	cacheKey string

	// cacheResult is what the lookup found, for the access log and the
	// X-Cache header.
	cacheResult string

	// mutation is this request's claim on its key while it writes to the
	// object store. It is released in ServeHTTP.
	mutation *cache.Mutation

	// readTicket is taken before an object read is sent upstream, so that
	// its response is not cached if the key was invalidated in the meantime.
	// It is released in ServeHTTP. See cache.Watch.
	readTicket *cache.Ticket

	// peerKeys are the keys this request's write announced to peers, and
	// peerEnded says the outcome has been announced too. See peer.go.
	peerKeys  []string
	peerEnded bool

	// uploadHeader is what the client said about the object it is uploading,
	// which is what a later read of it should report back.
	uploadHeader http.Header

	// deletedKeys are the upstream keys a batch delete is about to remove.
	deletedKeys []string

	// unconfirmed records that the object store accepted this write without
	// confirming the customer key, so what the cache keeps of it is marked
	// for its encryption to be checked.
	unconfirmed bool

	// listingWrite is this request's claim on the listings its write may
	// change. Like mutation, it is released in ServeHTTP at the latest.
	listingWrite *listcache.Write

	// droppedListings are listings this request's write dropped before its
	// claim was released, to be refreshed when it is.
	droppedListings []listcache.Stale

	// writeOutcome is what became of this request's write, once
	// writeSettled says it is known: refused, never received, or answered.
	// A write still unsettled when the request is over was sent and never
	// answered. See settleWrite.
	writeOutcome listcache.Outcome
	writeSettled bool

	// bodyTracked and bodySent say whether the upstream request had a body,
	// and whether it was read to its end. The transport reads it on a
	// goroutine of its own, hence the atomic.
	bodyTracked bool
	bodySent    atomic.Bool

	// indexCursor is the position a continuation token the list index
	// minted names, and indexToken that token; nil and empty for any other
	// listing. See openIndexCursor.
	indexCursor *listindex.Cursor
	indexToken  string
}

type requestStateKey struct{}

func withRequestState(ctx context.Context, st *requestState) context.Context {
	return context.WithValue(ctx, requestStateKey{}, st)
}

func requestStateFrom(ctx context.Context) *requestState {
	st, _ := ctx.Value(requestStateKey{}).(*requestState)
	return st
}
