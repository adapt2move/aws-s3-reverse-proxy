// Command aws-s3-reverse-proxy runs the multi-tenant S3 reverse proxy.
//
// This file is the process, not the proxy: it reads configuration, builds the
// handler out of internal/…, puts listeners in front of it, and shuts them
// down in the right order. Everything a request does lives in internal/proxy.
package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	_ "net/http/pprof"

	log "github.com/sirupsen/logrus"

	"github.com/Kriechi/aws-s3-reverse-proxy/internal/cache"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/config"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/listcache"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/listindex"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/observability"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/peersync"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/policy"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/proxy"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/sigv4"
)

func main() {
	opts := config.Parse()
	if err := config.LoadSecrets(&opts); err != nil {
		log.Fatal(err)
	}

	log.SetLevel(log.InfoLevel)
	if opts.Debug {
		log.SetLevel(log.DebugLevel)
	}

	handler, store, objectCache, err := buildProxy(opts)
	if err != nil {
		log.Fatal(err)
	}
	peers, err := buildPeerSync(opts, handler, objectCache)
	if err != nil {
		log.Fatal(err)
	}
	logStartup(opts, handler, store)
	logPeerSyncStartup(opts)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go store.Watch(ctx, opts.PolicyReloadInterval)
	go watchSIGHUP(ctx, store)

	// ready flips to false the moment a shutdown starts, so a load balancer
	// stops routing new requests while the ones already in flight finish.
	var ready atomic.Bool
	ready.Store(true)

	servers := listeners(opts, handler, objectCache, handler.ListFallback(), peers, &ready)
	var stopPeerServer func()
	if peers != nil {
		peerServer, err := servePeers(opts, peers)
		if err != nil {
			log.WithError(err).Fatal("could not start peer listener")
		}
		stopPeerServer = peerServer.Stop
		peers.Start()
	}

	<-ctx.Done()
	stop() // a second signal terminates immediately instead of hanging
	ready.Store(false)
	if opts.ShutdownDelay > 0 {
		log.Infof("Shutting down: /readyz now fails, waiting %s before draining.", opts.ShutdownDelay)
		time.Sleep(opts.ShutdownDelay)
	}
	log.Infof("Draining in-flight requests, up to %s.", opts.ShutdownTimeout)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), opts.ShutdownTimeout)
	defer cancel()
	drained := true
	for _, server := range servers {
		if err := server.Shutdown(shutdownCtx); err != nil {
			drained = false
			log.WithError(err).Warn("server did not shut down cleanly")
		}
	}
	// Background encryption repairs hold multipart uploads open upstream and
	// may still be invalidating cache entries, so they stop — and abandon
	// what they started — before the cache does.
	handler.Close()
	// After the handler, so that the repairs' last invalidations are handed
	// over too, and before the cache, which the sync still reads.
	if peers != nil {
		closing, cancelClose := context.WithTimeout(context.Background(), peerHandoverTimeout)
		peers.Close(closing, drained)
		cancelClose()
		stopPeerServer()
	}
	if objectCache != nil {
		// After the listeners, so that nothing is still being written into
		// the cache when it stops. What it holds stays on disk until the
		// next start, which discards it.
		if err := objectCache.Close(); err != nil {
			log.WithError(err).Warn("cache did not close cleanly")
		}
	}
	log.Info("Shutdown complete.")
}

// buildProxy loads the policy and assembles the handler from it.
//
// It is the whole of startup that can fail on configuration, kept in one
// function that returns an error rather than scattered across main: a
// misconfigured deployment has to stop here, before anything is listening.
func buildProxy(opts config.Options) (*proxy.Handler, *policy.Store, *cache.Cache, error) {
	scheme, endpoint, err := config.ParseUpstreamEndpoint(opts.UpstreamEndpoint, opts.UpstreamInsecure)
	if err != nil {
		return nil, nil, nil, err
	}
	subnets, err := config.ParseSubnets(opts.AllowedSourceSubnet)
	if err != nil {
		return nil, nil, nil, err
	}
	if opts.UpstreamAccessKeyID == "" || opts.UpstreamSecretAccessKey == "" {
		return nil, nil, nil, errors.New("no upstream credentials configured")
	}
	// Checked here as well as in proxy.New, so that a deployment that would
	// send the key in the clear stops before anything is opened.
	if opts.UpstreamSSECKey != nil && scheme != "https" {
		return nil, nil, nil, errors.New("UPSTREAM_SSE_C_KEY requires an https upstream endpoint: the key would otherwise cross the network in the clear")
	}

	// An unparseable or contradictory policy must never start serving: there
	// is no safe default rule list, and an empty one would deny every request
	// while looking like a healthy process.
	store, err := policy.NewStore(opts.PolicyFile)
	if err != nil {
		return nil, nil, nil, err
	}
	store.OnReload = reportReload(store, opts)

	index, err := buildListIndex(opts)
	if err != nil {
		return nil, nil, nil, err
	}
	listings, err := buildListFallback(opts, index)
	if err != nil {
		return nil, nil, nil, err
	}

	objectCache, err := buildCache(opts)
	if err != nil {
		return nil, nil, nil, err
	}

	var globalAccess *policy.GlobalAccess
	if opts.GlobalAccessEnabled() {
		globalAccess = &policy.GlobalAccess{
			AccessKeyID:     opts.GlobalAccessKeyID,
			SecretAccessKey: opts.GlobalSecretAccessKey,
			Permission:      policy.Permission(opts.GlobalAccessPermission),
		}
	}

	// The handler tells the sync about writes, and the sync hands the
	// handler the listings a peer's write dropped; one of them has to exist
	// first, so the handler gets a forwarder that the sync is put behind.
	var peerSync *peerForwarder
	if opts.PeerSync {
		peerSync = &peerForwarder{}
	}

	handler, err := proxy.New(proxy.Config{
		Debug:                 opts.Debug,
		ReadOnly:              opts.ReadOnly,
		UpstreamScheme:        scheme,
		UpstreamEndpoint:      endpoint,
		UpstreamRegion:        opts.UpstreamRegion,
		AllowedSourceEndpoint: opts.AllowedSourceEndpoint,
		AllowedSourceSubnet:   subnets,
		Policy:                store,
		Pepper:                opts.Pepper,
		GlobalAccess:          globalAccess,
		UpstreamSigner:        sigv4.NewSigner(opts.UpstreamAccessKeyID, opts.UpstreamSecretAccessKey),
		MaxClockSkew:          opts.MaxClockSkew,
		Limits: proxy.Limits{
			ChunkedBody: opts.MaxChunkedBodySize,
			DeleteBody:  opts.MaxDeleteBodySize,
			RewriteBody: opts.MaxRewriteBodySize,
		},
		TenantMetricLabel:        opts.TenantMetricLabel,
		Cache:                    objectCache,
		CacheWrites:              opts.CacheWrites,
		CacheRangeFills:          opts.CacheRangeFills,
		ListFallback:             listings,
		ListFallbackTimeout:      opts.ListFallbackTimeout,
		ListFallbackRefreshDelay: opts.ListFallbackRefreshDelay,
		ListIndex:                index,
		UpstreamSSECKey:          opts.UpstreamSSECKey,
		RepairPlaintext:          opts.UpstreamSSECRepair,
		Peers:                    peerSyncOrNil(peerSync),
	})
	if err != nil {
		if objectCache != nil {
			_ = objectCache.Close()
		}
		return nil, nil, nil, err
	}
	return handler, store, objectCache, nil
}

// buildCache opens the local object cache, or returns nil when none was
// configured.
//
// A cache directory that cannot be opened is fatal rather than a warning that
// quietly halves the deployment's throughput expectations: an operator who
// asked for a cache and silently did not get one has no way to notice.
func buildCache(opts config.Options) (*cache.Cache, error) {
	if !opts.CacheEnabled() {
		return nil, nil
	}
	immutable, err := immutableKeys(opts.CacheImmutable)
	if err != nil {
		return nil, err
	}
	c, err := cache.New(cache.Options{
		Dir:           opts.CacheDir,
		MaxBytes:      opts.CacheMaxBytes,
		MaxEntries:    opts.CacheMaxEntries,
		MaxObjectSize: opts.CacheMaxObjectSize,
		MaxAge:        opts.CacheMaxAge,
		Immutable:     immutable,
		Logf:          func(format string, args ...any) { log.Warnf(format, args...) },
	})
	if err != nil {
		return nil, err
	}
	observability.RegisterCacheStats(func() observability.CacheStats {
		s := c.Stats()
		return observability.CacheStats{
			Entries:       s.Entries,
			Bytes:         s.Bytes,
			Capacity:      s.Capacity,
			Stored:        s.Stored,
			Dropped:       s.Dropped,
			Invalidations: s.Invalidations,
			Evictions:     s.Evictions,
			EvictedBytes:  s.EvictedBytes,
		}
	})
	return c, nil
}

// immutableKeys turns the --cache-immutable patterns into a test for cache
// keys, which have the same bucket/key form.
func immutableKeys(patterns []string) (func(key string) bool, error) {
	var matchers []*regexp.Regexp
	for _, pattern := range patterns {
		if pattern = strings.TrimSpace(pattern); pattern == "" {
			continue
		}
		re, err := policy.CompilePathPattern(pattern)
		if err != nil {
			return nil, fmt.Errorf("--cache-immutable %q: %w", pattern, err)
		}
		matchers = append(matchers, re)
	}
	return func(key string) bool {
		return slices.ContainsFunc(matchers, func(re *regexp.Regexp) bool { return re.MatchString(key) })
	}, nil
}

// buildListFallback creates the listing fallback, or returns nil when it was
// not asked for.
//
// Each bound is required rather than defaulted away: a timeout of zero would
// answer every listing from memory, and an age of zero would never answer
// one, and neither is what somebody who turned this on meant.
func buildListFallback(opts config.Options, index *listindex.Index) (*listcache.Cache, error) {
	if !opts.ListFallback {
		return nil, nil
	}
	switch {
	case opts.ListFallbackTimeout < 0:
		return nil, errors.New("--list-fallback-timeout must be non-negative")
	case opts.ListFallbackMaxAge <= 0:
		return nil, errors.New("--list-fallback-max-age must be positive")
	case opts.ListFallbackMaxBytes <= 0:
		return nil, errors.New("--list-fallback-max-bytes must be positive")
	case opts.ListFallbackRefreshDelay < 0:
		return nil, errors.New("--list-fallback-refresh-delay must not be negative")
	}
	options := listcache.Options{
		MaxBytes: opts.ListFallbackMaxBytes,
		MaxAge:   opts.ListFallbackMaxAge,
	}
	if index != nil {
		// The index treats a key as changed for exactly as long as the
		// fallback does, by following the same write tracking.
		options.Observer = index
	}
	listings := listcache.New(options)
	observability.RegisterListFallbackStats(func() observability.ListFallbackStats {
		s := listings.Stats()
		return observability.ListFallbackStats{
			Entries:       s.Entries,
			Bytes:         s.Bytes,
			Capacity:      s.Capacity,
			Stored:        s.Stored,
			Refreshed:     s.Refreshed,
			Dropped:       s.Dropped,
			Invalidations: s.Invalidations,
		}
	})
	return listings, nil
}

// buildListIndex creates the list index, or returns nil when no scope was
// configured. It needs the listing fallback, whose write tracking it follows
// and whose second tier it is.
func buildListIndex(opts config.Options) (*listindex.Index, error) {
	if !opts.ListIndexEnabled() {
		return nil, nil
	}
	switch {
	case !opts.ListFallback:
		return nil, errors.New("--list-index-scope requires --list-fallback")
	case opts.ListIndexMaxBytes <= 0:
		return nil, errors.New("--list-index-max-bytes must be positive")
	case opts.ListIndexMaxAge <= 0:
		return nil, errors.New("--list-index-max-age must be positive")
	}
	var scopes []listindex.Scope
	for _, raw := range opts.ListIndexScopes {
		for _, line := range strings.Split(raw, ",") {
			if strings.TrimSpace(line) == "" {
				continue
			}
			scope, err := listindex.ParseScope(line)
			if err != nil {
				return nil, err
			}
			scopes = append(scopes, scope)
		}
	}
	index, err := listindex.New(listindex.Options{
		Scopes:       scopes,
		MaxBytes:     opts.ListIndexMaxBytes,
		MaxAge:       opts.ListIndexMaxAge,
		CursorSecret: opts.Pepper,
	})
	if err != nil {
		return nil, err
	}
	observability.RegisterListIndexStats(func() observability.ListIndexStats {
		s := index.Stats()
		return observability.ListIndexStats(s)
	})
	return index, nil
}

// listeners starts every server this process serves on and returns them in
// shutdown order.
//
// The admin endpoints (metrics, health) never share a listener with the S3
// API: on that one, a path like /healthz is indistinguishable from a bucket
// named "healthz". They may share one with each other, which is what the
// address-keyed mux below allows.
func listeners(opts config.Options, handler http.Handler, objectCache *cache.Cache, listings *listcache.Cache, peers *peersync.Syncer, ready *atomic.Bool) []*http.Server {
	var servers []*http.Server

	if addr := opts.PprofListenAddr; isListenAddr(addr) {
		// avoid leaking pprof to the main application http servers
		pprofMux := http.DefaultServeMux
		http.DefaultServeMux = http.NewServeMux()
		log.Infof("Listening for pprof connections on %s", addr)
		servers = append(servers, serveAsync(&http.Server{Addr: addr, Handler: pprofMux}))
	}

	adminMuxes := map[string]*http.ServeMux{}
	adminMux := func(addr string) *http.ServeMux {
		if mux, ok := adminMuxes[addr]; ok {
			return mux
		}
		mux := http.NewServeMux()
		adminMuxes[addr] = mux
		return mux
	}

	if addr := opts.MetricsListenAddr; isListenAddr(addr) {
		adminMux(addr).Handle("/metrics", observability.MetricsHandler())
		handler = observability.InstrumentHandler(handler)
		log.Infof("Serving Prometheus metrics on %s/metrics", addr)
	}
	if addr := opts.HealthListenAddr; isListenAddr(addr) {
		observability.RegisterHealth(adminMux(addr), ready)
		log.Infof("Serving /healthz and /readyz on %s", addr)
		var purge []cache.PurgeTarget
		if objectCache != nil {
			purge = append(purge, objectCache.PurgeTarget())
		}
		if listings != nil {
			purge = append(purge, cache.PurgeTarget{What: "listings", Size: listings.Size, Purge: listings.Purge})
		}
		if peers != nil && len(purge) > 0 {
			// A purge is for a change nobody can name the keys of, and the
			// peer's cache holds the same objects: it is purged too.
			last := &purge[len(purge)-1]
			emptyIt := last.Purge
			last.Purge = func() error {
				err := emptyIt()
				peers.Purged()
				return err
			}
		}
		if len(purge) > 0 {
			adminMux(addr).Handle("/cache/purge", cache.PurgeHandler(opts.CachePurgeToken, purge...))
			log.Infof("Serving POST %s/cache/purge to empty the object cache and the listing fallback", addr)
		}
	}
	for addr, mux := range adminMuxes {
		servers = append(servers, serveAsync(&http.Server{Addr: addr, Handler: mux}))
	}

	apiServer := &http.Server{Addr: opts.ListenAddr, Handler: handler}
	servers = append(servers, apiServer)
	go func() {
		var err error
		if len(opts.CertFile) > 0 || len(opts.KeyFile) > 0 {
			log.Infof("Listening for secure HTTPS connections on %s", opts.ListenAddr)
			err = apiServer.ListenAndServeTLS(opts.CertFile, opts.KeyFile)
		} else {
			log.Infof("Listening for HTTP connections on %s", opts.ListenAddr)
			err = apiServer.ListenAndServe()
		}
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	}()
	return servers
}

func logStartup(opts config.Options, handler *proxy.Handler, store *policy.Store) {
	scheme, endpoint := handler.UpstreamAddr()
	if endpoint != "" {
		log.Infof("Sending requests to upstream AWS S3 to endpoint %s://%s.", scheme, endpoint)
	} else {
		log.Infof("Auto-detecting S3 endpoint based on region: %s://s3.{region}.amazonaws.com", scheme)
	}
	for _, subnet := range opts.AllowedSourceSubnet {
		log.Infof("Allowing connections from %v.", subnet)
	}
	log.Infof("Accepting incoming requests for this endpoint: %v", opts.AllowedSourceEndpoint)
	current := store.Current()
	log.Infof("Loaded policy from %s: levels %v, %d rules.", opts.PolicyFile, current.Levels(), len(current.Rules()))
	if opts.ReadOnly {
		log.Infof("Read-only mode: only GET/HEAD are proxied; mutating requests are rejected with 403.")
	}
	logGlobalAccessStartup(opts, current)
	logEncryptionStartup(opts)
	logCacheStartup(opts)
	logListFallbackStartup(opts)
}

// logGlobalAccessStartup says whether a global credential is in force, and
// warns when its id also reads as a tenant's: the global credential wins, so
// that tenant would be locked out.
func logGlobalAccessStartup(opts config.Options, current *policy.Policy) {
	if !opts.GlobalAccessEnabled() {
		return
	}
	log.Infof("Global access is on: GLOBAL_ACCESS_KEY_ID addresses the whole bucket, unprefixed, with permission %q. "+
		"The policy rules do not apply to it; read-only mode, the operation whitelist, the cache and SSE-C do.",
		opts.GlobalAccessPermission)
	warnGlobalAccessCollision(opts, current)
}

// warnGlobalAccessCollision is checked at startup and again after every
// reload, since either side of the collision can change: the id with the
// environment, the pattern with the policy file.
func warnGlobalAccessCollision(opts config.Options, current *policy.Policy) {
	if !opts.GlobalAccessEnabled() {
		return
	}
	if _, err := current.ResolveIdentity(opts.GlobalAccessKeyID, opts.Pepper); err == nil {
		log.Warnf("GLOBAL_ACCESS_KEY_ID also matches identity.accessKeyIdPattern; requests with it are always treated as global access.")
	}
}

// logEncryptionStartup says what upstream encryption does and, as importantly,
// what it does not.
func logEncryptionStartup(opts config.Options) {
	if opts.UpstreamSSECKey == nil {
		if opts.UpstreamSSECRepair {
			log.Warnf("UPSTREAM_SSE_C_REPAIR is set without an UPSTREAM_SSE_C_KEY; it has no effect.")
		}
		return
	}
	log.Infof("Upstream SSE-C is on: object reads and writes carry the configured customer key.")
	switch {
	case !opts.UpstreamSSECRepair:
		log.Infof("Plaintext objects found by a read are served and left as they are " +
			"(UPSTREAM_SSE_C_REPAIR is off).")
	case opts.ReadOnly:
		log.Infof("Read-only mode: plaintext objects are served, but not re-encrypted.")
	default:
		log.Warnf("Plaintext objects found by a read are re-encrypted in place in the background " +
			"(UPSTREAM_SSE_C_REPAIR). This assumes nothing writes the bucket without the key: such a " +
			"writer replacing an object with identical bytes and new metadata just before a rewrite " +
			"lands would lose that metadata.")
	}
}

// logCacheStartup states what the cache will and will not do, in the terms an
// operator would have to reason about otherwise.
//
// The expiry line is the one that matters. Turning expiry off makes the cache
// correct only for as long as nothing outside this proxy writes to the
// bucket, which is a statement about the deployment rather than about the
// software — so it is said out loud at startup rather than left in the flag
// help for somebody to find afterwards.
func logCacheStartup(opts config.Options) {
	if !opts.CacheEnabled() {
		log.Infof("Object cache disabled; every read goes to the object store.")
		return
	}
	log.Infof("Caching object reads in %s: up to %d bytes, objects up to %d bytes. "+
		"The directory is emptied now and at every start; nothing cached survives a restart.",
		opts.CacheDir, opts.CacheMaxBytes, opts.CacheMaxObjectSize)
	for _, flag := range opts.RetiredCacheFlags {
		log.Warnf("%s has no effect any more: the cache keeps one file per object. Remove it.", flag)
	}
	// Said on every start, not only with a customer key: the cache stores
	// plaintext whatever the object store does to its own copy, and a
	// deployment relying on SSE-S3 or SSE-KMS gets no other hint of it.
	encryption := "whatever encryption the object store applies to its own copy"
	if opts.UpstreamSSECKey != nil {
		encryption = "SSE-C protects the object store, not this volume"
	}
	log.Warnf("Cached objects are stored unencrypted in %s (%s). Anyone who can read that volume "+
		"can read every tenant's cached objects; protect it accordingly.", opts.CacheDir, encryption)
	if opts.CacheMaxAge > 0 {
		log.Infof("After %s a cached object is checked against the object store, and only re-fetched if it changed.",
			opts.CacheMaxAge)
		if len(opts.CacheImmutable) > 0 {
			log.Infof("Except objects matching %s, which are served without checking: only writes through "+
				"this proxy invalidate them.", strings.Join(opts.CacheImmutable, ", "))
		}
	} else {
		log.Warnf("Cached objects never expire (--cache-max-age=0): only writes through this proxy invalidate them. " +
			"If anything else writes to the bucket, an object can be served stale indefinitely — " +
			"set --cache-max-age, or POST /cache/purge when it happens.")
	}
	if opts.CacheWrites {
		log.Infof("Uploads are cached as they are accepted.")
	}
	if opts.CacheRangeFills {
		log.Infof("A ranged read that misses fetches the whole object in the background.")
	}
	if opts.CachePurgeToken == "" {
		log.Warnf("POST /cache/purge is unauthenticated (CACHE_PURGE_TOKEN is unset): anything that " +
			"can reach the admin listener can empty the cache, and repeatedly doing so forces full " +
			"re-fetches from the object store.")
	}
}

// logListFallbackStartup says when a listing can be answered from memory, and
// what such an answer can miss.
func logListFallbackStartup(opts config.Options) {
	if !opts.ListFallback {
		return
	}
	if opts.ListFallbackTimeout == 0 {
		log.Infof("Listing fallback on: prefer the prefix index when it can answer. Other requests go to the object store; "+
			"on failure, a remembered answer up to %s old can be served (up to %d bytes in memory).",
			opts.ListFallbackMaxAge, opts.ListFallbackMaxBytes)
	} else {
		log.Infof("Listing fallback on: a listing the object store does not answer within %s, or fails with a "+
			"server error, is answered with the last answer it gave, if that is at most %s old (up to %d bytes in memory).",
			opts.ListFallbackTimeout, opts.ListFallbackMaxAge, opts.ListFallbackMaxBytes)
	}
	log.Warnf("Writes through this proxy drop the remembered listings they affect; writes that bypass it — "+
		"another replica, another client, a lifecycle rule — are not seen, and a listing served from memory "+
		"can miss them for up to %s.", opts.ListFallbackMaxAge)
	if opts.ListFallbackRefreshDelay > 0 {
		log.Infof("Remembered listings a write dropped are listed again in the background once writes "+
			"under them have settled for %s.", opts.ListFallbackRefreshDelay)
	}
	if !opts.CacheEnabled() && opts.CachePurgeToken == "" && isListenAddr(opts.HealthListenAddr) {
		log.Warnf("POST /cache/purge is unauthenticated (CACHE_PURGE_TOKEN is unset): anything that " +
			"can reach the admin listener can empty the listing fallback.")
	}
	if opts.ListIndexEnabled() {
		log.Infof("List index on for %s: learn complete live listings for up to %s (up to %d bytes in memory). Confirmed PUT and DELETE update the inventory.",
			strings.Join(opts.ListIndexScopes, ", "), opts.ListIndexMaxAge, opts.ListIndexMaxBytes)
	}
}

// reportReload is the store's window onto the operator. A rejected reload is
// logged at error level with the reason — it is the only signal that the file
// on disk is not the policy being enforced.
func reportReload(store *policy.Store, opts config.Options) func(policy.ReloadOutcome, error) {
	return func(outcome policy.ReloadOutcome, err error) {
		observability.RecordPolicyReload(string(outcome))
		switch outcome {
		case policy.ReloadRejected:
			log.WithError(err).Errorf("policy reload rejected, keeping the previously loaded policy from %s", store.Path())
		case policy.ReloadApplied:
			current := store.Current()
			log.WithFields(log.Fields{
				"levels": current.Levels(),
				"rules":  len(current.Rules()),
			}).Infof("reloaded policy from %s", store.Path())
			warnGlobalAccessCollision(opts, current)
		}
	}
}

// watchSIGHUP reloads the policy on demand, for deployments that would rather
// not wait out the poll interval.
func watchSIGHUP(ctx context.Context, store *policy.Store) {
	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)
	defer signal.Stop(hup)
	for {
		select {
		case <-ctx.Done():
			return
		case <-hup:
			store.ReloadNow()
		}
	}
}

// isListenAddr reports whether a flag value looks like an address:port we
// should listen on. Empty disables the endpoint.
func isListenAddr(addr string) bool {
	return len(addr) > 0 && len(strings.Split(addr, ":")) == 2
}

func serveAsync(server *http.Server) *http.Server {
	go func() {
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.WithError(err).Errorf("listener on %s stopped", server.Addr)
		}
	}()
	return server
}
