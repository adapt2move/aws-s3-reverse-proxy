// Package config is everything the process is told before it starts serving:
// command line flags, environment variables and mounted secrets.
//
// The split inside Options is by lifetime and sensitivity, and it is
// deliberate:
//
//   - policy     — a file, hot-reloadable, no secrets, nothing tenant-specific
//   - secrets    — environment or mounted secret only, never a flag and never
//     the policy file, so they cannot leak through `ps`, a
//     ConfigMap or a policy review
//   - deployment — flags or environment
package config

import (
	"fmt"
	"net"
	"os"
	"strings"
	"time"

	"github.com/alecthomas/kingpin/v2"

	"github.com/Kriechi/aws-s3-reverse-proxy/internal/ssec"
)

// Options is the parsed configuration of one process.
type Options struct {
	Debug                 bool
	ListenAddr            string
	MetricsListenAddr     string
	HealthListenAddr      string
	PprofListenAddr       string
	AllowedSourceEndpoint string
	AllowedSourceSubnet   []string
	UpstreamInsecure      bool
	UpstreamEndpoint      string
	UpstreamRegion        string
	CertFile              string
	KeyFile               string
	ReadOnly              bool
	TenantMetricLabel     bool

	// UpstreamSSECRepair rewrites plaintext objects found by a read under
	// the SSE-C key. It only means something with a key configured.
	UpstreamSSECRepair bool

	PolicyFile           string
	PolicyReloadInterval time.Duration

	// GlobalAccessPermission is what the global credential may do: "read" or
	// "full". It only means something once the credential itself is set.
	GlobalAccessPermission string

	// Cache. The whole feature is off unless CacheDir is set, and every
	// field below is ignored while it is empty.
	CacheDir           string
	CacheMaxBytes      int64
	CacheMaxEntries    int
	CacheMaxObjectSize int64
	CacheMaxAge        time.Duration
	CacheImmutable     []string
	CacheWrites        bool
	CacheRangeFills    bool
	CachePurgeToken    string

	// RetiredCacheFlags names the cache flags that were set although they no
	// longer do anything, so startup can say so instead of failing on them.
	RetiredCacheFlags []string

	// Listing fallback. Off unless ListFallback is set, and independent of
	// the object cache: it holds listings in memory, not objects on disk.
	ListFallback         bool
	ListFallbackTimeout  time.Duration
	ListFallbackMaxAge   time.Duration
	ListFallbackMaxBytes int64
	// ListFallbackRefreshDelay is how long writes have to settle before the
	// listings they dropped are listed again in the background; 0 disables.
	ListFallbackRefreshDelay time.Duration

	// Peer cache sync. Off unless PeerSync is set; see internal/peersync.
	PeerSync                     bool
	PeerListenAddr               string
	PeerSyncAllowPlaintext       bool
	PeerSyncSelf                 string
	PeerSyncPeers                []string
	PeerTLSCertFile              string
	PeerTLSKeyFile               string
	PeerTLSCAFile                string
	PeerSyncQueue                int
	PeerSyncReplicate            bool
	PeerSyncReplicateMaxObject   int64
	PeerSyncReplicateConcurrency int
	PeerSyncReplicateQueue       int
	PeerSyncWarmupMaxEntries     int
	PeerSyncGapPolicy            string
	PeerSyncUnresolvedHold       time.Duration
	// List index. Off unless ListIndexScopes names at least one
	// bucket/prefix; it needs the listing fallback.
	ListIndexScopes   []string
	ListIndexMaxBytes int64
	ListIndexMaxAge   time.Duration

	MaxClockSkew       time.Duration
	MaxChunkedBodySize int64
	MaxDeleteBodySize  int64
	MaxRewriteBodySize int64

	ShutdownTimeout time.Duration
	ShutdownDelay   time.Duration

	// Secrets, filled in from the environment by LoadSecrets.
	UpstreamAccessKeyID     string
	UpstreamSecretAccessKey string
	Pepper                  []byte

	// PeerSyncToken authenticates each gRPC request between peers.
	PeerSyncToken string

	// GlobalAccessKeyID and GlobalSecretAccessKey are the operator's
	// general-access credential. Both empty — the default — means there is
	// none, and every request is a tenant's.
	GlobalAccessKeyID     string
	GlobalSecretAccessKey string

	// UpstreamSSECKey is the customer key every object is encrypted with
	// upstream. Nil — no key configured — leaves upstream encryption alone.
	UpstreamSSECKey *ssec.Key
}

// Parse defines and parses the raw command line arguments.
func Parse() Options {
	var opts Options
	kingpin.Flag("verbose", "enable additional logging (env - VERBOSE)").Envar("VERBOSE").Short('v').BoolVar(&opts.Debug)
	kingpin.Flag("listen-addr", "address:port to listen for requests on (env - LISTEN_ADDR)").Default(":8099").Envar("LISTEN_ADDR").StringVar(&opts.ListenAddr)
	kingpin.Flag("metrics-listen-addr", "address:port to listen for Prometheus metrics on, empty to disable (env - METRICS_LISTEN_ADDR)").Default("").Envar("METRICS_LISTEN_ADDR").StringVar(&opts.MetricsListenAddr)
	kingpin.Flag("health-listen-addr", "address:port to serve /healthz and /readyz on, empty to disable (env - HEALTH_LISTEN_ADDR)").Default(":8100").Envar("HEALTH_LISTEN_ADDR").StringVar(&opts.HealthListenAddr)
	kingpin.Flag("pprof-listen-addr", "address:port to listen for pprof on, empty to disable (env - PPROF_LISTEN_ADDR)").Default("").Envar("PPROF_LISTEN_ADDR").StringVar(&opts.PprofListenAddr)
	kingpin.Flag("allowed-endpoint", "allowed endpoint (Host header) to accept for incoming requests (env - ALLOWED_ENDPOINT)").Envar("ALLOWED_ENDPOINT").Required().PlaceHolder("my.host.example.com:8099").StringVar(&opts.AllowedSourceEndpoint)
	kingpin.Flag("allowed-source-subnet", "allowed source IP addresses with netmask (env - ALLOWED_SOURCE_SUBNET)").Default("127.0.0.1/32").Envar("ALLOWED_SOURCE_SUBNET").StringsVar(&opts.AllowedSourceSubnet)
	kingpin.Flag("policy-file", "path to the policy file that defines identity, levels and the ordered rule list (env - POLICY_FILE)").Envar("POLICY_FILE").Required().PlaceHolder("/etc/s3proxy/policy.yaml").StringVar(&opts.PolicyFile)
	kingpin.Flag("policy-reload-interval", "how often to re-read the policy file, 0 to disable (SIGHUP always reloads) (env - POLICY_RELOAD_INTERVAL)").Envar("POLICY_RELOAD_INTERVAL").Default("30s").DurationVar(&opts.PolicyReloadInterval)
	kingpin.Flag("global-access-permission", "what the global credential (GLOBAL_ACCESS_KEY_ID / GLOBAL_SECRET_ACCESS_KEY) may do anywhere in the bucket: read or full (env - GLOBAL_ACCESS_PERMISSION)").Envar("GLOBAL_ACCESS_PERMISSION").Default("full").EnumVar(&opts.GlobalAccessPermission, "read", "full")
	kingpin.Flag("upstream-insecure", "use insecure HTTP for upstream connections when the endpoint carries no scheme (env - UPSTREAM_INSECURE)").Envar("UPSTREAM_INSECURE").BoolVar(&opts.UpstreamInsecure)
	kingpin.Flag("upstream-endpoint", "S3 endpoint for upstream connections; an http:// or https:// prefix selects the scheme (env - UPSTREAM_ENDPOINT)").Envar("UPSTREAM_ENDPOINT").PlaceHolder("http://minio.storage.svc:9000").StringVar(&opts.UpstreamEndpoint)
	// One knob, not two. The region a request is signed for upstream has
	// nothing to do with the region scope the client signed with — that one
	// is the client's business and is only ever used to verify its
	// signature. AWS_REGION is still honoured as the default so existing
	// deployments keep working.
	kingpin.Flag("upstream-region", "region to sign upstream requests for, and to auto-detect the AWS S3 endpoint from (env - UPSTREAM_REGION, falling back to AWS_REGION)").Envar("UPSTREAM_REGION").Default(envOr("AWS_REGION", "eu-central-1")).StringVar(&opts.UpstreamRegion)
	kingpin.Flag("cert-file", "path to the certificate file (env - CERT_FILE)").Envar("CERT_FILE").Default("").StringVar(&opts.CertFile)
	kingpin.Flag("key-file", "path to the private key file (env - KEY_FILE)").Envar("KEY_FILE").Default("").StringVar(&opts.KeyFile)
	kingpin.Flag("read-only", "reject every mutating request regardless of policy (env - READ_ONLY)").Envar("READ_ONLY").Default("false").BoolVar(&opts.ReadOnly)
	kingpin.Flag("upstream-sse-c-repair", "with UPSTREAM_SSE_C_KEY set, rewrite plaintext objects found by a read in place under the key; only safe once nothing writes the bucket without the key (env - UPSTREAM_SSE_C_REPAIR)").Envar("UPSTREAM_SSE_C_REPAIR").Default("false").BoolVar(&opts.UpstreamSSECRepair)
	kingpin.Flag("metrics-tenant-label", "add the tenant id as a Prometheus label; tenant count is unbounded, so consider the cardinality first (env - METRICS_TENANT_LABEL)").Envar("METRICS_TENANT_LABEL").Default("false").BoolVar(&opts.TenantMetricLabel)
	// Caching. One flag turns it on and the rest tune it, so a deployment
	// that does not want a cache carries none of this.
	kingpin.Flag("cache-dir", "directory to cache object reads in, unencrypted, emptied at every start; empty disables caching entirely (env - CACHE_DIR)").Envar("CACHE_DIR").PlaceHolder("/var/cache/s3proxy").StringVar(&opts.CacheDir)
	kingpin.Flag("cache-max-bytes", "the most disk the cache will ever use, writes in progress included (env - CACHE_MAX_BYTES)").Envar("CACHE_MAX_BYTES").Default("1073741824").Int64Var(&opts.CacheMaxBytes)
	kingpin.Flag("cache-max-entries", "how many objects the cache may hold, 0 for no limit; each one costs about 150 bytes of memory plus its key (env - CACHE_MAX_ENTRIES)").Envar("CACHE_MAX_ENTRIES").Default("0").IntVar(&opts.CacheMaxEntries)
	kingpin.Flag("cache-max-object-size", "largest object the cache will accept; bigger ones are proxied without being stored (env - CACHE_MAX_OBJECT_SIZE)").Envar("CACHE_MAX_OBJECT_SIZE").Default("67108864").Int64Var(&opts.CacheMaxObjectSize)
	kingpin.Flag("cache-max-age", "how long a cached object may be served before it is checked against the object store; 0 disables expiry entirely, which assumes this proxy is the only writer (env - CACHE_MAX_AGE)").Envar("CACHE_MAX_AGE").Default("10m").DurationVar(&opts.CacheMaxAge)
	kingpin.Flag("cache-immutable", "bucket/key pattern of objects that are never replaced once written, which --cache-max-age then does not apply to; repeatable, the key is the upstream one, tenant prefix included (env - CACHE_IMMUTABLE, one per line)").Envar("CACHE_IMMUTABLE").PlaceHolder("bucket/*/data/**").StringsVar(&opts.CacheImmutable)
	kingpin.Flag("cache-writes", "also cache the body of an accepted upload, so writing an object leaves it cached (env - CACHE_WRITES)").Envar("CACHE_WRITES").Default("true").BoolVar(&opts.CacheWrites)
	kingpin.Flag("cache-range-fills", "fetch the whole object in the background when a ranged read misses; without it a client that only reads ranges never fills the cache (env - CACHE_RANGE_FILLS)").Envar("CACHE_RANGE_FILLS").Default("true").BoolVar(&opts.CacheRangeFills)
	// Retired with the segment files they sized: the cache keeps one file
	// per object now. Still accepted, so a deployment that sets them keeps
	// starting, and reported at startup so it can drop them.
	var segmentSize, inlineMaxSize string
	kingpin.Flag("cache-segment-size", "no effect; the cache keeps one file per object (env - CACHE_SEGMENT_SIZE)").Envar("CACHE_SEGMENT_SIZE").Hidden().StringVar(&segmentSize)
	kingpin.Flag("cache-inline-max-size", "no effect; the cache keeps one file per object (env - CACHE_INLINE_MAX_SIZE)").Envar("CACHE_INLINE_MAX_SIZE").Hidden().StringVar(&inlineMaxSize)

	// The listing fallback trades consistency for availability during an
	// outage, so it is never on unless somebody asked for it.
	kingpin.Flag("list-fallback", "remember the last answer to each listing and serve it when the object store does not answer within --list-fallback-timeout or fails with a server error (env - LIST_FALLBACK)").Envar("LIST_FALLBACK").Default("false").BoolVar(&opts.ListFallback)
	kingpin.Flag("list-fallback-timeout", "how long to wait for the object store before answering a listing locally; 0 prefers a usable prefix index without a live call (env - LIST_FALLBACK_TIMEOUT)").Envar("LIST_FALLBACK_TIMEOUT").Default("1s").DurationVar(&opts.ListFallbackTimeout)
	kingpin.Flag("list-fallback-max-age", "how old a remembered listing may be and still be served; it bounds how long a write that bypassed this proxy can be missing from one (env - LIST_FALLBACK_MAX_AGE)").Envar("LIST_FALLBACK_MAX_AGE").Default("1h").DurationVar(&opts.ListFallbackMaxAge)
	kingpin.Flag("list-fallback-max-bytes", "how much memory remembered listings may occupy (env - LIST_FALLBACK_MAX_BYTES)").Envar("LIST_FALLBACK_MAX_BYTES").Default("67108864").Int64Var(&opts.ListFallbackMaxBytes)
	kingpin.Flag("list-fallback-refresh-delay", "how long writes under a prefix have to settle before the remembered listings they dropped are listed again in the background; 0 leaves them dropped until a client lists them (env - LIST_FALLBACK_REFRESH_DELAY)").Envar("LIST_FALLBACK_REFRESH_DELAY").Default("1s").DurationVar(&opts.ListFallbackRefreshDelay)

	// Peer sync. Off unless asked for: it opens a listener that hands out
	// decrypted objects to callers with the shared token and peer name.
	kingpin.Flag("peer-sync", "keep the caches of two proxy pods in step: invalidations, and copies of cached objects and listings (env - PEER_SYNC)").Envar("PEER_SYNC").Default("false").BoolVar(&opts.PeerSync)
	kingpin.Flag("peer-listen-addr", "address:port of the gRPC peer listener (env - PEER_LISTEN_ADDR)").Envar("PEER_LISTEN_ADDR").Default(":8101").StringVar(&opts.PeerListenAddr)
	kingpin.Flag("peer-sync-self", "this pod's name; a peer URL whose host starts with it is skipped (env - PEER_SYNC_SELF, default the hostname)").Envar("PEER_SYNC_SELF").Default(hostname()).StringVar(&opts.PeerSyncSelf)
	kingpin.Flag("peer-sync-peers", "base URLs of the peer listeners (https by default), this pod's own may be among them (env - PEER_SYNC_PEERS, comma-separated)").Envar("PEER_SYNC_PEERS").StringsVar(&opts.PeerSyncPeers)
	kingpin.Flag("peer-sync-allow-plaintext", "use gRPC without application TLS on an independently secured network (env - PEER_SYNC_ALLOW_PLAINTEXT)").Envar("PEER_SYNC_ALLOW_PLAINTEXT").Default("false").BoolVar(&opts.PeerSyncAllowPlaintext)
	kingpin.Flag("peer-tls-cert-file", "server certificate this pod presents to peers (env - PEER_TLS_CERT_FILE)").Envar("PEER_TLS_CERT_FILE").StringVar(&opts.PeerTLSCertFile)
	kingpin.Flag("peer-tls-key-file", "key of --peer-tls-cert-file (env - PEER_TLS_KEY_FILE)").Envar("PEER_TLS_KEY_FILE").StringVar(&opts.PeerTLSKeyFile)
	kingpin.Flag("peer-tls-ca-file", "CA that issued the peers' certificates (env - PEER_TLS_CA_FILE)").Envar("PEER_TLS_CA_FILE").StringVar(&opts.PeerTLSCAFile)
	kingpin.Flag("peer-sync-queue", "distinct keys whose invalidation may wait for an unreachable peer; beyond it the peer is told it missed some (env - PEER_SYNC_QUEUE)").Envar("PEER_SYNC_QUEUE").Default("4096").IntVar(&opts.PeerSyncQueue)
	kingpin.Flag("peer-sync-replicate", "also copy cached objects and remembered listings to the peer, not only invalidations (env - PEER_SYNC_REPLICATE)").Envar("PEER_SYNC_REPLICATE").Default("true").BoolVar(&opts.PeerSyncReplicate)
	kingpin.Flag("peer-sync-replicate-max-object-size", "largest object copied from the peer (env - PEER_SYNC_REPLICATE_MAX_OBJECT_SIZE)").Envar("PEER_SYNC_REPLICATE_MAX_OBJECT_SIZE").Default("16777216").Int64Var(&opts.PeerSyncReplicateMaxObject)
	kingpin.Flag("peer-sync-replicate-concurrency", "copies fetched from the peer at once (env - PEER_SYNC_REPLICATE_CONCURRENCY)").Envar("PEER_SYNC_REPLICATE_CONCURRENCY").Default("2").IntVar(&opts.PeerSyncReplicateConcurrency)
	kingpin.Flag("peer-sync-replicate-queue", "copies that may wait to be announced or fetched; more are dropped (env - PEER_SYNC_REPLICATE_QUEUE)").Envar("PEER_SYNC_REPLICATE_QUEUE").Default("1024").IntVar(&opts.PeerSyncReplicateQueue)
	kingpin.Flag("peer-sync-warmup-max-entries", "objects, and listings, a starting pod copies from its peer; 0 disables warm-up (env - PEER_SYNC_WARMUP_MAX_ENTRIES)").Envar("PEER_SYNC_WARMUP_MAX_ENTRIES").Default("10000").IntVar(&opts.PeerSyncWarmupMaxEntries)
	kingpin.Flag("peer-sync-gap-policy", "what to do on learning invalidations from the peer may have been missed: revalidate (serve unconfirmed objects only while the object store cannot be asked) or strict (env - PEER_SYNC_GAP_POLICY)").Envar("PEER_SYNC_GAP_POLICY").Default("revalidate").EnumVar(&opts.PeerSyncGapPolicy, "revalidate", "strict")
	kingpin.Flag("peer-sync-unresolved-hold", "how long after a write that was never answered its keys are invalidated once more, here and on the peer (env - PEER_SYNC_UNRESOLVED_HOLD)").Envar("PEER_SYNC_UNRESOLVED_HOLD").Default("2m").DurationVar(&opts.PeerSyncUnresolvedHold)
	// The list index is the listing fallback's second tier, and off unless
	// a scope is named.
	kingpin.Flag("list-index-scope", "bucket/prefix under which to learn inventories from complete live listings; repeatable, the prefix is the upstream one, tenant prefix included; requires --list-fallback (env - LIST_INDEX_SCOPES, one per line)").Envar("LIST_INDEX_SCOPES").PlaceHolder("bucket/tenant/").StringsVar(&opts.ListIndexScopes)
	kingpin.Flag("list-index-max-bytes", "how much memory the list index may occupy, all scopes together (env - LIST_INDEX_MAX_BYTES)").Envar("LIST_INDEX_MAX_BYTES").Default("134217728").Int64Var(&opts.ListIndexMaxBytes)
	kingpin.Flag("list-index-max-age", "how old an inventory may be, counted from the start of the live listing, and still be answered from (env - LIST_INDEX_MAX_AGE)").Envar("LIST_INDEX_MAX_AGE").Default("24h").DurationVar(&opts.ListIndexMaxAge)
	kingpin.Flag("list-index-interval", "Deprecated and ignored; the index learns from live listings").Envar("LIST_INDEX_INTERVAL").Hidden().Duration()
	kingpin.Flag("list-index-scan-timeout", "Deprecated and ignored; the index learns from live listings").Envar("LIST_INDEX_SCAN_TIMEOUT").Hidden().Duration()

	kingpin.Flag("max-clock-skew", "how far X-Amz-Date may be from this clock in either direction (env - MAX_CLOCK_SKEW)").Envar("MAX_CLOCK_SKEW").Default("15m").DurationVar(&opts.MaxClockSkew)
	kingpin.Flag("max-chunked-body-size", "cap on an aws-chunked body that has to be buffered to recover its checksum trailer (env - MAX_CHUNKED_BODY_SIZE)").Envar("MAX_CHUNKED_BODY_SIZE").Default("67108864").Int64Var(&opts.MaxChunkedBodySize)
	kingpin.Flag("max-delete-body-size", "cap on a DeleteObjects request body (env - MAX_DELETE_BODY_SIZE)").Envar("MAX_DELETE_BODY_SIZE").Default("2097152").Int64Var(&opts.MaxDeleteBodySize)
	kingpin.Flag("max-rewrite-body-size", "cap on an XML response buffered to strip the tenant prefix (env - MAX_REWRITE_BODY_SIZE)").Envar("MAX_REWRITE_BODY_SIZE").Default("33554432").Int64Var(&opts.MaxRewriteBodySize)
	kingpin.Flag("shutdown-timeout", "how long to wait for in-flight requests to finish on shutdown (env - SHUTDOWN_TIMEOUT)").Envar("SHUTDOWN_TIMEOUT").Default("30s").DurationVar(&opts.ShutdownTimeout)
	kingpin.Flag("shutdown-delay", "how long to keep serving after /readyz starts failing, so a load balancer can stop routing first (env - SHUTDOWN_DELAY)").Envar("SHUTDOWN_DELAY").Default("0s").DurationVar(&opts.ShutdownDelay)
	kingpin.Parse()
	if segmentSize != "" {
		opts.RetiredCacheFlags = append(opts.RetiredCacheFlags, "--cache-segment-size")
	}
	if inlineMaxSize != "" {
		opts.RetiredCacheFlags = append(opts.RetiredCacheFlags, "--cache-inline-max-size")
	}
	return opts
}

// CacheEnabled reports whether a cache was configured. One flag decides it,
// so a deployment cannot end up half-configured.
func (o Options) CacheEnabled() bool { return o.CacheDir != "" }

// hostname is this pod's name, which is what a StatefulSet's peers are
// addressed by.
func hostname() string {
	name, _ := os.Hostname()
	return name
}

// ListIndexEnabled reports whether a list index scope was configured.
func (o Options) ListIndexEnabled() bool { return len(o.ListIndexScopes) > 0 }

// envOr is the default for a flag that has an older environment variable to
// stay compatible with.
func envOr(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

// Where each secret may come from. Both a direct variable and a `…_FILE`
// pointing at a mounted secret are accepted; the file form is what a
// Kubernetes Secret volume gives you, and it keeps the value out of the
// process environment entirely.
const (
	envUpstreamCredentials  = "UPSTREAM_CREDENTIALS"
	envUpstreamAccessKey    = "UPSTREAM_ACCESS_KEY_ID"
	envUpstreamSecretKey    = "UPSTREAM_SECRET_ACCESS_KEY"
	envCredentialPepper     = "CREDENTIAL_PEPPER"
	envCachePurgeToken      = "CACHE_PURGE_TOKEN"
	envUpstreamSSECKey      = "UPSTREAM_SSE_C_KEY"
	envGlobalAccessKey      = "GLOBAL_ACCESS_KEY_ID"
	envGlobalSecretKey      = "GLOBAL_SECRET_ACCESS_KEY"
	envPeerSyncToken        = "PEER_SYNC_TOKEN"
	minCredentialPepperSize = 16
)

// LoadSecrets reads the secrets this proxy holds — the upstream credentials,
// the derivation pepper, and optionally the purge token, the upstream SSE-C
// key and the global access credential — from the environment or from a mounted file. None of them is a command
// line flag (they would show up in `ps`) and none may appear in the policy file
// (it is a ConfigMap, reviewed and version-controlled like any other
// configuration, and hot-reloaded).
func LoadSecrets(opts *Options) error {
	combined, err := readSecretEnv(envUpstreamCredentials)
	if err != nil {
		return err
	}
	if combined != "" {
		parts := strings.SplitN(combined, ",", 2)
		if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
			return fmt.Errorf("%s must be \"AWS_ACCESS_KEY_ID,AWS_SECRET_ACCESS_KEY\"", envUpstreamCredentials)
		}
		opts.UpstreamAccessKeyID, opts.UpstreamSecretAccessKey = parts[0], parts[1]
	} else {
		if opts.UpstreamAccessKeyID, err = readSecretEnv(envUpstreamAccessKey); err != nil {
			return err
		}
		if opts.UpstreamSecretAccessKey, err = readSecretEnv(envUpstreamSecretKey); err != nil {
			return err
		}
	}
	if opts.UpstreamAccessKeyID == "" || opts.UpstreamSecretAccessKey == "" {
		return fmt.Errorf("upstream credentials are required: set %s and %s (or %s), or their _FILE variants",
			envUpstreamAccessKey, envUpstreamSecretKey, envUpstreamCredentials)
	}

	pepper, err := readSecretEnv(envCredentialPepper)
	if err != nil {
		return err
	}
	if pepper == "" {
		return fmt.Errorf("%s (or %s_FILE) is required: it keys the HMAC that derives every client secret", envCredentialPepper, envCredentialPepper)
	}
	if len(pepper) < minCredentialPepperSize {
		return fmt.Errorf("%s must be at least %d bytes", envCredentialPepper, minCredentialPepperSize)
	}
	opts.Pepper = []byte(pepper)

	// A secret like the others: environment or mounted file, never a flag,
	// because a flag shows up in `ps`. Unset is allowed and means the purge
	// endpoint is open to whatever can reach the admin listener.
	if opts.CachePurgeToken, err = readSecretEnv(envCachePurgeToken); err != nil {
		return err
	}

	if err := loadGlobalAccess(opts); err != nil {
		return err
	}

	if opts.PeerSyncToken, err = readSecretEnv(envPeerSyncToken); err != nil {
		return err
	}
	if opts.PeerSync && len(opts.PeerSyncToken) < minCredentialPepperSize {
		return fmt.Errorf("--peer-sync needs %s (or %s_FILE) of at least %d bytes", envPeerSyncToken, envPeerSyncToken, minCredentialPepperSize)
	}

	opts.UpstreamSSECKey, err = loadSSECKey()
	return err
}

// loadGlobalAccess reads the optional general-access credential. Half of one
// is refused rather than ignored: an operator who set only the id would
// otherwise get a proxy that starts cleanly and refuses the job they set it
// for, with nothing in the log to say why.
func loadGlobalAccess(opts *Options) error {
	var err error
	if opts.GlobalAccessKeyID, err = readSecretEnv(envGlobalAccessKey); err != nil {
		return err
	}
	if opts.GlobalSecretAccessKey, err = readSecretEnv(envGlobalSecretKey); err != nil {
		return err
	}
	if (opts.GlobalAccessKeyID == "") != (opts.GlobalSecretAccessKey == "") {
		return fmt.Errorf("global access needs both %s and %s (or their _FILE variants), or neither", envGlobalAccessKey, envGlobalSecretKey)
	}
	return nil
}

// GlobalAccessEnabled reports whether a global credential was configured.
func (o Options) GlobalAccessEnabled() bool { return o.GlobalAccessKeyID != "" }

// loadSSECKey reads the upstream SSE-C key, or returns nil when none is
// configured.
//
// It is stricter than readSecretEnv about one thing: what counts as "not
// configured". For the other secrets an empty value and an absent one mean
// the same, because either way the process refuses to start or the feature
// is plainly off. Here they must not. An operator who meant to turn
// encryption on and ended up with an empty variable — a templating mistake,
// a Secret with the wrong key name — would otherwise get a proxy that starts
// cleanly and writes every object in plaintext. So only *absence* of both
// variables disables SSE-C; anything that is present has to be a valid key.
//
// The key is read once, here. Nothing reloads it: changing the variable or
// the mounted file takes effect at the next start, never halfway through the
// life of a process whose cache and in-flight uploads were made with the old
// one.
func loadSSECKey() (*ssec.Key, error) {
	value, haveValue := os.LookupEnv(envUpstreamSSECKey)
	path, haveFile := os.LookupEnv(envUpstreamSSECKey + "_FILE")
	switch {
	case !haveValue && !haveFile:
		return nil, nil
	case haveValue && haveFile:
		return nil, fmt.Errorf("set either %s or %s_FILE, not both", envUpstreamSSECKey, envUpstreamSSECKey)
	case haveFile:
		if path == "" {
			return nil, fmt.Errorf("%s_FILE is set but empty", envUpstreamSSECKey)
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("cannot read %s_FILE: %v", envUpstreamSSECKey, err)
		}
		value = strings.TrimSpace(string(raw))
	}
	key, err := ssec.Parse(value)
	if err != nil {
		source := envUpstreamSSECKey
		if haveFile {
			source += "_FILE"
		}
		return nil, fmt.Errorf("%s: %v; it must be the Base64 encoding of 32 random bytes", source, err)
	}
	return key, nil
}

// readSecretEnv returns NAME, or the trimmed contents of the file NAME_FILE
// points at. Trailing whitespace is stripped because `echo -n` is easy to
// forget and a stray newline silently changes every derived secret.
func readSecretEnv(name string) (string, error) {
	if v := os.Getenv(name); v != "" {
		return v, nil
	}
	path := os.Getenv(name + "_FILE")
	if path == "" {
		return "", nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("cannot read %s_FILE: %v", name, err)
	}
	return strings.TrimSpace(string(raw)), nil
}

// ParseUpstreamEndpoint derives the upstream scheme from the endpoint, so one
// image serves an in-cluster S3-compatible backend over http and a hosted
// provider over https without a second flag to keep in sync. A bare host
// follows `insecure` instead.
func ParseUpstreamEndpoint(endpoint string, insecure bool) (scheme, host string, err error) {
	scheme = "https"
	if insecure {
		scheme = "http"
	}
	host = strings.TrimSuffix(endpoint, "/")
	for _, candidate := range []string{"http", "https"} {
		if strings.HasPrefix(host, candidate+"://") {
			return candidate, strings.TrimPrefix(host, candidate+"://"), nil
		}
	}
	if strings.Contains(host, "://") {
		return "", "", fmt.Errorf("unsupported scheme in upstream endpoint %q, use http:// or https://", endpoint)
	}
	return scheme, host, nil
}

// ParseSubnets turns the allowed-source-subnet flag values into networks.
func ParseSubnets(values []string) ([]*net.IPNet, error) {
	var out []*net.IPNet
	for _, value := range values {
		_, subnet, err := net.ParseCIDR(value)
		if err != nil {
			return nil, fmt.Errorf("invalid allowed source subnet: %v", value)
		}
		out = append(out, subnet)
	}
	return out, nil
}
