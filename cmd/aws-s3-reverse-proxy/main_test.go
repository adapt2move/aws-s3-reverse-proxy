package main

import (
	"bytes"
	"encoding/base64"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Kriechi/aws-s3-reverse-proxy/internal/cache"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/config"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/policytest"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/ssec"
)

// Startup is the last place a misconfiguration can be caught before requests
// start arriving, so every way of getting it wrong has to end here rather
// than in a process that is listening and refusing everything.

func writePolicyFile(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "policy.yaml")
	require.NoError(t, os.WriteFile(path, []byte(body), 0o600))
	return path
}

func baseOptions(t *testing.T) config.Options {
	return config.Options{
		AllowedSourceEndpoint:   "foobar.endpoint.example.com",
		AllowedSourceSubnet:     []string{"127.0.0.1/32", "192.168.1.0/24"},
		UpstreamRegion:          "eu-test-1",
		PolicyFile:              writePolicyFile(t, policytest.YAML),
		Pepper:                  policytest.Pepper,
		UpstreamAccessKeyID:     "UPSTREAMKEYID",
		UpstreamSecretAccessKey: "upstream-secret",
	}
}

func TestBuildProxy(t *testing.T) {
	handler, store, objectCache, err := buildProxy(baseOptions(t))
	require.NoError(t, err)

	scheme, endpoint := handler.UpstreamAddr()
	assert.Equal(t, "https", scheme)
	assert.Equal(t, "", endpoint, "no configured endpoint means auto-detect from the region")
	assert.Equal(t, []string{"ro", "rw", "rws"}, store.Current().Levels())
	assert.Nil(t, objectCache, "caching is off unless a directory is configured for it")
}

func TestBuildProxyOpensTheCacheWhenOneIsConfigured(t *testing.T) {
	opts := baseOptions(t)
	opts.CacheDir = filepath.Join(t.TempDir(), "objects")
	opts.CacheMaxBytes = 8 << 20
	opts.CacheMaxObjectSize = 1 << 20

	_, _, objectCache, err := buildProxy(opts)
	require.NoError(t, err)
	require.NotNil(t, objectCache)
	defer objectCache.Close()

	assert.Equal(t, int64(8<<20), objectCache.Stats().Capacity)
	assert.DirExists(t, opts.CacheDir, "the cache directory is created rather than required to exist")
}

// A cache an operator asked for and did not get is worse than no cache: the
// deployment quietly performs like one without it and nothing says so.
//
// The message has to name the directory, because the most common way to get
// here is a volume mounted into a container that runs as somebody other than
// root — the directory exists and simply belongs to the wrong user, and the
// syscall's own "permission denied" on a path nobody typed does not say that.
func TestStartupFailsOnAnUnusableCacheDirectory(t *testing.T) {
	blocked := filepath.Join(t.TempDir(), "not-a-directory")
	require.NoError(t, os.WriteFile(blocked, []byte("in the way"), 0o600))

	opts := baseOptions(t)
	opts.CacheDir = filepath.Join(blocked, "objects")
	_, _, _, err := buildProxy(opts)
	require.Error(t, err)
	assert.Contains(t, err.Error(), opts.CacheDir)
	assert.Contains(t, err.Error(), "writable by the user this process runs as")
}

func TestBuildProxyRejectsBrokenSubnets(t *testing.T) {
	for _, subnet := range []string{"foobar", "", "127.0.0.1/XXX", "127.0.0.1", "256.0.0.1"} {
		opts := baseOptions(t)
		opts.AllowedSourceSubnet = []string{subnet}
		_, _, _, err := buildProxy(opts)
		require.Error(t, err, subnet)
		assert.Contains(t, err.Error(), "invalid allowed source subnet")
	}
}

// An unparseable or contradictory policy must never start serving.
func TestStartupFailsOnInvalidPolicy(t *testing.T) {
	opts := baseOptions(t)
	opts.PolicyFile = writePolicyFile(t, `
identity:
  accessKeyIdPattern: '^(?P<tenant>[a-z]+)(?P<level>ro|rw)$'
  secretTemplate: '{tenant}:{level}'
  keyPrefixTemplate: '{tenant}/'
levels: [ro, rw]
rules:
  - pathPattern: 'datasets/**'
    grant: { ro: read }
`)
	_, _, _, err := buildProxy(opts)
	require.Error(t, err)
	assert.Contains(t, err.Error(), `grant is missing level "rw"`)

	opts = baseOptions(t)
	opts.PolicyFile = filepath.Join(t.TempDir(), "does-not-exist.yaml")
	_, _, _, err = buildProxy(opts)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cannot read policy file")
}

func TestStartupRequiresSecrets(t *testing.T) {
	opts := baseOptions(t)
	opts.Pepper = nil
	_, _, _, err := buildProxy(opts)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no credential pepper configured")

	opts = baseOptions(t)
	opts.UpstreamSecretAccessKey = ""
	_, _, _, err = buildProxy(opts)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no upstream credentials configured")
}

func TestIsListenAddr(t *testing.T) {
	for _, addr := range []string{":8099", "127.0.0.1:8100", "0.0.0.0:0"} {
		assert.True(t, isListenAddr(addr), addr)
	}
	for _, addr := range []string{"", "8099", "no-port-here"} {
		assert.False(t, isListenAddr(addr), addr)
	}
}

func sseKey(t *testing.T, b byte) *ssec.Key {
	t.Helper()
	key, err := ssec.Parse(base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{b}, ssec.KeySize)))
	require.NoError(t, err)
	return key
}

// A customer key over plain http would cross the network in the clear on
// every request. It fails at startup, before anything is opened.
func TestStartupRefusesAKeyOverHTTP(t *testing.T) {
	opts := baseOptions(t)
	opts.UpstreamEndpoint = "http://minio:9000"
	opts.UpstreamSSECKey = sseKey(t, 1)
	opts.CacheDir = filepath.Join(t.TempDir(), "objects")

	_, _, _, err := buildProxy(opts)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "https")
	assert.NoDirExists(t, opts.CacheDir, "the cache was never opened")

	opts.UpstreamEndpoint = "https://minio:9000"
	opts.CacheDir = ""
	handler, _, _, err := buildProxy(opts)
	require.NoError(t, err)
	handler.Close()
}

// What the cache holds was read with one key. A restart with another one — or
// with none — must not look healthy only because the cache still answers for
// objects the store would now refuse to decrypt. Every start begins empty, so
// it cannot, whatever the key did in between.
func TestARestartNeverServesWhatAnEarlierProcessCached(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "objects")
	// The cache is opened the way buildCache opens it; going through
	// buildCache itself would register its metrics a second time.
	start := func() (*cache.Cache, func()) {
		objectCache, err := cache.New(cache.Options{Dir: dir})
		require.NoError(t, err)
		return objectCache, func() { require.NoError(t, objectCache.Close()) }
	}
	store := func(c *cache.Cache) {
		w, err := c.Put("bucket/tenant/object", 5)
		require.NoError(t, err)
		_, _ = w.Write([]byte("bytes"))
		require.NoError(t, w.Commit(http.Header{}))
	}

	c, stop := start()
	store(c)
	assert.True(t, c.Has("bucket/tenant/object"))
	stop()

	c, stop = start()
	assert.False(t, c.Has("bucket/tenant/object"), "a restart starts empty, with the same key or another one")
	stop()
}

func TestBuildProxyWiresTheListingFallbackWhenAskedTo(t *testing.T) {
	handler, _, _, err := buildProxy(baseOptions(t))
	require.NoError(t, err)
	assert.Nil(t, handler.ListFallback(), "off unless somebody asked for it")

	opts := baseOptions(t)
	opts.ListFallback = true
	opts.ListFallbackTimeout = time.Second
	opts.ListFallbackMaxAge = time.Hour
	opts.ListFallbackMaxBytes = 1 << 20
	handler, _, objectCache, err := buildProxy(opts)
	require.NoError(t, err)
	require.NotNil(t, handler.ListFallback())
	assert.Nil(t, objectCache, "and it does not need the object cache")
	assert.Equal(t, int64(1<<20), handler.ListFallback().Stats().Capacity)
}

// Zero enables index-first mode. Negative timeouts and unbounded cache
// settings are still invalid.
func TestStartupRejectsAListingFallbackWithoutBounds(t *testing.T) {
	for name, unset := range map[string]func(*config.Options){
		"timeout":   func(o *config.Options) { o.ListFallbackTimeout = -time.Second },
		"max age":   func(o *config.Options) { o.ListFallbackMaxAge = 0 },
		"max bytes": func(o *config.Options) { o.ListFallbackMaxBytes = 0 },
		"refresh":   func(o *config.Options) { o.ListFallbackRefreshDelay = -time.Second },
	} {
		t.Run(name, func(t *testing.T) {
			opts := baseOptions(t)
			opts.ListFallback = true
			opts.ListFallbackTimeout = time.Second
			opts.ListFallbackMaxAge = time.Hour
			opts.ListFallbackMaxBytes = 1 << 20
			unset(&opts)
			_, _, _, err := buildProxy(opts)
			assert.ErrorContains(t, err, "--list-fallback-")
		})
	}
}

func TestImmutablePatternsMatchTheUpstreamKey(t *testing.T) {
	immutable, err := immutableKeys([]string{"bucket/tenants/*/data/**/ducklake-*.parquet"})
	require.NoError(t, err)
	assert.True(t, immutable("bucket/tenants/a/data/main/t/ducklake-1-delete.parquet"))
	assert.True(t, immutable("bucket/tenants/a/data/main/t/year=2026/ducklake-1.parquet"))
	for _, key := range []string{
		"other/tenants/a/data/main/t/ducklake-1.parquet",
		"bucket/tenants/a/sessions/data/x/ducklake-1.parquet",
		"bucket/tenants/a/data/main/t/upload.parquet",
		"bucket/tmp/mails/attachments/data/x/ducklake-1.parquet",
	} {
		assert.False(t, immutable(key), key)
	}

	none, err := immutableKeys(nil)
	require.NoError(t, err)
	assert.False(t, none("bucket/anything"))

	opts := baseOptions(t)
	opts.CacheDir, opts.CacheImmutable = t.TempDir(), []string{"/bucket/data/**"}
	_, _, _, err = buildProxy(opts)
	assert.ErrorContains(t, err, "--cache-immutable")
}

// The list index crawls the object store on its own, so a configuration that
// would make it crawl in a tight loop, or never have a usable inventory, is
// refused rather than started.
func TestStartupRejectsAListIndexWithoutBounds(t *testing.T) {
	for name, c := range map[string]struct {
		change func(*config.Options)
		want   string
	}{
		"no fallback": {func(o *config.Options) { o.ListFallback = false }, "requires --list-fallback"},
		"max bytes":   {func(o *config.Options) { o.ListIndexMaxBytes = 0 }, "--list-index-max-bytes"},
		"max age":     {func(o *config.Options) { o.ListIndexMaxAge = 0 }, "--list-index-max-age"},
		"scope":       {func(o *config.Options) { o.ListIndexScopes = []string{"/tenant/"} }, "scope"},
		"twice":       {func(o *config.Options) { o.ListIndexScopes = []string{"bucket/a/,bucket/a/"} }, "twice"},
	} {
		t.Run(name, func(t *testing.T) {
			opts := baseOptions(t)
			opts.ListFallback = true
			opts.ListFallbackTimeout = time.Second
			opts.ListFallbackMaxAge = time.Hour
			opts.ListFallbackMaxBytes = 1 << 20
			opts.ListIndexScopes = []string{"bucket/tenant/"}
			opts.ListIndexMaxBytes = 1 << 20
			opts.ListIndexMaxAge = time.Hour
			c.change(&opts)
			_, _, _, err := buildProxy(opts)
			assert.ErrorContains(t, err, c.want)
		})
	}
}
