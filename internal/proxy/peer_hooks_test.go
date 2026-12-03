package proxy

import (
	"net/http"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// announcements records what a handler tells its peers.
type announcements struct {
	mu     sync.Mutex
	events []string
}

func (a *announcements) add(kind string, keys ...string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, key := range keys {
		a.events = append(a.events, kind+" "+key)
	}
}

func (a *announcements) Invalidate(keys ...string) { a.add("invalidate", keys...) }
func (a *announcements) Unresolved(keys ...string) { a.add("unresolved", keys...) }
func (a *announcements) Stored(key string)         { a.add("stored", key) }

func (a *announcements) take() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := a.events
	a.events = nil
	return out
}

func TestWritesAreAnnouncedBeforeAndAfter(t *testing.T) {
	peers := &announcements{}
	h, upstream, _ := newCachingProxy(t, func(cfg *Config) { cfg.Peers = peers })
	servesObject(upstream, "x", nil)
	key := "bucket/" + tenantA + "/datasets/a.csv"

	resp := do(t, h, clientRequest{method: http.MethodPut, target: "/bucket/datasets/a.csv", body: []byte("x"), tenant: tenantA, level: "rw"}).Result()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, []string{"invalidate " + key, "invalidate " + key, "stored " + key}, peers.take(),
		"before the write, after it, and the captured body last")

	resp = do(t, h, clientRequest{method: http.MethodDelete, target: "/bucket/datasets/a.csv", tenant: tenantA, level: "rw"}).Result()
	require.Less(t, resp.StatusCode, 300)
	assert.Equal(t, []string{"invalidate " + key, "invalidate " + key}, peers.take())

	// A read announces nothing itself; what it caches is announced by the
	// cache's own hook, which the sync installs.
	require.Equal(t, http.StatusOK, getObject(t, h, tenantA, "rw", "/bucket/datasets/a.csv", nil).StatusCode)
	assert.Empty(t, peers.take())
}

func TestARefusedWriteIsNotAnnouncedAgain(t *testing.T) {
	peers := &announcements{}
	h, upstream, _ := newCachingProxy(t, func(cfg *Config) { cfg.Peers = peers })
	upstream.mu.Lock()
	upstream.respond = func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusPreconditionFailed) }
	upstream.mu.Unlock()
	key := "bucket/" + tenantA + "/datasets/a.csv"

	resp := do(t, h, clientRequest{method: http.MethodPut, target: "/bucket/datasets/a.csv", body: []byte("x"), tenant: tenantA, level: "rw"}).Result()
	require.Equal(t, http.StatusPreconditionFailed, resp.StatusCode)
	assert.Equal(t, []string{"invalidate " + key}, peers.take())
}

func TestAnUnansweredWriteIsAnnouncedAsUnresolved(t *testing.T) {
	peers := &announcements{}
	h, upstream, _ := newCachingProxy(t, func(cfg *Config) { cfg.Peers = peers })
	upstream.mu.Lock()
	upstream.respond = func(w http.ResponseWriter, r *http.Request) {
		if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
			_ = conn.Close()
		}
	}
	upstream.mu.Unlock()
	key := "bucket/" + tenantA + "/datasets/a.csv"

	resp := do(t, h, clientRequest{method: http.MethodPut, target: "/bucket/datasets/a.csv", body: []byte("x"), tenant: tenantA, level: "rw"}).Result()
	require.Equal(t, http.StatusBadGateway, resp.StatusCode)
	assert.Equal(t, []string{"invalidate " + key, "invalidate " + key, "unresolved " + key}, peers.take())
}

func TestAMultipartCompletionIsAnnounced(t *testing.T) {
	peers := &announcements{}
	h, upstream, _ := newCachingProxy(t, func(cfg *Config) { cfg.Peers = peers })
	upstream.mu.Lock()
	upstream.respond = func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(`<CompleteMultipartUploadResult><Key>x</Key><ETag>"e"</ETag></CompleteMultipartUploadResult>`))
	}
	upstream.mu.Unlock()
	key := "bucket/" + tenantA + "/datasets/big.parquet"

	resp := do(t, h, clientRequest{
		method: http.MethodPost, target: "/bucket/datasets/big.parquet?uploadId=abc",
		body:   []byte(`<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>"e"</ETag></Part></CompleteMultipartUpload>`),
		tenant: tenantA, level: "rw",
	}).Result()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, []string{"invalidate " + key, "invalidate " + key}, peers.take())
}
