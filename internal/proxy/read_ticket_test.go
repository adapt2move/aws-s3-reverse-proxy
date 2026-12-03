package proxy

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// overtakenUpstream answers whole-object reads only once released, and
// everything else at once: ranged reads with the object, writes with success.
// It is a read that left the object store before a write and arrives after it.
func overtakenUpstream(u *fakeUpstream) (arrived chan struct{}, release chan struct{}) {
	arrived = make(chan struct{}, 4)
	release = make(chan struct{})
	u.mu.Lock()
	defer u.mu.Unlock()
	u.respond = func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.Header.Get("Range") == "":
			arrived <- struct{}{}
			<-release
		case r.Method == http.MethodGet:
		default:
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.Header().Set("Etag", `"old"`)
		http.ServeContent(w, r, "", time.Time{}, strings.NewReader("the version the delete removed"))
	}
	return arrived, release
}

func deleteObject(t *testing.T, h *Handler, target string) {
	t.Helper()
	resp := do(t, h, clientRequest{method: http.MethodDelete, target: target, tenant: tenantA, level: "rw"}).Result()
	require.Equal(t, http.StatusNoContent, resp.StatusCode)
}

// A read sent before a delete whose answer arrives after the delete ended
// carries the deleted version. Its capture only starts once the answer's
// headers arrive, after the delete released the key, so nothing in flight at
// that moment can say the answer is out of date — except a ticket taken
// before the read was sent.
func TestAReadOvertakenByADeleteIsNotCached(t *testing.T) {
	h, upstream, objectCache := newCachingProxy(t)
	arrived, release := overtakenUpstream(upstream)
	const target = "/bucket/datasets/2026/overtaken.csv"

	done := make(chan *http.Response, 1)
	go func() { done <- getObject(t, h, tenantA, "rw", target, nil) }()
	<-arrived
	deleteObject(t, h, target)
	close(release)

	read := <-done
	require.Equal(t, http.StatusOK, read.StatusCode)
	assert.Equal(t, "the version the delete removed", readBody(t, read), "the client still gets what it asked for")
	assert.Zero(t, objectCache.Stats().Entries, "but the cache must not keep a version a write already replaced")

	again := getObject(t, h, tenantA, "rw", target, nil)
	assert.Equal(t, "MISS", again.Header.Get("X-Cache"))
}

// The same for the background fetch after a ranged miss: it is sent later
// than the ranged read and can be overtaken just the same.
func TestARangeFillOvertakenByADeleteIsNotCached(t *testing.T) {
	h, upstream, objectCache := newCachingProxy(t)
	arrived, release := overtakenUpstream(upstream)
	const target = "/bucket/datasets/2026/overtaken.parquet"

	ranged := getObject(t, h, tenantA, "rw", target, http.Header{"Range": {"bytes=0-3"}})
	require.Equal(t, http.StatusPartialContent, ranged.StatusCode)
	<-arrived // the background fetch of the whole object is at the object store
	deleteObject(t, h, target)
	close(release)

	key := "bucket/" + tenantA + "/datasets/2026/overtaken.parquet"
	waitFor(t, "the background fill to finish", func() bool {
		if objectCache.ClaimFill(key) {
			objectCache.ReleaseFill(key)
			return true
		}
		return false
	})
	assert.Zero(t, objectCache.Stats().Entries, "a fill sent before the delete must not land after it")
}

// Without a write in between, the same reads do fill the cache: the ticket
// costs nothing when nothing happened.
func TestAReadThatWasNotOvertakenIsCached(t *testing.T) {
	h, upstream, objectCache := newCachingProxy(t)
	arrived, release := overtakenUpstream(upstream)
	close(release)

	read := getObject(t, h, tenantA, "rw", "/bucket/datasets/2026/quiet.csv", nil)
	require.Equal(t, http.StatusOK, read.StatusCode)
	<-arrived
	assert.Equal(t, 1, objectCache.Stats().Entries)
}
