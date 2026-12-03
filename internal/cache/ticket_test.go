package cache

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newTestCache(t *testing.T, maxAge time.Duration, now func() time.Time) *Cache {
	t.Helper()
	c, err := New(Options{Dir: t.TempDir(), MaxBytes: 1 << 20, MaxAge: maxAge, Now: now})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func commitBody(t *testing.T, w *Writer, body string) {
	t.Helper()
	_, _ = w.Write([]byte(body))
	require.NoError(t, w.Commit(http.Header{"Etag": {`"x"`}}))
}

// A writer started from a ticket refuses to commit once the key was
// invalidated after the ticket was taken, even if the writer itself only
// started after the invalidation was over.
func TestATicketOutlivesTheInvalidationItMissed(t *testing.T) {
	for name, invalidate := range map[string]func(c *Cache){
		"invalidate": func(c *Cache) { c.Invalidate("k") },
		"mutation":   func(c *Cache) { c.BeginMutation("k").End() },
		"purge":      func(c *Cache) { _ = c.Purge() },
		"expire all": func(c *Cache) { c.ExpireAll(true) },
	} {
		t.Run(name, func(t *testing.T) {
			c := newTestCache(t, 0, nil)
			ticket := c.Watch("k")
			defer ticket.Release()
			invalidate(c)
			assert.True(t, ticket.Superseded())

			w, err := c.PutWatched("k", 3, ticket)
			require.NoError(t, err)
			commitBody(t, w, "old")
			assert.False(t, c.Has("k"), "the response left before the invalidation and must not be cached")
		})
	}
}

func TestATicketWithoutAnInvalidationCommits(t *testing.T) {
	c := newTestCache(t, 0, nil)
	ticket := c.Watch("k")
	other := c.Watch("other")
	c.Invalidate("other")
	w, err := c.PutWatched("k", 3, ticket)
	require.NoError(t, err)
	commitBody(t, w, "new")
	ticket.Release()
	other.Release()
	assert.True(t, c.Has("k"))
	c.mu.Lock()
	assert.Empty(t, c.pending, "released tickets leave nothing behind")
	c.mu.Unlock()
}

// An import keeps the age the entry had on the peer, and is not announced.
func TestAnImportKeepsItsAgeAndIsNotAnnounced(t *testing.T) {
	clock := time.Unix(1_000_000, 0)
	c := newTestCache(t, time.Minute, func() time.Time { return clock })
	var announced []string
	c.SetStoreHook(func(key string) { announced = append(announced, key) })

	ticket := c.Watch("imported")
	w, err := c.Import(ticket, 4, 50*time.Second)
	require.NoError(t, err)
	commitBody(t, w, "copy")
	ticket.Release()

	entry, result := c.Get("imported")
	require.NotNil(t, entry)
	assert.Equal(t, Hit, result)
	assert.Equal(t, 50*time.Second, entry.Age)
	_ = entry.Close()
	clock = clock.Add(11 * time.Second)
	entry, result = c.Get("imported")
	require.NotNil(t, entry)
	assert.Equal(t, Stale, result, "it expires when it would have expired on the peer")
	_ = entry.Close()

	w, err = c.Put("local", 1)
	require.NoError(t, err)
	commitBody(t, w, "l")
	assert.Equal(t, []string{"local"}, announced)
}

// ExpireAll keeps the bytes and makes every entry stale; whether such an entry
// may be served unconfirmed depends on the form it was called in, and a
// revalidation makes it fresh again.
func TestExpireAllMakesEverythingStale(t *testing.T) {
	clock := time.Unix(1_000_000, 0)
	c := newTestCache(t, 0, func() time.Time { return clock })
	w, err := c.Put("k", 3)
	require.NoError(t, err)
	commitBody(t, w, "abc")

	clock = clock.Add(time.Second)
	c.ExpireAll(true)
	entry, result := c.Get("k")
	require.NotNil(t, entry)
	assert.Equal(t, Stale, result)
	assert.True(t, entry.Unverifiable())
	c.Refresh(entry)
	_ = entry.Close()

	clock = clock.Add(time.Second)
	entry, result = c.Get("k")
	require.NotNil(t, entry)
	assert.Equal(t, Hit, result, "confirmed since")
	_ = entry.Close()

	clock = clock.Add(time.Second)
	c.ExpireAll(false)
	entry, result = c.Get("k")
	require.NotNil(t, entry)
	assert.Equal(t, Stale, result)
	assert.False(t, entry.Unverifiable())
	body := make([]byte, 3)
	_, _ = entry.Body().Read(body)
	assert.Equal(t, "abc", strings.TrimSpace(string(body)))
	_ = entry.Close()
}

func TestARevalidationStartedBeforeASyncGapCannotRefreshAnEntry(t *testing.T) {
	clock := time.Unix(1_000_000, 0)
	c := newTestCache(t, time.Second, func() time.Time { return clock })
	w, err := c.Put("k", 3)
	require.NoError(t, err)
	commitBody(t, w, "abc")

	clock = clock.Add(2 * time.Second)
	old, result := c.Get("k")
	require.NotNil(t, old)
	defer old.Close()
	require.Equal(t, Stale, result)

	c.ExpireAll(false)
	clock = clock.Add(time.Second)
	assert.False(t, c.Refresh(old), "the HEAD was sent before the gap")

	current, result := c.Get("k")
	require.NotNil(t, current)
	defer current.Close()
	assert.Equal(t, Stale, result)
	assert.False(t, current.Unverifiable())
	assert.True(t, c.Refresh(current), "a HEAD sent after the gap can confirm the entry")

	fresh, result := c.Get("k")
	require.NotNil(t, fresh)
	defer fresh.Close()
	assert.Equal(t, Hit, result)
}
