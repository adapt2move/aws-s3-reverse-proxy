package listcache

import (
	"net/http"
	"time"
)

// SetStoreHook installs fn to be told the key and scope of every answer
// remembered on this process's own account — a client's listing, a refresh —
// and never of one imported from a peer, so an imported answer is not offered
// back. fn is called with no lock held and must not block.
func (c *Cache) SetStoreHook(fn func(key, scope string)) {
	if fn == nil {
		c.onStore.Store(nil)
		return
	}
	c.onStore.Store(&fn)
}

// Remembered is a remembered answer together with what it takes to remember
// it elsewhere.
type Remembered struct {
	Scope  string
	Origin string
	Header http.Header
	Body   []byte
	Age    time.Duration
}

// Peek returns a remembered answer young enough to serve, without counting as
// a use of it: a copy taken for somebody else is not a client asking.
func (c *Cache) Peek(key string) (Remembered, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e := c.entries[key]
	if e == nil {
		return Remembered{}, false
	}
	age := c.now().Sub(e.storedAt)
	if age > c.maxAge {
		return Remembered{}, false
	}
	return Remembered{Scope: e.scope, Origin: e.origin, Header: e.header.Clone(), Body: e.body, Age: age}, true
}

// KeyScope names one remembered listing.
type KeyScope struct {
	Key   string
	Scope string
}

// Keys lists up to limit remembered listings, most recently used first.
func (c *Cache) Keys(limit int) []KeyScope {
	c.mu.Lock()
	defer c.mu.Unlock()
	if limit <= 0 || limit > len(c.entries) {
		limit = len(c.entries)
	}
	out := make([]KeyScope, 0, limit)
	for el := c.order.Front(); el != nil && len(out) < limit; el = el.Next() {
		e := el.Value.(*entry)
		out = append(out, KeyScope{Key: e.key, Scope: e.scope})
	}
	return out
}

// BeginImport registers a listing about to be copied from a peer. It is a
// capture like any other — a write under its scope, here or announced by a
// peer, keeps it from being remembered — and has to be begun before the peer
// is asked, for the same reason Begin does. It reports false while a write
// under the scope is in flight here.
func (c *Cache) BeginImport(key, scope string) (*Capture, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.writingUnderLocked(scope) {
		return nil, false
	}
	cp := &Capture{c: c, key: key, scope: scope, lastUsed: c.now(), imported: true}
	c.captures[cp] = struct{}{}
	return cp, true
}

// CommitImported remembers an answer copied from a peer, as old as it was
// there, and where it came from so that it can be refreshed here. The scope
// must be the one the capture was begun with.
func (cp *Capture) CommitImported(r Remembered) bool {
	if r.Scope != cp.scope {
		cp.Abort()
		return false
	}
	if r.Age < 0 {
		r.Age = 0
	}
	cp.origin = r.Origin
	// The peer measured Age before the transfer finished. Use the start
	// of the import as the reference so time in flight cannot make this
	// answer look newer than a live answer stored meanwhile.
	storedAt := cp.lastUsed.Add(-r.Age)
	cp.lastUsed = storedAt
	return cp.commit(r.Header, r.Body, storedAt)
}
