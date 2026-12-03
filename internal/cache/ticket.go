package cache

import (
	"errors"
	"time"

	"github.com/Kriechi/aws-s3-reverse-proxy/internal/filestore"
)

// Unverified is the result of an entry served although it is stale and the
// object store could not be asked about it. Only an entry ExpireAll made stale
// in its lenient form, and that is young enough otherwise, is ever served this
// way. See Entry.Unverifiable.
const Unverified Result = "unverified"

// Ticket remembers the state of one key at the moment a request about it is
// about to be sent, so that the response can be told apart from one that has
// been overtaken in the meantime.
//
// The capture of a response is only claimed once its headers arrive, and that
// is too late to catch everything: a read sent before an upload, whose answer
// arrives after the upload ended, carries the version the upload replaced, and
// nothing that happened while the upload was in flight is still around to say
// so. A ticket taken before the read was sent is. Any invalidation of the key
// since — a write through this process, a peer's, a purge — moves the key on,
// and a writer started from the ticket refuses to commit.
//
// Release must always be called.
type Ticket struct {
	c        *Cache
	key      string
	gen      uint64
	released bool
}

// Watch takes a ticket for key. It costs a map operation under the lock that
// already guards captures, and holds nothing on disk.
func (c *Cache) Watch(key string) *Ticket {
	if c == nil || key == "" {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	p, ok := c.pending[key]
	if !ok {
		p = &pending{}
		c.pending[key] = p
	}
	p.tickets++
	return &Ticket{c: c, key: key, gen: p.gen}
}

// Key is the key the ticket was taken for.
func (t *Ticket) Key() string { return t.key }

// Superseded reports whether the key has been invalidated since the ticket
// was taken.
func (t *Ticket) Superseded() bool {
	if t == nil {
		return false
	}
	t.c.mu.Lock()
	defer t.c.mu.Unlock()
	p := t.c.pending[t.key]
	return p == nil || p.gen != t.gen
}

// Release gives the ticket back. Nil-safe, and safe to call twice.
func (t *Ticket) Release() {
	if t == nil || t.released {
		return
	}
	t.released = true
	t.c.mu.Lock()
	defer t.c.mu.Unlock()
	if p := t.c.pending[t.key]; p != nil {
		p.tickets--
		t.c.forgetLocked(t.key, p)
	}
}

// PutWatched is Put for a response to a request sent while t was held: the
// writer refuses to commit if the key was invalidated at any point since. A
// nil ticket makes it an ordinary Put.
func (c *Cache) PutWatched(key string, size int64, t *Ticket) (*Writer, error) {
	if t != nil && t.key != key {
		return nil, errors.New("cache: the ticket was taken for another key")
	}
	w, err := c.Put(key, size)
	if err != nil {
		return nil, err
	}
	w.ticket = t
	return w, nil
}

// Import starts storing a response that a peer cached, under the ticket taken
// before it was asked for.
//
// age is how long the entry had been current on the peer, and it is kept: the
// entry expires here when it would have expired there, so copying an entry
// never makes it look fresher than it is. Nobody is told about an import, so
// an entry copied from a peer is never offered back to it.
func (c *Cache) Import(t *Ticket, size int64, age time.Duration) (*Writer, error) {
	if t == nil {
		return nil, errors.New("cache: an import needs a ticket")
	}
	if size < 0 {
		return nil, errors.New("cache: an import needs its length")
	}
	if age < 0 {
		age = 0
	}
	w, err := c.PutWatched(t.key, size, t)
	if err != nil {
		return nil, err
	}
	w.imported = true
	w.storedAt = c.now().Add(-age).UnixNano()
	return w, nil
}

// SetStoreHook installs fn to be told the key of every response this process
// commits on its own account: a read, a background fill. An upload's own body
// is not reported here, because whoever ends its mutation knows better when
// it is safe to announce (see Mutation.Stored), and neither is an import.
//
// fn is called after the entry is published, with no lock held, on the
// goroutine that committed it. It must not block.
func (c *Cache) SetStoreHook(fn func(key string)) {
	if fn == nil {
		c.onStore.Store(nil)
		return
	}
	c.onStore.Store(&fn)
}

func (c *Cache) announce(key string) {
	if fn := c.onStore.Load(); fn != nil {
		(*fn)(key)
	}
}

// ExpireAll makes every entry the cache holds stale, as of now, without
// removing any of them. It is for a process that learns it may have missed
// invalidations — that something may have changed and it was not told what —
// and keeps the bytes, so that what is unchanged costs a revalidation rather
// than a transfer.
//
// lenient decides what happens to such an entry when the object store cannot
// be asked: with it, an entry that would otherwise still be fresh is served
// anyway (see Entry.Unverifiable); without it, it is not served at all until
// the object store confirms it.
//
// Responses still being written are thrown away, as on a purge: they may be
// from either side of whatever was missed.
func (c *Cache) ExpireAll(lenient bool) {
	c.revalMu.Lock()
	c.lenient.Store(lenient)
	c.unverifiedBefore.Store(c.now().UnixNano())
	c.gapEpoch.Add(1)
	c.revalMu.Unlock()
	c.mu.Lock()
	for _, p := range c.pending {
		p.poisoned = true
		p.gen++
		if p.mutating > 0 {
			p.contested = true
		}
	}
	c.mu.Unlock()
}

// tracksRevalidations reports whether revalidations are worth recording: when
// entries expire by age, or since ExpireAll made them stale.
func (c *Cache) tracksRevalidations() bool {
	return c.maxAge > 0 || c.unverifiedBefore.Load() > 0
}

// Unverifiable reports whether a Stale entry may be served when the object
// store cannot be asked about it: it is stale only because of a lenient
// ExpireAll, and would otherwise still be fresh.
func (e *Entry) Unverifiable() bool { return e != nil && e.unverifiable }

// Keys lists up to limit cached objects, most recently used first.
func (c *Cache) Keys(limit int) []filestore.KeyInfo { return c.store.Keys(limit) }
