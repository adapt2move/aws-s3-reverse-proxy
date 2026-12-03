// Package listindex builds LIST pages from complete live upstream inventories.
// Coverage expires after a fixed TTL. It does not initiate upstream requests.
package listindex

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Scope is one upstream prefix the index keeps an inventory of. Prefix is the
// upstream key prefix, tenant prefix included; empty means the whole bucket.
type Scope struct {
	Bucket string
	Prefix string
}

func (s Scope) String() string { return s.Bucket + "/" + s.Prefix }

// full is the scope spelled like a write key: bucket, slash, upstream key.
func (s Scope) full() string { return s.Bucket + "/" + s.Prefix }

// ParseScope reads a scope written as `bucket/prefix`. The prefix may be
// empty, which indexes the whole bucket.
func ParseScope(raw string) (Scope, error) {
	raw = strings.TrimSpace(raw)
	bucket, prefix, _ := strings.Cut(raw, "/")
	if bucket == "" || strings.Contains(bucket, "..") {
		return Scope{}, fmt.Errorf("list index scope %q: want bucket/prefix", raw)
	}
	if strings.ContainsAny(prefix, "\x00\r\n") {
		return Scope{}, fmt.Errorf("list index scope %q: prefix contains a control character", raw)
	}
	return Scope{Bucket: bucket, Prefix: prefix}, nil
}

// Options configures an Index.
type Options struct {
	Scopes []Scope

	// MaxBytes bounds the memory every published generation occupies
	// together. A listing that would exceed it is abandoned, and publishes
	// nothing.
	MaxBytes int64

	// MaxAge is how old a generation may be, counted from the moment its
	// listing began, and still be used.
	MaxAge time.Duration

	// MaxDirtyKeys bounds how many written keys are tracked one by one.
	// Beyond it, writes that have ended are folded into one mark per scope,
	// which refuses every answer from that scope until the next complete listing.
	MaxDirtyKeys int

	// CursorSecret keys the continuation tokens the index hands out. Every
	// replica that shares it accepts the others' tokens.
	CursorSecret []byte

	// Now is the clock, for tests.
	Now func() time.Time
}

// Index is the inventory of every configured scope. It is safe for concurrent
// use.
type Index struct {
	scopes   []Scope
	maxBytes int64
	maxAge   time.Duration
	maxDirty int
	now      func() time.Time
	cursors  *cursorCodec

	mu sync.Mutex
	// seq orders write ends against listing starts. It only grows.
	seq   uint64
	epoch uint64
	gens  map[Scope]*generation
	// A refused prefix cannot be answered through a covering inventory
	// until the refusal expires or a complete live listing confirms it.
	refused      map[Scope]time.Time
	blockedUntil time.Time
	// dirty are the written keys, spelled bucket/key, under some scope.
	dirty map[string]*mark
	// horizon is, per scope, the latest end of the writes folded away when
	// there were too many to track one by one.
	horizon map[Scope]uint64
	// observing is, per scope, the start of the observation in progress.
	observing map[Scope]uint64
	learned   atomic.Uint64
	answers   atomic.Uint64
	refusals  atomic.Uint64
}

// mark is one written key. inflight counts the writes to it that have not
// ended; ended is the sequence number at which the last one did.
type mark struct {
	inflight  int
	ended     uint64
	contested bool
	change    *confirmedChange
}

// dirtyFor reports whether the key may have changed since a listing with this
// start began.
func (m *mark) dirtyFor(startSeq uint64) bool {
	return m.inflight > 0 || (m.change == nil && m.ended >= startSeq)
}

// generation is one published inventory of one scope.
type generation struct {
	scope    Scope
	started  time.Time
	startSeq uint64
	entries  []Entry
	bytes    int64
}

// Entry is what the index keeps of one object: what a ListObjectsV2 answer
// says about it. Key is the full upstream key.
type Entry struct {
	Key          string
	Size         int64
	LastModified string
	ETag         string
	StorageClass string
	Owner        *Owner

	// optimistic entries have no owner in the PUT response.
	optimistic bool
}

// Owner is an object's owner, as fetch-owner reports it.
type Owner struct {
	ID          string
	DisplayName string
}

// New creates an index with no generations.
func New(opts Options) (*Index, error) {
	if len(opts.Scopes) == 0 {
		return nil, errors.New("list index: no scope configured")
	}
	if opts.MaxBytes <= 0 || opts.MaxAge <= 0 {
		return nil, errors.New("list index: max bytes and max age must be positive")
	}
	if len(opts.CursorSecret) == 0 {
		return nil, errors.New("list index: no cursor secret")
	}
	seen := map[Scope]bool{}
	for _, s := range opts.Scopes {
		if seen[s] {
			return nil, fmt.Errorf("list index: scope %s configured twice", s)
		}
		seen[s] = true
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.MaxDirtyKeys <= 0 {
		opts.MaxDirtyKeys = 10000
	}

	return &Index{
		scopes:    append([]Scope(nil), opts.Scopes...),
		maxBytes:  opts.MaxBytes,
		maxAge:    opts.MaxAge,
		maxDirty:  opts.MaxDirtyKeys,
		now:       opts.Now,
		cursors:   newCursorCodec(opts.CursorSecret),
		gens:      make(map[Scope]*generation),
		refused:   make(map[Scope]time.Time),
		dirty:     make(map[string]*mark),
		horizon:   make(map[Scope]uint64),
		observing: make(map[Scope]uint64),
	}, nil
}

// Covers reports whether a listing of this upstream prefix could be answered
// from a generation young enough to use. It says nothing about dirty keys:
// that is decided when an answer is asked for.
func (x *Index) Covers(bucket, prefix string) bool {
	if x == nil {
		return false
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	_, ok := x.generationForLocked(bucket, prefix)
	return ok
}

// generationForLocked finds the newest covering generation. A fresh parent
// inventory can replace the view of a child affected by a write.
func (x *Index) generationForLocked(bucket, prefix string) (*generation, bool) {
	x.expireLocked()
	if x.now().Before(x.blockedUntil) {
		return nil, false
	}
	for s := range x.refused {
		if overlappingScopes(s, Scope{Bucket: bucket, Prefix: prefix}) {
			return nil, false
		}
	}
	var best *generation
	for s, g := range x.gens {
		if s.Bucket != bucket || !strings.HasPrefix(prefix, s.Prefix) {
			continue
		}
		if best == nil || g.startSeq > best.startSeq {
			best = g
		}
	}
	return best, best != nil
}

func (x *Index) expireLocked() {
	now := x.now()
	for s, g := range x.gens {
		if now.Sub(g.started) >= x.maxAge {
			delete(x.gens, s)
		}
	}
	for s, until := range x.refused {
		if !now.Before(until) {
			delete(x.refused, s)
		}
	}
}

// inScope reports whether a write key, spelled bucket/key, lies under
// any configured scope. Writes elsewhere cannot change an answer.
func (x *Index) inScope(key string) bool {
	for _, s := range x.scopes {
		if strings.HasPrefix(key, s.full()) {
			return true
		}
	}
	return false
}

// Claimed marks keys dirty for a write about to be sent upstream. It is the
// listcache observer hook, and called under the listing fallback's lock.
func (x *Index) Claimed(keys []string) {
	x.mu.Lock()
	defer x.mu.Unlock()
	for _, key := range keys {
		if !x.inScope(key) {
			continue
		}
		m := x.dirty[key]
		if m == nil {
			m = &mark{}
			x.dirty[key] = m
		}
		m.contested = m.contested || m.inflight > 0
		m.inflight++
	}
	x.foldLocked()
}

// Released records that a write to these keys has ended, whatever its
// outcome: the keys stay dirty until a listing that begins after this moment
// has been published.
func (x *Index) Released(keys []string) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.seq++
	for _, key := range keys {
		m := x.dirty[key]
		if m == nil {
			if !x.inScope(key) {
				continue
			}
			// Folded away while in flight is not possible — only ended
			// marks are folded — so this is a change learned about without
			// a claim.
			m = &mark{}
			x.dirty[key] = m
		} else if m.inflight > 0 {
			m.inflight--
		}
		m.ended = x.seq
		m.change = nil
		if m.inflight == 0 {
			m.contested = false
		}
	}
	x.foldLocked()
}

// Purged forgets every generation and keeps any observation in progress from
// publishing. Dirty marks stay because they describe writes in flight.
func (x *Index) Purged() {
	x.mu.Lock()
	defer x.mu.Unlock()
	clear(x.gens)
	clear(x.observing)
	x.epoch++
}

// foldLocked keeps the dirty marks within MaxDirtyKeys, by folding the ended
// ones into their scopes' horizons.
func (x *Index) foldLocked() {
	if len(x.dirty) <= x.maxDirty {
		return
	}
	x.collectLocked()
	if len(x.dirty) <= x.maxDirty {
		return
	}
	for key, m := range x.dirty {
		if m.inflight > 0 {
			continue
		}
		for _, s := range x.scopes {
			if strings.HasPrefix(key, s.full()) && m.ended > x.horizon[s] {
				x.horizon[s] = m.ended
			}
		}
		delete(x.dirty, key)
	}
}

// collectLocked drops the dirty marks no generation needs any more: those of
// writes that ended before every published generation, and every observation in
// progress, of the scopes covering them began.
func (x *Index) collectLocked() {
	for key, m := range x.dirty {
		if m.inflight == 0 && !x.neededLocked(key, m) {
			delete(x.dirty, key)
		}
	}
}

func (x *Index) neededLocked(key string, m *mark) bool {
	for s, g := range x.gens {
		if m.change == nil && g.startSeq <= m.ended && strings.HasPrefix(key, s.full()) {
			return true
		}
	}
	for s, start := range x.observing {
		if start <= m.ended && strings.HasPrefix(key, s.full()) {
			return true
		}
	}
	return false
}

// Stats reports what the index holds.
type Stats struct {
	Generations int
	Entries     int
	Bytes       int64
	Capacity    int64
	DirtyKeys   int
	Learned     uint64
	Answers     uint64
	Refusals    uint64
}

func (x *Index) Stats() Stats {
	x.mu.Lock()
	x.expireLocked()
	s := Stats{Generations: len(x.gens), Capacity: x.maxBytes, DirtyKeys: len(x.dirty)}
	for _, g := range x.gens {
		s.Entries += len(g.entries)
		s.Bytes += g.bytes
	}
	x.mu.Unlock()
	s.Learned = x.learned.Load()
	s.Answers = x.answers.Load()
	s.Refusals = x.refusals.Load()
	return s
}

// search returns the index of the first entry whose key is not less than key.
func search(entries []Entry, key string) int {
	return sort.Search(len(entries), func(i int) bool { return entries[i].Key >= key })
}
