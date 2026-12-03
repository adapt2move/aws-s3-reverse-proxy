// Package listindex keeps, in memory, a complete inventory of the keys under a
// few configured upstream prefixes, so that a listing the object store does
// not answer can still be answered — including one nobody asked for before
// the outage began.
//
// It complements internal/listcache rather than replacing it. The listing
// fallback there remembers the object store's exact answer to each listing a
// client made, which is the most faithful answer there is, but only for that
// listing: a new sub-folder, or the second page of one, has no remembered
// answer. The index answers those from an inventory instead — the whole
// prefix, listed in the background without a delimiter, page after page.
//
// Like the listing fallback it is a fallback and never a cache: the proxy
// asks the object store first, always, and only consults the index when that
// fails. The rules that make that safe are these:
//
//   - A generation — one complete inventory of one scope — is published only
//     once every page of it has arrived and been checked: in order, under the
//     scope, from the bucket asked for. A crawl that fails halfway publishes
//     nothing, and the previous generation stays in use for as long as it is
//     young enough.
//   - A generation is as old as the moment its crawl began, and none is used
//     after MaxAge. That bounds how long a change that did not pass through
//     this process — another replica, another client, a lifecycle rule — can
//     be missing from an answer.
//   - A change that did pass through this process marks its key dirty the
//     moment the write starts, before it is sent upstream. A page whose key
//     range contains a dirty key is refused, not served, until a crawl that
//     began after the write ended has been published. Nothing in a generation
//     is ever edited to match a write: this process cannot know the object
//     store's answer, only that it may have changed.
//   - A dirty mark is kept across generations and released only by time
//     order, so swapping generations never brings an answer from before a
//     write back to life.
//
// The package knows the shape of a ListObjectsV2 response and nothing about
// tenants or policy. The proxy hands it upstream prefixes and gets back
// upstream-shaped documents, which then go through the same tenant rewrite
// and policy filter as a live answer.
package listindex

import (
	"context"
	"errors"
	"fmt"
	"net/url"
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

// Fetcher sends one ListObjectsV2 request upstream, for the bucket and with
// the query given, and returns its status and decoded body.
type Fetcher func(ctx context.Context, bucket string, query url.Values) (status int, body []byte, err error)

// Options configures an Index.
type Options struct {
	Scopes []Scope

	// MaxBytes bounds the memory every published generation occupies
	// together. A crawl that would exceed it is abandoned, and publishes
	// nothing.
	MaxBytes int64

	// MaxAge is how old a generation may be, counted from the moment its
	// crawl began, and still be used.
	MaxAge time.Duration

	// Interval is the pause between two rounds of crawls. Zero starts no
	// background crawling at all; Crawl then has to be called.
	Interval time.Duration

	// ScanTimeout bounds one crawl of one scope.
	ScanTimeout time.Duration

	// MaxDirtyKeys bounds how many written keys are tracked one by one.
	// Beyond it, writes that have ended are folded into one mark per scope,
	// which refuses every answer from that scope until the next crawl.
	MaxDirtyKeys int

	// CursorSecret keys the continuation tokens the index hands out. Every
	// replica that shares it accepts the others' tokens.
	CursorSecret []byte

	// Now is the clock, for tests.
	Now func() time.Time

	// Logf reports crawls that fail. Nil discards.
	Logf func(format string, args ...any)
}

// Index is the inventory of every configured scope. It is safe for concurrent
// use.
type Index struct {
	scopes      []Scope
	maxBytes    int64
	maxAge      time.Duration
	interval    time.Duration
	scanTimeout time.Duration
	maxDirty    int
	now         func() time.Time
	logf        func(format string, args ...any)
	cursors     *cursorCodec

	fetch  Fetcher
	cancel context.CancelFunc
	done   chan struct{}

	mu sync.Mutex
	// seq orders write ends against crawl starts. It only grows.
	seq  uint64
	gens map[Scope]*generation
	// refused scopes remain unavailable through overlapping inventories until
	// the object store lets us complete a crawl of the refused scope.
	refused map[Scope]bool
	// dirty are the written keys, spelled bucket/key, under some scope.
	dirty map[string]*mark
	// horizon is, per scope, the latest end of the writes folded away when
	// there were too many to track one by one.
	horizon map[Scope]uint64
	// crawling is, per scope, the start of the crawl in progress.
	crawling map[Scope]uint64
	// epoch changes on Purge, so that a crawl that began before it does not
	// publish after it.
	epoch uint64

	crawls        atomic.Uint64
	crawlFailures atomic.Uint64
	answers       atomic.Uint64
	refusals      atomic.Uint64
}

// mark is one written key. inflight counts the writes to it that have not
// ended; ended is the sequence number at which the last one did.
type mark struct {
	inflight  int
	ended     uint64
	contested bool
	change    *confirmedChange
}

// dirtyFor reports whether the key may have changed since a crawl with this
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

// New creates an index with no generations. It crawls nothing until Start.
func New(opts Options) (*Index, error) {
	if len(opts.Scopes) == 0 {
		return nil, errors.New("list index: no scope configured")
	}
	if opts.MaxBytes <= 0 || opts.MaxAge <= 0 || opts.ScanTimeout <= 0 {
		return nil, errors.New("list index: max bytes, max age and scan timeout must be positive")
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
	if opts.Logf == nil {
		opts.Logf = func(string, ...any) {}
	}
	return &Index{
		scopes:      append([]Scope(nil), opts.Scopes...),
		maxBytes:    opts.MaxBytes,
		maxAge:      opts.MaxAge,
		interval:    opts.Interval,
		scanTimeout: opts.ScanTimeout,
		maxDirty:    opts.MaxDirtyKeys,
		now:         opts.Now,
		logf:        opts.Logf,
		cursors:     newCursorCodec(opts.CursorSecret),
		gens:        make(map[Scope]*generation),
		refused:     make(map[Scope]bool),
		dirty:       make(map[string]*mark),
		horizon:     make(map[Scope]uint64),
		crawling:    make(map[Scope]uint64),
	}, nil
}

// Start hands the index the way to reach the object store and, with an
// Interval, begins crawling every scope in the background: at once, and then
// Interval after each round has finished.
func (x *Index) Start(fetch Fetcher) {
	x.fetch = fetch
	if x.interval <= 0 {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	x.cancel, x.done = cancel, make(chan struct{})
	go func() {
		defer close(x.done)
		for {
			_ = x.Crawl(ctx)
			select {
			case <-ctx.Done():
				return
			case <-time.After(x.interval):
			}
		}
	}()
}

// Close stops background crawling and waits for it.
func (x *Index) Close() {
	if x == nil || x.cancel == nil {
		return
	}
	x.cancel()
	<-x.done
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

// generationForLocked finds the youngest usable generation whose scope
// contains the prefix — the most specific one when scopes nest.
func (x *Index) generationForLocked(bucket, prefix string) (*generation, bool) {
	for s := range x.refused {
		if s.Bucket == bucket && (strings.HasPrefix(prefix, s.Prefix) || strings.HasPrefix(s.Prefix, prefix)) {
			return nil, false
		}
	}
	var best *generation
	for _, s := range x.scopes {
		if s.Bucket != bucket || !strings.HasPrefix(prefix, s.Prefix) {
			continue
		}
		g := x.gens[s]
		if g == nil {
			continue
		}
		if x.now().Sub(g.started) > x.maxAge {
			delete(x.gens, s)
			continue
		}
		if best == nil || len(s.Prefix) > len(best.scope.Prefix) {
			best = g
		}
	}
	return best, best != nil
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
// outcome: the keys stay dirty until a crawl that begins after this moment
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

// Purged forgets every generation and keeps any crawl in progress from
// publishing. Dirty marks stay: they describe writes, not generations.
func (x *Index) Purged() {
	x.mu.Lock()
	defer x.mu.Unlock()
	clear(x.gens)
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
// writes that ended before every published generation, and every crawl in
// progress, of the scopes covering them began.
func (x *Index) collectLocked() {
	for key, m := range x.dirty {
		if m.inflight == 0 && !x.neededLocked(key, m) {
			delete(x.dirty, key)
		}
	}
}

func (x *Index) neededLocked(key string, m *mark) bool {
	for _, s := range x.scopes {
		if !strings.HasPrefix(key, s.full()) {
			continue
		}
		if g := x.gens[s]; m.change == nil && g != nil && g.startSeq <= m.ended {
			return true
		}
		if start := x.crawling[s]; start != 0 && start <= m.ended {
			return true
		}
	}
	return false
}

// Stats reports what the index holds.
type Stats struct {
	Generations   int
	Entries       int
	Bytes         int64
	Capacity      int64
	DirtyKeys     int
	Crawls        uint64
	CrawlFailures uint64
	Answers       uint64
	Refusals      uint64
}

func (x *Index) Stats() Stats {
	x.mu.Lock()
	s := Stats{Generations: len(x.gens), Capacity: x.maxBytes, DirtyKeys: len(x.dirty)}
	for _, g := range x.gens {
		s.Entries += len(g.entries)
		s.Bytes += g.bytes
	}
	x.mu.Unlock()
	s.Crawls = x.crawls.Load()
	s.CrawlFailures = x.crawlFailures.Load()
	s.Answers = x.answers.Load()
	s.Refusals = x.refusals.Load()
	return s
}

// search returns the index of the first entry whose key is not less than key.
func search(entries []Entry, key string) int {
	return sort.Search(len(entries), func(i int) bool { return entries[i].Key >= key })
}
