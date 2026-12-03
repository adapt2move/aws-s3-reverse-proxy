package listindex

import (
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Observation tracks one client-initiated LIST that could establish a
// complete inventory. It must be completed even if the request fails.
type Observation struct {
	index   *Index
	scope   Scope
	seq     uint64
	epoch   uint64
	started time.Time
}

func (x *Index) Observe(bucket string, q url.Values) *Observation {
	if x == nil || q.Has("start-after") {
		return nil
	}
	for _, values := range q {
		if len(values) != 1 {
			return nil
		}
	}
	page, err := ParseQuery(bucket, q, nil, "")
	if err != nil || page.Delimiter != "" || page.MaxKeys == 0 {
		return nil
	}
	scope := Scope{Bucket: bucket, Prefix: page.Prefix}
	if !x.inScope(scope.full()) {
		return nil
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	x.seq++
	x.observing[scope] = x.seq
	return &Observation{index: x, scope: scope, seq: x.seq, epoch: x.epoch, started: x.now()}
}

// Complete learns from a whole response only. It never follows a token or
// starts another upstream request.
func (o *Observation) Complete(status int, decodedBody []byte) {
	if o == nil {
		return
	}
	x := o.index
	var g *generation
	if status == http.StatusOK && decodedBody != nil {
		candidate := newGeneration(o.scope)
		page, err := appendPage(candidate, decodedBody, x.maxBytes)
		if err == nil && !*page.IsTruncated && page.NextContinuationToken == "" {
			g = candidate
		}
	}

	x.mu.Lock()
	defer x.mu.Unlock()
	if x.epoch != o.epoch {
		return
	}
	defer x.collectLocked()
	current := x.observing[o.scope] == o.seq
	if current {
		delete(x.observing, o.scope)
	}
	if x.now().Sub(o.started) >= x.maxAge {
		return
	}
	if status == http.StatusForbidden || status == http.StatusNotFound {
		x.expireLocked()
		// A later in-flight request may fail transiently. Only a newer
		// successful listing of this exact prefix supersedes a refusal.
		if newer := x.gens[o.scope]; newer != nil && newer.startSeq > o.seq {
			return
		}
		until := x.now().Add(x.maxAge)
		if _, known := x.refused[o.scope]; !known && len(x.refused) >= x.maxDirty {
			// Preserve the refusal guarantee without storing an unbounded
			// set of client-chosen prefixes.
			clear(x.refused)
			x.blockedUntil = until
		} else {
			x.refused[o.scope] = until
		}
		for s, snapshot := range x.gens {
			if snapshot.startSeq <= o.seq && overlappingScopes(s, o.scope) {
				delete(x.gens, s)
			}
		}
		for s, seq := range x.observing {
			if seq <= o.seq && overlappingScopes(s, o.scope) {
				delete(x.observing, s)
			}
		}
		return
	}
	if !current || g == nil {
		return
	}
	g.started, g.startSeq = o.started, o.seq
	if x.publishLocked(g) == nil {
		delete(x.refused, o.scope)
		x.learned.Add(1)
	}
}

func overlappingScopes(a, b Scope) bool {
	return a.Bucket == b.Bucket && (strings.HasPrefix(a.Prefix, b.Prefix) || strings.HasPrefix(b.Prefix, a.Prefix))
}
