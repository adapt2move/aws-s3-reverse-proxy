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
	return &Observation{index: x, scope: scope, seq: x.seq, started: x.now()}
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
	if x.observing[o.scope] != o.seq {
		return
	}
	defer func() {
		delete(x.observing, o.scope)
		x.collectLocked()
	}()
	if status == http.StatusForbidden || status == http.StatusNotFound {
		x.expireLocked()
		until := x.now().Add(x.maxAge)
		if _, known := x.refused[o.scope]; !known && len(x.refused) >= x.maxDirty {
			// Preserve the refusal guarantee without storing an unbounded
			// set of client-chosen prefixes.
			clear(x.refused)
			x.blockedUntil = until
		} else {
			x.refused[o.scope] = until
		}
		for s := range x.gens {
			if overlappingScopes(s, o.scope) {
				delete(x.gens, s)
			}
		}
		for s := range x.observing {
			if overlappingScopes(s, o.scope) {
				delete(x.observing, s)
			}
		}
		return
	}
	if g == nil || x.now().Sub(o.started) >= x.maxAge {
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
