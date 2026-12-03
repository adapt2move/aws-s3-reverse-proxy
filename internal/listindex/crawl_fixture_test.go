package listindex

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

type testIndex struct {
	*Index
	fetch         func(context.Context, string, url.Values) (int, []byte, error)
	scanTimeout   time.Duration
	crawlFailures uint64
}

// crawlPageSize is what each page of a crawl asks for: the most the object
// store hands out at once.
const crawlPageSize = 1000

// errDefinitive is a crawl the object store refused, rather than failed: the
// bucket is gone, the credentials no longer reach it. Whatever was indexed
// describes a state it no longer agrees with.
var errDefinitive = errors.New("the object store refused the crawl")

// Crawl lists every scope once, one after the other, and publishes each
// inventory that arrives complete. It returns the first failure.
func (x *testIndex) Crawl(ctx context.Context) error {
	var first error
	for _, s := range x.scopes {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := x.crawlScope(ctx, s); err != nil {
			if first == nil {
				first = err
			}
		}
	}
	return first
}

// crawlScope lists one scope from the start to its end and publishes the
// result. Nothing is published unless every page arrived and passed the
// checks; the previous generation then stays in use until MaxAge.
func (x *testIndex) crawlScope(ctx context.Context, s Scope) error {
	if x.fetch == nil {
		return errors.New("list index: not started")
	}

	x.mu.Lock()
	x.seq++
	startSeq := x.seq
	x.observing[s] = startSeq
	budget := x.maxBytes
	for other, g := range x.gens {
		if other != s {
			budget -= g.bytes
		}
	}
	x.mu.Unlock()
	started := x.now()
	defer func() {
		x.mu.Lock()
		if x.observing[s] == startSeq {
			delete(x.observing, s)
		}
		x.collectLocked()
		x.mu.Unlock()
	}()

	ctx, cancel := context.WithTimeout(ctx, x.scanTimeout)
	defer cancel()
	g, err := x.list(ctx, s, budget)
	if err != nil {
		x.crawlFailures++
		if errors.Is(err, errDefinitive) {
			x.mu.Lock()
			if x.observing[s] == startSeq {
				delete(x.gens, s)

			}
			x.mu.Unlock()
		}
		return err
	}
	g.started, g.startSeq = started, startSeq

	x.mu.Lock()
	defer x.mu.Unlock()
	if x.observing[s] != startSeq {
		// A purge or a newer crawl superseded this crawl.
		return nil
	}
	return x.publishLocked(g)
}

// list pages through one scope and returns the inventory, checked.
func (x *testIndex) list(ctx context.Context, s Scope, budget int64) (*generation, error) {
	g := newGeneration(s)
	token := ""
	for page := 1; ; page++ {
		query := url.Values{
			"list-type":     {"2"},
			"prefix":        {s.Prefix},
			"encoding-type": {"url"},
			"fetch-owner":   {"true"},
			"max-keys":      {strconv.Itoa(crawlPageSize)},
		}
		if token != "" {
			query.Set("continuation-token", token)
		}
		status, body, err := x.fetch(ctx, s.Bucket, query)
		if err != nil {
			return nil, fmt.Errorf("page %d: %w", page, err)
		}
		switch {
		case status == http.StatusOK:
		case status >= 400 && status < 500 && status != http.StatusTooManyRequests && status != http.StatusRequestTimeout:
			return nil, fmt.Errorf("page %d: %w: answered %d", page, errDefinitive, status)
		default:
			return nil, fmt.Errorf("page %d: answered %d", page, status)
		}
		p, err := appendPage(g, body, budget)
		if err != nil {
			return nil, fmt.Errorf("page %d: %w", page, err)
		}
		if p.EncodingType != "url" {
			return nil, fmt.Errorf("page %d: keys are not URL-encoded", page)
		}
		if !*p.IsTruncated {
			return g, nil
		}
		if p.NextContinuationToken == "" || p.NextContinuationToken == token {
			return nil, fmt.Errorf("page %d: truncated without a new continuation token", page)
		}
		token = p.NextContinuationToken
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
}
