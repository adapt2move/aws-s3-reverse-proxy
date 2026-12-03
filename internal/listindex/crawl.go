package listindex

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// crawlPageSize is what each page of a crawl asks for: the most the object
// store hands out at once.
const crawlPageSize = 1000

// entryOverhead approximates what an entry costs beyond its strings: the
// struct in the slice, and the slack an appended slice carries.
const entryOverhead = 96

// errDefinitive is a crawl the object store refused, rather than failed: the
// bucket is gone, the credentials no longer reach it. Whatever was indexed
// describes a state it no longer agrees with.
var errDefinitive = errors.New("the object store refused the crawl")

// Crawl lists every scope once, one after the other, and publishes each
// inventory that arrives complete. It returns the first failure.
func (x *Index) Crawl(ctx context.Context) error {
	var first error
	for _, s := range x.scopes {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := x.crawlScope(ctx, s); err != nil {
			x.logf("list index: crawling %s failed: %v", s, err)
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
func (x *Index) crawlScope(ctx context.Context, s Scope) error {
	if x.fetch == nil {
		return errors.New("list index: not started")
	}
	x.crawls.Add(1)
	x.mu.Lock()
	x.seq++
	startSeq, epoch := x.seq, x.epoch
	x.crawling[s] = startSeq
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
		if x.crawling[s] == startSeq {
			delete(x.crawling, s)
		}
		x.collectLocked()
		x.mu.Unlock()
	}()

	ctx, cancel := context.WithTimeout(ctx, x.scanTimeout)
	defer cancel()
	g, err := x.list(ctx, s, budget)
	if err != nil {
		x.crawlFailures.Add(1)
		if errors.Is(err, errDefinitive) {
			x.mu.Lock()
			if x.epoch == epoch && x.crawling[s] == startSeq {
				delete(x.gens, s)
				x.refused[s] = true
			}
			x.mu.Unlock()
		}
		return err
	}
	g.started, g.startSeq = started, startSeq

	x.mu.Lock()
	defer x.mu.Unlock()
	if x.epoch != epoch || x.crawling[s] != startSeq {
		// A purge or a newer crawl superseded this crawl.
		return nil
	}
	// A crawl may have read a page before a confirmed write updated it.
	// Apply those writes before replacing the current inventory.
	for key, m := range x.dirty {
		if m.change != nil && m.ended >= startSeq && strings.HasPrefix(key, s.full()) {
			g.apply(m.change)
		}
	}
	budget = x.maxBytes
	for other, live := range x.gens {
		if other != s {
			budget -= live.bytes
		}
	}
	if g.bytes > budget {
		x.crawlFailures.Add(1)
		return errors.New("the updated inventory exceeds the memory left for it")
	}
	x.gens[s] = g
	delete(x.refused, s)
	return nil
}

// listPage is what a crawl reads of one ListObjectsV2 page. The tags carry
// no namespace, so they match the S3 namespace and none alike.
type listPage struct {
	XMLName               xml.Name `xml:"ListBucketResult"`
	Name                  string   `xml:"Name"`
	Prefix                string   `xml:"Prefix"`
	EncodingType          string   `xml:"EncodingType"`
	IsTruncated           bool     `xml:"IsTruncated"`
	NextContinuationToken string   `xml:"NextContinuationToken"`
	Contents              []struct {
		Key          string `xml:"Key"`
		LastModified string `xml:"LastModified"`
		ETag         string `xml:"ETag"`
		Size         string `xml:"Size"`
		StorageClass string `xml:"StorageClass"`
		Owner        *struct {
			ID          string `xml:"ID"`
			DisplayName string `xml:"DisplayName"`
		} `xml:"Owner"`
	} `xml:"Contents"`
	CommonPrefixes []struct {
		Prefix string `xml:"Prefix"`
	} `xml:"CommonPrefixes"`
}

// list pages through one scope and returns the inventory, checked.
func (x *Index) list(ctx context.Context, s Scope, budget int64) (*generation, error) {
	g := &generation{scope: s}
	token, last := "", ""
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
		var p listPage
		if err := xml.Unmarshal(body, &p); err != nil {
			return nil, fmt.Errorf("page %d: unreadable: %v", page, err)
		}
		if p.Name != s.Bucket {
			return nil, fmt.Errorf("page %d: lists bucket %q", page, p.Name)
		}
		if p.EncodingType != "url" {
			return nil, fmt.Errorf("page %d: keys are not URL-encoded (EncodingType %q)", page, p.EncodingType)
		}
		if prefix, err := decodeKey(p.Prefix); err != nil || prefix != s.Prefix {
			return nil, fmt.Errorf("page %d: lists prefix %q", page, p.Prefix)
		}
		if len(p.CommonPrefixes) > 0 {
			return nil, fmt.Errorf("page %d: rolled keys up without a delimiter", page)
		}
		for _, c := range p.Contents {
			key, err := decodeKey(c.Key)
			if err != nil {
				return nil, fmt.Errorf("page %d: key %q: %v", page, c.Key, err)
			}
			if key == "" || !strings.HasPrefix(key, s.Prefix) {
				return nil, fmt.Errorf("page %d: key %q is outside the scope", page, key)
			}
			if len(g.entries) > 0 && key <= last {
				return nil, fmt.Errorf("page %d: key %q is not after %q", page, key, last)
			}
			size, err := strconv.ParseInt(c.Size, 10, 64)
			if err != nil || size < 0 {
				return nil, fmt.Errorf("page %d: key %q has size %q", page, key, c.Size)
			}
			e := Entry{
				Key:          key,
				Size:         size,
				LastModified: c.LastModified,
				ETag:         c.ETag,
				StorageClass: c.StorageClass,
			}
			if c.Owner != nil {
				e.Owner = &Owner{ID: c.Owner.ID, DisplayName: c.Owner.DisplayName}
			}
			g.bytes += entryCost(e)
			if g.bytes > budget {
				return nil, fmt.Errorf("page %d: the inventory exceeds the memory left for it (%d bytes)", page, budget)
			}
			g.entries = append(g.entries, e)
			last = key
		}
		if !p.IsTruncated {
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

// decodeKey undoes encoding-type=url. S3 percent-encodes, and some stores
// write a space as `+`: QueryUnescape reads both, and a literal `+` always
// arrives as %2B.
func decodeKey(v string) (string, error) {
	return url.QueryUnescape(v)
}
