package listindex

import (
	"bytes"
	"encoding/xml"
	"errors"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

var (
	// ErrNotCovered is a listing outside every scope, or of a scope with no
	// generation young enough to use.
	ErrNotCovered = errors.New("no usable inventory covers this listing")
	// ErrDirty is a page a write through this proxy may have changed since
	// the inventory was taken.
	ErrDirty = errors.New("a write may have changed this page since the inventory was taken")
	// ErrUnsupported is a listing the index does not answer: ListObjects v1,
	// a continuation token the object store minted, or a parameter it would
	// have to guess the meaning of.
	ErrUnsupported = errors.New("the inventory does not answer this kind of listing")
)

// maxKeysLimit is the most keys one page holds, whatever the client asks for.
const maxKeysLimit = 1000

// Query is one ListObjectsV2 page, as it would be sent upstream: Prefix and
// StartAfter carry the tenant prefix.
type Query struct {
	Bucket     string
	Prefix     string
	Delimiter  string
	MaxKeys    int
	StartAfter string
	EncodeURL  bool
	FetchOwner bool

	// Cursor is the position an index token named; nil on a first page.
	// Token is that token, echoed back as ContinuationToken.
	Cursor *Cursor
	Token  string
}

// ParseQuery reads a page from the query of an upstream ListObjectsV2
// request. cursor and token are an index token the proxy already opened and
// took out of the query; a continuation token still in it is the object
// store's, and makes the page one the index cannot answer.
func ParseQuery(bucket string, q url.Values, cursor *Cursor, token string) (Query, error) {
	if q.Get("list-type") != "2" {
		return Query{}, ErrUnsupported
	}
	if q.Has("continuation-token") || q.Has("marker") {
		return Query{}, ErrUnsupported
	}
	out := Query{
		Bucket:     bucket,
		Prefix:     q.Get("prefix"),
		Delimiter:  q.Get("delimiter"),
		MaxKeys:    maxKeysLimit,
		StartAfter: q.Get("start-after"),
		Cursor:     cursor,
		Token:      token,
	}
	if v := q.Get("max-keys"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return Query{}, ErrUnsupported
		}
		out.MaxKeys = min(n, maxKeysLimit)
	}
	switch q.Get("encoding-type") {
	case "":
	case "url":
		out.EncodeURL = true
	default:
		return Query{}, ErrUnsupported
	}
	if v := q.Get("fetch-owner"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return Query{}, ErrUnsupported
		}
		out.FetchOwner = b
	}
	return out, nil
}

// Answer is a page the index answered.
type Answer struct {
	// Body is an upstream-shaped ListObjectsV2 document: keys carry the
	// tenant prefix, exactly as the object store would have sent them.
	Body []byte
	// Age is time since the upstream request that supplied the inventory began.
	Age time.Duration
}

// Answer builds the page a query asks for from the youngest usable
// inventory, or says why it will not.
func (x *Index) Answer(q Query) (*Answer, error) {
	if x == nil {
		return nil, ErrNotCovered
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	g, ok := x.generationForLocked(q.Bucket, q.Prefix)
	if !ok {
		return nil, ErrNotCovered
	}
	for s, horizon := range x.horizon {
		if s.Bucket == g.scope.Bucket && strings.HasPrefix(g.scope.Prefix, s.Prefix) && horizon >= g.startSeq {
			x.refusals.Add(1)
			return nil, ErrDirty
		}
	}

	// Where the page begins: after the cursor's position — S3 ignores
	// start-after on a continued listing — or after start-after.
	after, skipPrefix := q.StartAfter, false
	if q.Cursor != nil {
		after, skipPrefix = q.Cursor.After, q.Cursor.Prefix
	}
	entries := g.entries
	lo := search(entries, q.Prefix)
	if after != "" {
		lo = max(lo, firstAfter(entries, after, skipPrefix))
	}
	hi := endOf(entries, q.Prefix)

	var contents []Entry
	var prefixes []string
	i := lo
	lastPrefix := false
	for i < hi && len(contents)+len(prefixes) < q.MaxKeys {
		key := entries[i].Key
		if q.Delimiter != "" {
			if j := strings.Index(key[len(q.Prefix):], q.Delimiter); j >= 0 {
				cp := key[:len(q.Prefix)+j+len(q.Delimiter)]
				i = endOf(entries, cp)
				if cp <= after {
					continue
				}
				prefixes = append(prefixes, cp)
				lastPrefix = true
				continue
			}
		}
		if q.FetchOwner && (entries[i].optimistic || entries[i].Owner == nil) {
			return nil, ErrUnsupported
		}
		contents = append(contents, entries[i])
		lastPrefix = false
		i++
	}
	// S3 answers max-keys=0 with an empty page that is not truncated.
	truncated := i < hi && q.MaxKeys > 0

	// The page covers the keys after its start and, when there is a next
	// page, up to the last key it consumed. A key written in that range may
	// be in it, may be missing from it, or may have moved its end.
	end := ""
	if truncated {
		end = entries[i-1].Key
	}
	if q.MaxKeys > 0 {
		full := q.Bucket + "/"
		for key, m := range x.dirty {
			if !m.dirtyFor(g.startSeq) || !strings.HasPrefix(key, full+q.Prefix) {
				continue
			}
			k := key[len(full):]
			if k <= after || (skipPrefix && strings.HasPrefix(k, after)) {
				continue
			}
			if truncated && k > end {
				continue
			}
			x.refusals.Add(1)
			return nil, ErrDirty
		}
	}

	var next string
	if truncated {
		var cur Cursor
		if lastPrefix {
			cur = Cursor{After: prefixes[len(prefixes)-1], Prefix: true}
		} else {
			cur = Cursor{After: contents[len(contents)-1].Key}
		}
		next = x.cursors.seal(cur, q.Bucket, q.Prefix, q.Delimiter)
	}
	x.answers.Add(1)
	return &Answer{
		Body: render(q, contents, prefixes, truncated, next),
		Age:  x.now().Sub(g.started),
	}, nil
}

// firstAfter returns the index of the first entry after a position: after
// the key itself, or after every key under it when it is a common prefix.
func firstAfter(entries []Entry, after string, prefix bool) int {
	if prefix {
		return endOf(entries, after)
	}
	i := search(entries, after)
	if i < len(entries) && entries[i].Key == after {
		i++
	}
	return i
}

// endOf returns the index of the first entry, at or after the first one
// under prefix, that is no longer under it. Keys under a prefix are
// contiguous in sorted order, so this is a binary search.
func endOf(entries []Entry, prefix string) int {
	lo := search(entries, prefix)
	return lo + sort.Search(len(entries)-lo, func(i int) bool {
		return !strings.HasPrefix(entries[lo+i].Key, prefix)
	})
}

// render writes a ListObjectsV2 document the way the object store does.
func render(q Query, contents []Entry, prefixes []string, truncated bool, next string) []byte {
	var b bytes.Buffer
	b.WriteString(`<?xml version="1.0" encoding="UTF-8"?>` + "\n")
	b.WriteString(`<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`)
	elem(&b, "Name", q.Bucket)
	elem(&b, "Prefix", key(q, q.Prefix))
	if q.Delimiter != "" {
		elem(&b, "Delimiter", key(q, q.Delimiter))
	}
	elem(&b, "MaxKeys", strconv.Itoa(q.MaxKeys))
	if q.EncodeURL {
		elem(&b, "EncodingType", "url")
	}
	elem(&b, "KeyCount", strconv.Itoa(len(contents)+len(prefixes)))
	elem(&b, "IsTruncated", strconv.FormatBool(truncated))
	if q.Token != "" {
		elem(&b, "ContinuationToken", q.Token)
	}
	if next != "" {
		elem(&b, "NextContinuationToken", next)
	}
	if q.Cursor == nil && q.StartAfter != "" {
		elem(&b, "StartAfter", key(q, q.StartAfter))
	}
	for _, e := range contents {
		b.WriteString("<Contents>")
		elem(&b, "Key", key(q, e.Key))
		if e.LastModified != "" {
			elem(&b, "LastModified", e.LastModified)
		}
		elem(&b, "ETag", e.ETag)
		elem(&b, "Size", strconv.FormatInt(e.Size, 10))
		if q.FetchOwner && e.Owner != nil {
			b.WriteString("<Owner>")
			elem(&b, "ID", e.Owner.ID)
			elem(&b, "DisplayName", e.Owner.DisplayName)
			b.WriteString("</Owner>")
		}
		if e.StorageClass != "" {
			elem(&b, "StorageClass", e.StorageClass)
		}
		b.WriteString("</Contents>")
	}
	for _, p := range prefixes {
		b.WriteString("<CommonPrefixes>")
		elem(&b, "Prefix", key(q, p))
		b.WriteString("</CommonPrefixes>")
	}
	b.WriteString("</ListBucketResult>")
	return b.Bytes()
}

// key spells a key the way the query asked for it. With encoding-type=url,
// every byte that is not unreserved is percent-encoded — a space as %20, so
// that a path decoder reads it as well as a query decoder does.
func key(q Query, v string) string {
	if !q.EncodeURL {
		return v
	}
	return EncodeKey(v)
}

// EncodeKey is encoding-type=url as the index writes it.
func EncodeKey(v string) string {
	return strings.ReplaceAll(url.QueryEscape(v), "+", "%20")
}

func elem(b *bytes.Buffer, name, value string) {
	b.WriteString("<" + name + ">")
	_ = xml.EscapeText(b, []byte(value))
	b.WriteString("</" + name + ">")
}
