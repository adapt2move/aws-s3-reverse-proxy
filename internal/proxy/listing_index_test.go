package proxy

import (
	"encoding/xml"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Kriechi/aws-s3-reverse-proxy/internal/listcache"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/listindex"
)

// bucketStore is an object store that lists for real: ListObjectsV2 with
// prefix, delimiter, start-after, max-keys, encoding-type and tokens of its
// own, over keys a PUT adds and a DELETE removes. listStatus makes every
// listing fail; delay slows it down.
type bucketStore struct {
	mu         sync.Mutex
	keys       map[string]bool
	listStatus int
	delay      time.Duration
}

func newBucketStore(keys ...string) *bucketStore {
	s := &bucketStore{keys: map[string]bool{}}
	for _, k := range keys {
		s.keys[k] = true
	}
	return s
}

func (s *bucketStore) set(change func(*bucketStore)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	change(s)
}

func (s *bucketStore) serve(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/bucket/")
	switch r.Method {
	case http.MethodPut:
		s.set(func(s *bucketStore) { s.keys[key] = true })
		w.Header().Set("Etag", `"new"`)
		return
	case http.MethodDelete:
		s.set(func(s *bucketStore) { delete(s.keys, key) })
		w.WriteHeader(http.StatusNoContent)
		return
	}
	s.mu.Lock()
	status, delay := s.listStatus, s.delay
	var keys []string
	for k := range s.keys {
		keys = append(keys, k)
	}
	s.mu.Unlock()
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-r.Context().Done():
			return
		}
	}
	if status != 0 {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(status)
		_, _ = fmt.Fprintf(w, `<Error><Code>Status%d</Code><Message>no</Message></Error>`, status)
		return
	}
	sort.Strings(keys)
	q := r.URL.Query()
	prefix, delimiter := q.Get("prefix"), q.Get("delimiter")
	maxKeys := 1000
	if v := q.Get("max-keys"); v != "" {
		maxKeys, _ = strconv.Atoi(v)
	}
	after := q.Get("start-after")
	if tok := q.Get("continuation-token"); tok != "" {
		after = strings.TrimPrefix(tok, "upstream:")
	}
	enc := func(v string) string {
		if q.Get("encoding-type") == "url" {
			return url.QueryEscape(v)
		}
		return v
	}
	var contents, prefixes []string
	last, truncated := "", false
	for _, k := range keys {
		if !strings.HasPrefix(k, prefix) || k <= after {
			continue
		}
		entry, isPrefix := k, false
		if delimiter != "" {
			if i := strings.Index(k[len(prefix):], delimiter); i >= 0 {
				entry, isPrefix = k[:len(prefix)+i+len(delimiter)], true
			}
		}
		if isPrefix && len(prefixes) > 0 && prefixes[len(prefixes)-1] == entry {
			last = k
			continue
		}
		if isPrefix && entry == last {
			continue
		}
		if len(contents)+len(prefixes) == maxKeys {
			truncated = true
			break
		}
		if isPrefix {
			prefixes = append(prefixes, entry)
		} else {
			contents = append(contents, entry)
		}
		last = k
	}
	var b strings.Builder
	fmt.Fprintf(&b, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>bucket</Name><Prefix>%s</Prefix>`, enc(prefix))
	if q.Get("encoding-type") == "url" {
		b.WriteString(`<EncodingType>url</EncodingType>`)
	}
	fmt.Fprintf(&b, `<KeyCount>%d</KeyCount><IsTruncated>%t</IsTruncated>`, len(contents)+len(prefixes), truncated)
	if truncated {
		fmt.Fprintf(&b, `<NextContinuationToken>upstream:%s</NextContinuationToken>`, last)
	}
	if v := q.Get("start-after"); v != "" {
		fmt.Fprintf(&b, `<StartAfter>%s</StartAfter>`, enc(v))
	}
	for _, k := range contents {
		fmt.Fprintf(&b, `<Contents><Key>%s</Key><LastModified>2026-01-02T03:04:05.000Z</LastModified><ETag>"e"</ETag><Size>1</Size><StorageClass>STANDARD</StorageClass></Contents>`, enc(k))
	}
	for _, p := range prefixes {
		fmt.Fprintf(&b, `<CommonPrefixes><Prefix>%s</Prefix></CommonPrefixes>`, enc(p))
	}
	b.WriteString(`</ListBucketResult>`)
	w.Header().Set("Content-Type", "application/xml")
	_, _ = w.Write([]byte(b.String()))
}

var indexedTree = []string{
	tenantA + "/datasets/2026/a.csv",
	tenantA + "/datasets/2026/private/secret.csv",
	tenantA + "/datasets/2027/b.csv",
	tenantA + "/workspaces/w/notes.txt",
	tenantB + "/datasets/2026/theirs.csv",
}

// newIndexedProxy is the deployment with the listing fallback and the list
// index on tenant A's prefix, over a store that lists for real. The index
// does not crawl on its own; crawl does that.
func newIndexedProxy(t *testing.T, timeout time.Duration, tweaks ...func(*Config)) (*Handler, *fakeUpstream, *bucketStore, *fixtureIndex) {
	t.Helper()
	index, err := listindex.New(listindex.Options{
		Scopes:       []listindex.Scope{{Bucket: "bucket", Prefix: tenantA + "/"}},
		MaxBytes:     1 << 20,
		MaxAge:       time.Hour,
		CursorSecret: testPepper,
	})
	require.NoError(t, err)
	h, upstream := newTestProxy(t, append([]func(*Config){func(cfg *Config) {
		cfg.ListFallback = listcache.New(listcache.Options{MaxBytes: 1 << 20, MaxAge: time.Hour, Observer: index})
		cfg.ListFallbackTimeout = timeout
		cfg.ListIndex = index
	}}, tweaks...)...)
	t.Cleanup(h.Close)
	store := newBucketStore(indexedTree...)
	upstream.mu.Lock()
	upstream.respond = store.serve
	upstream.mu.Unlock()
	return h, upstream, store, &fixtureIndex{index, h}
}

type listedPage struct {
	Prefix     string   `xml:"Prefix"`
	Truncated  bool     `xml:"IsTruncated"`
	Next       string   `xml:"NextContinuationToken"`
	Token      string   `xml:"ContinuationToken"`
	StartAfter string   `xml:"StartAfter"`
	Keys       []string `xml:"Contents>Key"`
	Prefixes   []string `xml:"CommonPrefixes>Prefix"`
}

func listQuery(t *testing.T, h *Handler, tenant, level, query string) (*http.Response, listedPage, string) {
	t.Helper()
	resp := do(t, h, clientRequest{method: http.MethodGet, target: "/bucket?" + query, tenant: tenant, level: level}).Result()
	body := readBody(t, resp)
	var p listedPage
	if resp.StatusCode == http.StatusOK {
		require.NoError(t, xml.Unmarshal([]byte(body), &p), body)
	}
	return resp, p, body
}

func down(s *bucketStore) {
	s.set(func(s *bucketStore) { s.listStatus = http.StatusInternalServerError })
}
func up(s *bucketStore) { s.set(func(s *bucketStore) { s.listStatus = 0 }) }

func TestTheListIndexIsOffUnlessConfigured(t *testing.T) {
	h, upstream, _ := newFallbackProxy(t, time.Second)
	store := newBucketStore(indexedTree...)
	upstream.mu.Lock()
	upstream.respond = store.serve
	upstream.mu.Unlock()
	down(store)
	resp, _, _ := listQuery(t, h, tenantA, "rw", "list-type=2&prefix=datasets/2027/")
	assert.Equal(t, http.StatusInternalServerError, resp.StatusCode)
	assert.Empty(t, resp.Header.Get("X-Cache"))

	_, err := New(func() Config {
		cfg := testConfig(t, upstream.server.URL)
		cfg.ListIndex, _ = listindex.New(listindex.Options{
			Scopes: []listindex.Scope{{Bucket: "bucket"}}, MaxBytes: 1, MaxAge: time.Hour, CursorSecret: testPepper,
		})
		return cfg
	}())
	assert.Error(t, err, "the index follows the fallback's write tracking, and needs it")
}

func TestTheIndexAnswersAListingNobodyMadeBeforeTheOutage(t *testing.T) {
	h, upstream, store, index := newIndexedProxy(t, time.Second)
	crawl(t, index)
	down(store)
	before := upstream.count()

	resp, p, body := listQuery(t, h, tenantA, "rw", "list-type=2&prefix=datasets/2027/&delimiter=/")
	require.Equal(t, http.StatusOK, resp.StatusCode, body)
	assert.Equal(t, "INDEX", resp.Header.Get("X-Cache"))
	assert.NotEmpty(t, resp.Header.Get("Age"))
	assert.Equal(t, []string{"datasets/2027/b.csv"}, p.Keys)
	assert.Equal(t, "datasets/2027/", p.Prefix)
	assert.NotContains(t, body, tenantA, "the tenant prefix is stripped like on a live answer")
	assert.Equal(t, before+1, upstream.count(), "the object store was asked first")

	_, p, _ = listQuery(t, h, tenantA, "rw", "list-type=2&prefix=datasets/2026/&encoding-type=url")
	assert.Equal(t, []string{"datasets%2F2026%2Fa.csv"}, p.Keys, "what rw may not read is filtered out")
	_, p, _ = listQuery(t, h, tenantA, "rws", "list-type=2&prefix=datasets/2026/")
	assert.Equal(t, []string{"datasets/2026/a.csv", "datasets/2026/private/secret.csv"}, p.Keys, "and rws may")
	_, p, _ = listQuery(t, h, tenantA, "rws", "list-type=2&prefix=datasets/&delimiter=/")
	assert.Equal(t, []string{"datasets/2026/", "datasets/2027/"}, p.Prefixes)
}

func TestAnotherTenantIsNotAnsweredFromTheIndex(t *testing.T) {
	h, _, store, index := newIndexedProxy(t, time.Second)
	crawl(t, index)
	down(store)
	resp, _, body := listQuery(t, h, tenantB, "rw", "list-type=2&prefix=datasets/")
	assert.Equal(t, http.StatusInternalServerError, resp.StatusCode)
	assert.NotContains(t, body, "theirs")
}

func TestTheIndexAnswersWhenTheObjectStoreIsTooSlow(t *testing.T) {
	h, _, store, index := newIndexedProxy(t, 50*time.Millisecond)
	crawl(t, index)
	store.set(func(s *bucketStore) { s.delay = 2 * time.Second })
	start := time.Now()
	resp, p, _ := listQuery(t, h, tenantA, "rw", "list-type=2&prefix=datasets/2027/")
	assert.Less(t, time.Since(start), time.Second)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "INDEX", resp.Header.Get("X-Cache"))
	assert.Equal(t, []string{"datasets/2027/b.csv"}, p.Keys)
}

func TestARefusalIsNotMaskedByTheIndex(t *testing.T) {
	for _, status := range []int{http.StatusForbidden, http.StatusNotFound, http.StatusBadRequest} {
		h, _, store, index := newIndexedProxy(t, time.Second)
		crawl(t, index)
		store.set(func(s *bucketStore) { s.listStatus = status })
		resp, _, _ := listQuery(t, h, tenantA, "rw", "list-type=2&prefix=datasets/2027/")
		assert.Equal(t, status, resp.StatusCode)
		assert.Empty(t, resp.Header.Get("X-Cache"))
	}
}

func TestTheExactFallbackIsPreferredToTheIndex(t *testing.T) {
	h, _, store, index := newIndexedProxy(t, time.Second)
	crawl(t, index)
	resp, _, _ := listQuery(t, h, tenantA, "rw", "list-type=2&prefix=datasets/2027/")
	require.Equal(t, http.StatusOK, resp.StatusCode)
	down(store)
	resp, _, _ = listQuery(t, h, tenantA, "rw", "list-type=2&prefix=datasets/2027/")
	assert.Equal(t, "FALLBACK", resp.Header.Get("X-Cache"))
}

func TestPagingThroughTheIndexAndBackToTheObjectStore(t *testing.T) {
	h, upstream, store, index := newIndexedProxy(t, time.Second)
	crawl(t, index)
	down(store)

	query := "list-type=2&prefix=datasets/&delimiter=/&max-keys=1"
	resp, first, body := listQuery(t, h, tenantA, "rws", query)
	require.Equal(t, http.StatusOK, resp.StatusCode, body)
	assert.Equal(t, []string{"datasets/2026/"}, first.Prefixes)
	require.True(t, first.Truncated)
	require.True(t, listindex.IsToken(first.Next))

	next := query + "&continuation-token=" + url.QueryEscape(first.Next)
	resp, second, body := listQuery(t, h, tenantA, "rws", next)
	require.Equal(t, http.StatusOK, resp.StatusCode, body)
	assert.Equal(t, "INDEX", resp.Header.Get("X-Cache"))
	assert.Equal(t, []string{"datasets/2027/"}, second.Prefixes, "the next page is answered offline too")
	assert.False(t, second.Truncated)
	assert.Equal(t, first.Next, second.Token)

	// The object store is back. The index's token is turned into the
	// position it stands for, and the answer trimmed to the continuation.
	up(store)
	resp, live, body := listQuery(t, h, tenantA, "rws", next)
	require.Equal(t, http.StatusOK, resp.StatusCode, body)
	assert.Empty(t, resp.Header.Get("X-Cache"), "answered by the object store")
	assert.NotContains(t, live.Prefixes, "datasets/2026/", "the prefix the last page ended on is not repeated")
	assert.Empty(t, live.StartAfter, "the position is not echoed")
	assert.Equal(t, first.Next, live.Token)
	sent := upstream.last(t)
	assert.False(t, sent.query.Has("continuation-token"), "a token the object store never minted is not sent to it")
	assert.Equal(t, tenantA+"/datasets/2026/", sent.query.Get("start-after"))

	// The object store spent its one key on the repeated prefix, so the
	// page is empty and truncated; its own token carries on from there.
	require.True(t, live.Truncated)
	require.False(t, listindex.IsToken(live.Next))
	_, rest, _ := listQuery(t, h, tenantA, "rws", query+"&continuation-token="+url.QueryEscape(live.Next))
	assert.Equal(t, []string{"datasets/2027/"}, rest.Prefixes)

	// With room for more, the continuation comes in one page.
	resp, live, _ = listQuery(t, h, tenantA, "rws", "list-type=2&prefix=datasets/&delimiter=/&continuation-token="+url.QueryEscape(firstOf(t, h)))
	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, []string{"datasets/2027/"}, live.Prefixes)
}

// firstOf is the index's token after the first common prefix of datasets/,
// for a listing with the default max-keys, minted while the object store is
// down.
func firstOf(t *testing.T, h *Handler) string {
	t.Helper()
	q, err := listindex.ParseQuery("bucket", url.Values{"list-type": {"2"}, "prefix": {tenantA + "/datasets/"}, "delimiter": {"/"}, "max-keys": {"1"}}, nil, "")
	require.NoError(t, err)
	answer, err := h.cfg.ListIndex.Answer(q)
	require.NoError(t, err)
	var p listedPage
	require.NoError(t, xml.Unmarshal(answer.Body, &p))
	require.True(t, p.Truncated)
	return p.Next
}

func TestPagingKeysThroughTheIndexHidesThePosition(t *testing.T) {
	h, upstream, store, index := newIndexedProxy(t, time.Second)
	crawl(t, index)
	down(store)

	// rw may not read the private key, so the page that ends on it is
	// empty for rw — and its token must not say which key it ended on.
	query := "list-type=2&prefix=datasets/2026/&max-keys=1&start-after=datasets/2026/a.csv"
	resp, p, body := listQuery(t, h, tenantA, "rw", query)
	require.Equal(t, http.StatusOK, resp.StatusCode, body)
	assert.Empty(t, p.Keys)
	assert.NotContains(t, body, "private")

	query = "list-type=2&prefix=datasets/2026/&max-keys=1"
	_, p, _ = listQuery(t, h, tenantA, "rw", query)
	require.True(t, p.Truncated)
	up(store)
	resp, live, body := listQuery(t, h, tenantA, "rw", query+"&continuation-token="+url.QueryEscape(p.Next))
	require.Equal(t, http.StatusOK, resp.StatusCode, body)
	assert.Empty(t, live.Keys, "the private key is filtered from the live continuation too")
	assert.NotContains(t, body, "StartAfter")
	assert.Equal(t, tenantA+"/datasets/2026/a.csv", upstream.last(t).query.Get("start-after"))
}

func TestATokenIsRefusedOutsideTheListingItContinues(t *testing.T) {
	h, upstream, store, index := newIndexedProxy(t, time.Second)
	crawl(t, index)
	down(store)
	_, p, _ := listQuery(t, h, tenantA, "rws", "list-type=2&prefix=datasets/&max-keys=1")
	require.True(t, p.Truncated)
	token := url.QueryEscape(p.Next)
	up(store)

	before := upstream.count()
	for _, c := range []struct{ tenant, query string }{
		{tenantB, "list-type=2&prefix=datasets/&max-keys=1&continuation-token=" + token},
		{tenantA, "list-type=2&prefix=workspaces/&max-keys=1&continuation-token=" + token},
		{tenantA, "list-type=2&prefix=datasets/&delimiter=/&continuation-token=" + token},
		{tenantA, "list-type=2&prefix=datasets/&continuation-token=lix1.forged"},
	} {
		resp, _, body := listQuery(t, h, c.tenant, "rws", c.query)
		assert.Equal(t, http.StatusBadRequest, resp.StatusCode, c.query)
		assert.Contains(t, body, "InvalidArgument")
	}
	assert.Equal(t, before, upstream.count(), "nothing went upstream")
}

func TestATokenTheObjectStoreMintedIsNotAnsweredFromTheIndex(t *testing.T) {
	h, _, store, index := newIndexedProxy(t, time.Second)
	crawl(t, index)
	_, p, _ := listQuery(t, h, tenantA, "rws", "list-type=2&prefix=datasets/&max-keys=1")
	require.True(t, p.Truncated)
	require.False(t, listindex.IsToken(p.Next))
	down(store)
	resp, _, _ := listQuery(t, h, tenantA, "rws", "list-type=2&prefix=datasets/&max-keys=1&continuation-token="+url.QueryEscape(p.Next))
	assert.Equal(t, http.StatusInternalServerError, resp.StatusCode, "its position is never guessed")
}

func TestConfirmedPutAndDeleteUpdateTheIndexWithoutACrawl(t *testing.T) {
	h, _, store, index := newIndexedProxy(t, time.Second)
	crawl(t, index)

	write := do(t, h, clientRequest{
		method: http.MethodPut, target: "/bucket/datasets/2027/c.csv",
		tenant: tenantA, level: "rw", body: []byte("new object"),
	}).Result()
	require.Equal(t, http.StatusOK, write.StatusCode)
	down(store)
	resp, p, body := listQuery(t, h, tenantA, "rw", "list-type=2&prefix=datasets/2027/")
	require.Equal(t, http.StatusOK, resp.StatusCode, body)
	assert.Equal(t, "INDEX", resp.Header.Get("X-Cache"))
	assert.Equal(t, []string{"datasets/2027/b.csv", "datasets/2027/c.csv"}, p.Keys)
	assert.Contains(t, body, "<Size>10</Size>")
	assert.Contains(t, body, "<StorageClass>STANDARD</StorageClass>")
	assert.Equal(t, uint64(1), index.Stats().Learned)

	deleted := do(t, h, clientRequest{
		method: http.MethodDelete, target: "/bucket/datasets/2027/b.csv",
		tenant: tenantA, level: "rw",
	}).Result()
	require.Equal(t, http.StatusNoContent, deleted.StatusCode)
	resp, p, _ = listQuery(t, h, tenantA, "rw", "list-type=2&prefix=datasets/2027/")
	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, []string{"datasets/2027/c.csv"}, p.Keys)
	assert.Equal(t, uint64(1), index.Stats().Learned)
}

func TestZeroTimeoutUsesAnAvailableIndexWithoutContactingUpstream(t *testing.T) {
	h, upstream, store, index := newIndexedProxy(t, 0)
	const query = "list-type=2&prefix=datasets/2027/"
	resp, _, _ := listQuery(t, h, tenantA, "rw", query)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Empty(t, resp.Header.Get("X-Cache"))
	require.Equal(t, 1, h.ListFallback().Stats().Entries)
	crawl(t, index)
	before := upstream.count()
	resp, p, _ := listQuery(t, h, tenantA, "rw", query)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "INDEX", resp.Header.Get("X-Cache"))
	assert.Equal(t, []string{"datasets/2027/b.csv"}, p.Keys)
	assert.Equal(t, before, upstream.count())

	resp, p, _ = listQuery(t, h, tenantB, "rw", "list-type=2&prefix=datasets/2026/")
	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Empty(t, resp.Header.Get("X-Cache"))
	assert.Equal(t, []string{"datasets/2026/theirs.csv"}, p.Keys)
	assert.Equal(t, before+1, upstream.count())

	down(store)
	resp, _, _ = listQuery(t, h, tenantB, "rw", "list-type=2&prefix=datasets/2026/")
	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "FALLBACK", resp.Header.Get("X-Cache"))
}

func TestAnAmbiguousPutLeavesThePageDirtyEvenInIndexFirstMode(t *testing.T) {
	h, upstream, store, index := newIndexedProxy(t, 0)
	crawl(t, index)
	upstream.mu.Lock()
	upstream.respond = func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			w.Header().Set("ETag", `"unconfirmed"`)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		store.serve(w, r)
	}
	upstream.mu.Unlock()
	require.Equal(t, http.StatusInternalServerError, put(t, h, "/bucket/datasets/2027/c.csv").StatusCode)
	down(store)
	resp, _, _ := listQuery(t, h, tenantA, "rw", "list-type=2&prefix=datasets/2027/")
	assert.Equal(t, http.StatusInternalServerError, resp.StatusCode)
	assert.Empty(t, resp.Header.Get("X-Cache"))
}

func TestIndexLearnsOnDemandWithoutStartingUpstreamScans(t *testing.T) {
	h, upstream, store, index := newIndexedProxy(t, 0)
	require.Zero(t, upstream.count())
	require.False(t, index.Covers("bucket", tenantA+"/datasets/2026/"))

	resp, first, _ := listQuery(t, h, tenantA, "rw", "list-type=2&prefix=datasets/&max-keys=1")
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.True(t, first.Truncated)
	require.False(t, index.Covers("bucket", tenantA+"/datasets/"))

	resp, _, _ = listQuery(t, h, tenantA, "rw", "list-type=2&prefix=datasets/2027/")
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Empty(t, resp.Header.Get("X-Cache"))
	require.True(t, index.Covers("bucket", tenantA+"/datasets/2027/"))
	require.False(t, index.Covers("bucket", tenantA+"/datasets/2026/"))
	before := upstream.count()
	down(store)

	resp, page, _ := listQuery(t, h, tenantA, "rw", "list-type=2&prefix=datasets/2027/&max-keys=10")
	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "INDEX", resp.Header.Get("X-Cache"))
	assert.Equal(t, []string{"datasets/2027/b.csv"}, page.Keys)
	assert.Equal(t, before, upstream.count())
}

func TestABatchDeleteAndACopyKeepTheirPagesFromTheIndex(t *testing.T) {
	h, upstream, store, index := newIndexedProxy(t, time.Second)
	crawl(t, index)
	upstream.mu.Lock()
	upstream.respond = func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(`<DeleteResult><Deleted><Key>` + tenantA + `/datasets/2026/a.csv</Key></Deleted></DeleteResult>`))
			return
		}
		store.serve(w, r)
	}
	upstream.mu.Unlock()
	deleted := do(t, h, clientRequest{
		method: http.MethodPost, target: "/bucket?delete", body: deleteBatchBody("datasets/2026/a.csv"),
		tenant: tenantA, level: "rw",
	}).Result()
	require.Equal(t, http.StatusOK, deleted.StatusCode)
	copied := do(t, h, clientRequest{
		method: http.MethodPut, target: "/bucket/workspaces/w/copy.txt", tenant: tenantA, level: "rw",
		headers: http.Header{"X-Amz-Copy-Source": {"/bucket/workspaces/w/notes.txt"}},
	}).Result()
	require.Equal(t, http.StatusOK, copied.StatusCode)

	down(store)
	for _, prefix := range []string{"datasets/2026/", "workspaces/"} {
		resp, _, _ := listQuery(t, h, tenantA, "rws", "list-type=2&prefix="+prefix)
		assert.Equal(t, http.StatusInternalServerError, resp.StatusCode, prefix)
	}
	resp, _, _ := listQuery(t, h, tenantA, "rws", "list-type=2&prefix=datasets/2027/")
	assert.Equal(t, "INDEX", resp.Header.Get("X-Cache"))
}

func TestPurgingTheFallbackPurgesTheIndex(t *testing.T) {
	h, _, store, index := newIndexedProxy(t, time.Second)
	crawl(t, index)
	require.NoError(t, h.ListFallback().Purge())
	down(store)
	resp, _, _ := listQuery(t, h, tenantA, "rw", "list-type=2&prefix=datasets/2027/")
	assert.Equal(t, http.StatusInternalServerError, resp.StatusCode)
}
