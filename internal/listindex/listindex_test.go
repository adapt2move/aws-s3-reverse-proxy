package listindex

import (
	"context"
	"encoding/xml"
	"errors"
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
)

// store is an object store that answers ListObjectsV2 the way S3 does, a few
// keys per page, with tokens of its own.
type store struct {
	mu       sync.Mutex
	bucket   string
	keys     map[string]int64
	pageSize int
	// fail answers the page with this number (1-based) with failStatus, or
	// with an error when failStatus is 0.
	failPage   int
	failStatus int
	// tamper rewrites a page body before it is returned.
	tamper func(page int, body string) string
	// during runs while a page is being answered.
	during func(page int)
	pages  int
}

func newStore(keys ...string) *store {
	s := &store{bucket: "bucket", keys: map[string]int64{}, pageSize: 2}
	for _, k := range keys {
		s.keys[k] = int64(len(k))
	}
	return s
}

func (s *store) fetch(ctx context.Context, bucket string, q url.Values) (int, []byte, error) {
	s.mu.Lock()
	s.pages++
	page := s.pages
	during, tamper := s.during, s.tamper
	failPage, failStatus := s.failPage, s.failStatus
	var keys []string
	for k := range s.keys {
		if strings.HasPrefix(k, q.Get("prefix")) {
			keys = append(keys, k)
		}
	}
	sizes := map[string]int64{}
	for k, v := range s.keys {
		sizes[k] = v
	}
	s.mu.Unlock()
	if during != nil {
		during(page)
	}
	if page == failPage {
		if failStatus == 0 {
			return 0, nil, errors.New("connection refused")
		}
		return failStatus, []byte(`<Error><Code>X</Code></Error>`), nil
	}
	sort.Strings(keys)
	after := ""
	if tok := q.Get("continuation-token"); tok != "" {
		after = strings.TrimPrefix(tok, "opaque:")
	}
	var b strings.Builder
	fmt.Fprintf(&b, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>%s</Name><Prefix>%s</Prefix><EncodingType>url</EncodingType>`,
		bucket, url.QueryEscape(q.Get("prefix")))
	n := 0
	last := ""
	truncated := false
	for _, k := range keys {
		if k <= after {
			continue
		}
		if n == s.pageSize {
			truncated = true
			break
		}
		fmt.Fprintf(&b, `<Contents><Key>%s</Key><LastModified>2026-01-02T03:04:05.000Z</LastModified><ETag>&#34;e-%d&#34;</ETag><Size>%d</Size><Owner><ID>owner</ID><DisplayName>o</DisplayName></Owner><StorageClass>STANDARD</StorageClass></Contents>`,
			url.QueryEscape(k), sizes[k], sizes[k])
		last = k
		n++
	}
	fmt.Fprintf(&b, `<IsTruncated>%t</IsTruncated>`, truncated)
	if truncated {
		fmt.Fprintf(&b, `<NextContinuationToken>opaque:%s</NextContinuationToken>`, last)
	}
	b.WriteString(`</ListBucketResult>`)
	body := b.String()
	if tamper != nil {
		body = tamper(page, body)
	}
	return http.StatusOK, []byte(body), nil
}

type clock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func newIndex(t *testing.T, s *store, tweaks ...func(*Options)) (*testIndex, *clock) {
	t.Helper()
	c := &clock{now: time.Unix(1_800_000_000, 0)}
	opts := Options{
		Scopes:       []Scope{{Bucket: "bucket", Prefix: "acme/"}},
		MaxBytes:     1 << 20,
		MaxAge:       time.Hour,
		CursorSecret: []byte("pepper"),
		Now:          c.Now,
	}
	for _, tweak := range tweaks {
		tweak(&opts)
	}
	x, err := New(opts)
	require.NoError(t, err)
	return &testIndex{Index: x, fetch: s.fetch, scanTimeout: time.Minute}, c
}

// page is a parsed answer.
type page struct {
	Prefix      string   `xml:"Prefix"`
	KeyCount    int      `xml:"KeyCount"`
	IsTruncated bool     `xml:"IsTruncated"`
	Next        string   `xml:"NextContinuationToken"`
	Token       string   `xml:"ContinuationToken"`
	StartAfter  string   `xml:"StartAfter"`
	Keys        []string `xml:"Contents>Key"`
	Owners      []string `xml:"Contents>Owner>ID"`
	Prefixes    []string `xml:"CommonPrefixes>Prefix"`
}

func ask(t *testing.T, x *testIndex, raw string, cursor *Cursor, token string) (page, error) {
	t.Helper()
	q, err := url.ParseQuery(raw)
	require.NoError(t, err)
	query, err := ParseQuery("bucket", q, cursor, token)
	if err != nil {
		return page{}, err
	}
	answer, err := x.Answer(query)
	if err != nil {
		return page{}, err
	}
	var p page
	require.NoError(t, xml.Unmarshal(answer.Body, &p), string(answer.Body))
	return p, nil
}

// walk pages through a listing the way a client does, and returns every
// entry it was given, keys and common prefixes alike.
func walk(t *testing.T, x *testIndex, raw string) []string {
	t.Helper()
	q, err := url.ParseQuery(raw)
	require.NoError(t, err)
	var out []string
	var cursor *Cursor
	token := ""
	for i := 0; i < 100; i++ {
		p, err := ask(t, x, raw, cursor, token)
		require.NoError(t, err)
		assert.Equal(t, token, p.Token, "the token a page continues from is echoed")
		out = append(out, p.Keys...)
		out = append(out, p.Prefixes...)
		assert.Equal(t, len(p.Keys)+len(p.Prefixes), p.KeyCount)
		if !p.IsTruncated {
			assert.Empty(t, p.Next)
			return out
		}
		require.True(t, IsToken(p.Next))
		c, err := x.OpenToken(p.Next, "bucket", q.Get("prefix"), q.Get("delimiter"))
		require.NoError(t, err)
		cursor, token = &c, p.Next
	}
	t.Fatal("the listing never ended")
	return nil
}

var tree = []string{
	"acme/a.csv",
	"acme/data/2026/01.csv",
	"acme/data/2026/02.csv",
	"acme/data/2027/01.csv",
	"acme/data/readme",
	"acme/new/x",
	"acme/z.csv",
	"other/secret.csv",
}

func TestAMultiPageCrawlIsPublishedWhole(t *testing.T) {
	s := newStore(tree...)
	x, _ := newIndex(t, s)
	require.NoError(t, x.Crawl(context.Background()))
	assert.Equal(t, 4, s.pages, "seven keys at two a page, plus none from the other tenant")

	got := walk(t, x, "list-type=2&prefix=acme/&max-keys=1")
	assert.Equal(t, tree[:7], got)
	st := x.Stats()
	assert.Equal(t, 1, st.Generations)
	assert.Equal(t, 7, st.Entries)
}

func TestNothingIsAnsweredBeforeTheFirstCrawl(t *testing.T) {
	x, _ := newIndex(t, newStore(tree...))
	_, err := ask(t, x, "list-type=2&prefix=acme/", nil, "")
	assert.ErrorIs(t, err, ErrNotCovered)
	assert.False(t, x.Covers("bucket", "acme/"))
}

func TestACompleteObservedPrefixExpiresWithoutUpstreamWork(t *testing.T) {
	x, clock := newIndex(t, newStore())
	q := url.Values{"list-type": {"2"}, "prefix": {"acme/team/"}}
	const body = `<ListBucketResult><Name>bucket</Name><Prefix>acme/team/</Prefix><IsTruncated>false</IsTruncated></ListBucketResult>`
	o := x.Observe("bucket", q)
	require.NotNil(t, o)
	o.Complete(http.StatusOK, []byte(body))
	require.True(t, x.Covers("bucket", "acme/team/2027/"))
	require.False(t, x.Covers("bucket", "acme/"))

	x.Claimed([]string{"bucket/acme/team/key"})
	x.Confirm("bucket/acme/team/key", &Entry{ETag: "etag"})
	assert.True(t, x.Covers("bucket", "acme/team/"))
	clock.advance(time.Hour)
	assert.False(t, x.Covers("bucket", "acme/team/"))
	assert.Equal(t, uint64(1), x.Stats().Learned)
}

func TestARefusedObservedPrefixDropsOverlappingCoverage(t *testing.T) {
	x, _ := newIndex(t, newStore())
	parent := url.Values{"list-type": {"2"}, "prefix": {"acme/"}}
	parentBody := []byte(`<ListBucketResult><Name>bucket</Name><Prefix>acme/</Prefix><IsTruncated>false</IsTruncated></ListBucketResult>`)
	x.Observe("bucket", parent).Complete(http.StatusOK, parentBody)
	require.True(t, x.Covers("bucket", "acme/team/"))

	child := url.Values{"list-type": {"2"}, "prefix": {"acme/team/"}}
	x.Observe("bucket", child).Complete(http.StatusForbidden, nil)
	x.Observe("bucket", parent).Complete(http.StatusOK, parentBody)
	assert.False(t, x.Covers("bucket", "acme/team/"))
	x.Observe("bucket", child).Complete(http.StatusOK, []byte(`<ListBucketResult><Name>bucket</Name><Prefix>acme/team/</Prefix><IsTruncated>false</IsTruncated></ListBucketResult>`))
	assert.True(t, x.Covers("bucket", "acme/team/"))
}

func TestAnOverlappedRefusalStillInvalidatesAnOlderInventory(t *testing.T) {
	q := url.Values{"list-type": {"2"}, "prefix": {"acme/team/"}}
	body := []byte(`<ListBucketResult><Name>bucket</Name><Prefix>acme/team/</Prefix><IsTruncated>false</IsTruncated></ListBucketResult>`)
	for _, status := range []int{http.StatusOK, http.StatusBadGateway} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			x, _ := newIndex(t, newStore())
			x.Observe("bucket", q).Complete(http.StatusOK, body)
			old := x.Observe("bucket", q)
			newer := x.Observe("bucket", q)
			newer.Complete(status, body)
			old.Complete(http.StatusForbidden, nil)
			assert.Equal(t, status == http.StatusOK, x.Covers("bucket", q.Get("prefix")))
		})
	}
}

func TestAnOverlappedRefusalAllowsANewerSuccessToRestoreCoverage(t *testing.T) {
	x, _ := newIndex(t, newStore())
	q := url.Values{"list-type": {"2"}, "prefix": {"acme/team/"}}
	old := x.Observe("bucket", q)
	newer := x.Observe("bucket", q)
	old.Complete(http.StatusForbidden, nil)
	newer.Complete(http.StatusOK, []byte(`<ListBucketResult><Name>bucket</Name><Prefix>acme/team/</Prefix><IsTruncated>false</IsTruncated></ListBucketResult>`))
	assert.True(t, x.Covers("bucket", q.Get("prefix")))
}

func TestANewerParentInventoryCanAnswerADirtyChildPrefix(t *testing.T) {
	x, _ := newIndex(t, newStore())
	child := url.Values{"list-type": {"2"}, "prefix": {"acme/team/"}}
	x.Observe("bucket", child).Complete(http.StatusOK, []byte(`<ListBucketResult><Name>bucket</Name><Prefix>acme/team/</Prefix><IsTruncated>false</IsTruncated></ListBucketResult>`))
	key := []string{"bucket/acme/team/key"}
	x.Claimed(key)
	x.Released(key)
	_, err := ask(t, x, "list-type=2&prefix=acme/team/", nil, "")
	require.ErrorIs(t, err, ErrDirty)

	parent := url.Values{"list-type": {"2"}, "prefix": {"acme/"}}
	x.Observe("bucket", parent).Complete(http.StatusOK, []byte(`<ListBucketResult><Name>bucket</Name><Prefix>acme/</Prefix><IsTruncated>false</IsTruncated><Contents><Key>acme/team/key</Key><Size>5</Size></Contents></ListBucketResult>`))
	p, err := ask(t, x, "list-type=2&prefix=acme/team/", nil, "")
	require.NoError(t, err)
	assert.Equal(t, []string{"acme/team/key"}, p.Keys)
}

func TestAListingOutsideTheScopeIsNotAnswered(t *testing.T) {
	x, _ := newIndex(t, newStore(tree...))
	require.NoError(t, x.Crawl(context.Background()))
	for _, raw := range []string{"list-type=2&prefix=other/", "list-type=2&prefix=", "list-type=2&prefix=acm"} {
		_, err := ask(t, x, raw, nil, "")
		assert.ErrorIs(t, err, ErrNotCovered, raw)
	}
	assert.True(t, x.Covers("bucket", "acme/data/"))
	assert.False(t, x.Covers("other-bucket", "acme/"))
}

func TestACrawlThatFailsHalfwayPublishesNothingAndKeepsThePreviousOne(t *testing.T) {
	s := newStore(tree...)
	x, _ := newIndex(t, s)
	require.NoError(t, x.Crawl(context.Background()))

	s.mu.Lock()
	s.keys["acme/b.csv"] = 1
	s.pages, s.failPage = 0, 2
	s.mu.Unlock()
	require.Error(t, x.Crawl(context.Background()))

	got := walk(t, x, "list-type=2&prefix=acme/")
	assert.NotContains(t, got, "acme/b.csv", "half an inventory is never published")
	assert.Len(t, got, 7, "the previous one is still in use")
	assert.Equal(t, uint64(1), x.crawlFailures)
}

func TestACrawlTheObjectStoreRefusesDropsTheInventory(t *testing.T) {
	s := newStore(tree...)
	x, _ := newIndex(t, s)
	require.NoError(t, x.Crawl(context.Background()))

	for _, status := range []int{http.StatusInternalServerError, http.StatusServiceUnavailable, http.StatusTooManyRequests} {
		s.mu.Lock()
		s.pages, s.failPage, s.failStatus = 0, 1, status
		s.mu.Unlock()
		require.Error(t, x.Crawl(context.Background()))
		assert.True(t, x.Covers("bucket", "acme/"), "a failure (%d) says nothing about the inventory", status)
	}

	s.mu.Lock()
	s.pages, s.failPage, s.failStatus = 0, 1, http.StatusForbidden
	s.mu.Unlock()
	require.Error(t, x.Crawl(context.Background()))
	assert.False(t, x.Covers("bucket", "acme/"), "a refusal does: the object store no longer agrees with it")
}

func TestAMalformedCrawlIsNotPublished(t *testing.T) {
	cases := map[string]func(int, string) string{
		"out of order": func(page int, body string) string {
			if page == 2 {
				return strings.Replace(body, "acme%2Fdata%2F2027%2F01.csv", "acme%2F0", 1)
			}
			return body
		},
		"outside the scope": func(page int, body string) string {
			return strings.Replace(body, "acme%2Fa.csv", "other%2Fa.csv", 1)
		},
		"another bucket": func(page int, body string) string {
			return strings.Replace(body, "<Name>bucket</Name>", "<Name>elsewhere</Name>", 1)
		},
		"keys not encoded": func(page int, body string) string {
			return strings.Replace(body, "<EncodingType>url</EncodingType>", "", 1)
		},
		"truncated without a token": func(page int, body string) string {
			return strings.Replace(body, "<NextContinuationToken>", "<Ignored>", 1)
		},
		"rolled up": func(page int, body string) string {
			return strings.Replace(body, "</ListBucketResult>", "<CommonPrefixes><Prefix>acme%2Fx%2F</Prefix></CommonPrefixes></ListBucketResult>", 1)
		},
		"unreadable": func(page int, body string) string { return body[:len(body)/2] },
	}
	for name, tamper := range cases {
		t.Run(name, func(t *testing.T) {
			s := newStore(tree...)
			s.tamper = tamper
			x, _ := newIndex(t, s)
			require.Error(t, x.Crawl(context.Background()))
			assert.False(t, x.Covers("bucket", "acme/"))
		})
	}
}

func TestAnEmptyScopeIsAnInventoryToo(t *testing.T) {
	x, _ := newIndex(t, newStore("other/x"))
	require.NoError(t, x.Crawl(context.Background()))
	p, err := ask(t, x, "list-type=2&prefix=acme/new/&delimiter=/", nil, "")
	require.NoError(t, err)
	assert.Empty(t, p.Keys)
	assert.False(t, p.IsTruncated)
}

func TestAnInventoryOverTheMemoryLimitIsNotPublished(t *testing.T) {
	s := newStore(tree...)
	x, _ := newIndex(t, s, func(o *Options) { o.MaxBytes = 300 })
	err := x.Crawl(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "memory")
	assert.False(t, x.Covers("bucket", "acme/"))
}

func TestAnInventoryIsNotUsedPastMaxAgeCountedFromItsStart(t *testing.T) {
	s := newStore(tree...)
	x, c := newIndex(t, s)
	s.during = func(int) { c.advance(10 * time.Minute) } // a slow crawl
	require.NoError(t, x.Crawl(context.Background()))

	q, _ := ParseQuery("bucket", url.Values{"list-type": {"2"}, "prefix": {"acme/"}}, nil, "")
	answer, err := x.Answer(q)
	require.NoError(t, err)
	assert.Equal(t, 40*time.Minute, answer.Age, "as old as the moment the crawl began")

	c.advance(21 * time.Minute)
	_, err = x.Answer(q)
	assert.ErrorIs(t, err, ErrNotCovered)
}

func TestDelimiterRollsUpCommonPrefixesAcrossPages(t *testing.T) {
	x, _ := newIndex(t, newStore(tree...))
	require.NoError(t, x.Crawl(context.Background()))

	assert.Equal(t, []string{"acme/a.csv", "acme/z.csv", "acme/data/", "acme/new/"},
		walk(t, x, "list-type=2&prefix=acme/&delimiter=/"))
	assert.Equal(t, []string{"acme/a.csv", "acme/data/", "acme/new/", "acme/z.csv"},
		walkOrdered(t, x, "list-type=2&prefix=acme/&delimiter=/&max-keys=1"),
		"one at a time, a common prefix is skipped whole")
	assert.Equal(t, []string{"acme/data/readme", "acme/data/2026/", "acme/data/2027/"},
		walk(t, x, "list-type=2&prefix=acme/data/&delimiter=/"),
		"a sub-folder nobody listed before is answered too")
	assert.Equal(t, []string{"acme/data/2026/01.csv", "acme/data/2026/02.csv"},
		walk(t, x, "list-type=2&prefix=acme/data/2026/&max-keys=1"))
}

// walkOrdered is walk for pages of one entry, where the order across pages
// is the order of the listing.
func walkOrdered(t *testing.T, x *testIndex, raw string) []string { return walk(t, x, raw) }

func TestStartAfterAndMaxKeys(t *testing.T) {
	x, _ := newIndex(t, newStore(tree...))
	require.NoError(t, x.Crawl(context.Background()))

	p, err := ask(t, x, "list-type=2&prefix=acme/&start-after=acme/data/2026/02.csv&max-keys=2", nil, "")
	require.NoError(t, err)
	assert.Equal(t, []string{"acme/data/2027/01.csv", "acme/data/readme"}, p.Keys)
	assert.True(t, p.IsTruncated)
	assert.Equal(t, "acme/data/2026/02.csv", p.StartAfter)

	p, err = ask(t, x, "list-type=2&prefix=acme/&max-keys=0", nil, "")
	require.NoError(t, err)
	assert.Empty(t, p.Keys)
	assert.False(t, p.IsTruncated)

	p, err = ask(t, x, "list-type=2&prefix=acme/&max-keys=5000", nil, "")
	require.NoError(t, err)
	assert.Len(t, p.Keys, 7, "more than a page holds is capped, not refused")
}

func TestStartAfterSkipsCommonPrefixesBeforeTheRequestedPosition(t *testing.T) {
	x, _ := newIndex(t, newStore("acme/a/1", "acme/a/3", "acme/b"))
	require.NoError(t, x.Crawl(context.Background()))

	p, err := ask(t, x, "list-type=2&prefix=acme/&delimiter=/&start-after=acme/a/2&max-keys=1", nil, "")
	require.NoError(t, err)
	assert.Equal(t, []string{"acme/b"}, p.Keys)
	assert.Empty(t, p.Prefixes)
	assert.Equal(t, 1, p.KeyCount)
	assert.False(t, p.IsTruncated)
}

func TestUnsupportedListingsAreNotAnswered(t *testing.T) {
	x, _ := newIndex(t, newStore(tree...))
	require.NoError(t, x.Crawl(context.Background()))
	for _, raw := range []string{
		"prefix=acme/", // ListObjects v1
		"list-type=2&prefix=acme/&continuation-token=opaque", // the object store's token
		"list-type=2&prefix=acme/&max-keys=-1",
		"list-type=2&prefix=acme/&encoding-type=base64",
	} {
		_, err := ask(t, x, raw, nil, "")
		assert.ErrorIs(t, err, ErrUnsupported, raw)
	}
}

func TestURLEncodingAndOwner(t *testing.T) {
	x, _ := newIndex(t, newStore("acme/with space+plus&amp.csv"))
	require.NoError(t, x.Crawl(context.Background()))
	q, _ := ParseQuery("bucket", url.Values{"list-type": {"2"}, "prefix": {"acme/"}, "encoding-type": {"url"}, "fetch-owner": {"true"}}, nil, "")
	answer, err := x.Answer(q)
	require.NoError(t, err)
	body := string(answer.Body)
	assert.Contains(t, body, "<Key>acme%2Fwith%20space%2Bplus%26amp.csv</Key>")
	assert.Contains(t, body, "<EncodingType>url</EncodingType>")
	assert.Contains(t, body, "<Owner><ID>owner</ID>")
	assert.Contains(t, body, "<ETag>&#34;e-")

	q.FetchOwner, q.EncodeURL = false, false
	answer, err = x.Answer(q)
	require.NoError(t, err)
	assert.NotContains(t, string(answer.Body), "<Owner>")
	assert.Contains(t, string(answer.Body), "<Key>acme/with space+plus&amp;amp.csv</Key>")
}

func TestATokenOnlyOpensForTheListingItContinues(t *testing.T) {
	x, _ := newIndex(t, newStore(tree...), func(o *Options) {
		o.Scopes = []Scope{{Bucket: "bucket", Prefix: ""}}
	})
	require.NoError(t, x.Crawl(context.Background()))
	p, err := ask(t, x, "list-type=2&prefix=acme/&max-keys=1", nil, "")
	require.NoError(t, err)
	require.True(t, p.IsTruncated)

	_, err = x.OpenToken(p.Next, "bucket", "acme/", "")
	require.NoError(t, err)
	for name, args := range map[string][3]string{
		"another tenant":    {"bucket", "other/", ""},
		"another prefix":    {"bucket", "acme/data/", ""},
		"another delimiter": {"bucket", "acme/", "/"},
		"another bucket":    {"elsewhere", "acme/", ""},
	} {
		_, err := x.OpenToken(p.Next, args[0], args[1], args[2])
		assert.ErrorIs(t, err, ErrBadToken, name)
	}
	_, err = x.OpenToken(p.Next[:len(p.Next)-2]+"AA", "bucket", "acme/", "")
	assert.ErrorIs(t, err, ErrBadToken, "tampered")

	// Another replica that shares the secret reads it; one that does not,
	// does not.
	twin, _ := newIndex(t, newStore())
	_, err = twin.OpenToken(p.Next, "bucket", "acme/", "")
	assert.NoError(t, err)
	stranger, _ := newIndex(t, newStore(), func(o *Options) { o.CursorSecret = []byte("other") })
	_, err = stranger.OpenToken(p.Next, "bucket", "acme/", "")
	assert.ErrorIs(t, err, ErrBadToken)
	assert.NotContains(t, p.Next, "acme", "the position is sealed")
}

func TestAWriteMakesThePagesThatCoverItDirty(t *testing.T) {
	x, _ := newIndex(t, newStore(tree...))
	require.NoError(t, x.Crawl(context.Background()))

	x.Claimed([]string{"bucket/acme/data/2026/03.csv"})
	_, err := ask(t, x, "list-type=2&prefix=acme/data/2026/", nil, "")
	assert.ErrorIs(t, err, ErrDirty, "the write is in flight")
	_, err = ask(t, x, "list-type=2&prefix=acme/&delimiter=/", nil, "")
	assert.ErrorIs(t, err, ErrDirty, "the prefix it rolls up into may appear or vanish")

	p, err := ask(t, x, "list-type=2&prefix=acme/data/2027/", nil, "")
	require.NoError(t, err, "another prefix is unaffected")
	assert.Len(t, p.Keys, 1)
	p, err = ask(t, x, "list-type=2&prefix=acme/&max-keys=1", nil, "")
	require.NoError(t, err, "so is a page that ends before the key")
	assert.Equal(t, []string{"acme/a.csv"}, p.Keys)
	_, err = ask(t, x, "list-type=2&prefix=acme/&start-after=acme/data/2026/03.csv", nil, "")
	assert.NoError(t, err, "and one that begins after it")

	x.Released([]string{"bucket/acme/data/2026/03.csv"})
	_, err = ask(t, x, "list-type=2&prefix=acme/data/2026/", nil, "")
	assert.ErrorIs(t, err, ErrDirty, "an ended write stays dirty until a crawl after it")

	require.NoError(t, x.Crawl(context.Background()))
	_, err = ask(t, x, "list-type=2&prefix=acme/data/2026/", nil, "")
	assert.NoError(t, err)
	assert.Zero(t, x.Stats().DirtyKeys, "and the mark is gone")
}

func TestAWriteDuringACrawlStaysDirtyAfterIt(t *testing.T) {
	s := newStore(tree...)
	x, _ := newIndex(t, s)
	require.NoError(t, x.Crawl(context.Background()))

	key := []string{"bucket/acme/a.csv"}
	s.during = func(page int) {
		if page == 6 { // the second page of the second crawl
			x.Claimed(key)
			x.Released(key)
		}
	}
	require.NoError(t, x.Crawl(context.Background()))
	_, err := ask(t, x, "list-type=2&prefix=acme/", nil, "")
	assert.ErrorIs(t, err, ErrDirty, "the new generation may or may not have seen it")

	s.during = nil
	require.NoError(t, x.Crawl(context.Background()))
	_, err = ask(t, x, "list-type=2&prefix=acme/", nil, "")
	assert.NoError(t, err)
}

func TestAnOverlappingCrawlKeepsConfirmedChanges(t *testing.T) {
	s := newStore("acme/a", "acme/b")
	x, _ := newIndex(t, s)
	ctx := context.Background()
	require.NoError(t, x.Crawl(ctx))
	s.during = func(page int) {
		if page != 2 {
			return
		}
		x.Claimed([]string{"bucket/acme/a", "bucket/acme/c"})
		x.Confirm("bucket/acme/a", nil)
		x.Confirm("bucket/acme/c", &Entry{ETag: `"new"`, Size: 10})
	}
	require.NoError(t, x.Crawl(ctx))
	p, err := ask(t, x, "list-type=2&prefix=acme/", nil, "")
	require.NoError(t, err)
	assert.Equal(t, []string{"acme/b", "acme/c"}, p.Keys)
	assert.Zero(t, x.Stats().DirtyKeys)
	_, err = ask(t, x, "list-type=2&prefix=acme/&fetch-owner=true", nil, "")
	assert.ErrorIs(t, err, ErrUnsupported)
}

func TestContestedWritesStayDirtyRegardlessOfCompletionOrder(t *testing.T) {
	x, _ := newIndex(t, newStore("acme/a"))
	require.NoError(t, x.Crawl(context.Background()))
	const key = "bucket/acme/a"
	x.Claimed([]string{key})
	x.Claimed([]string{key})
	x.Confirm(key, nil)
	x.Confirm(key, &Entry{ETag: `"new"`, Size: 10})
	_, err := ask(t, x, "list-type=2&prefix=acme/", nil, "")
	assert.ErrorIs(t, err, ErrDirty)
}

func TestAWriteStillInFlightIsNeverCleared(t *testing.T) {
	x, _ := newIndex(t, newStore(tree...))
	key := []string{"bucket/acme/a.csv"}
	x.Claimed(key)
	require.NoError(t, x.Crawl(context.Background()))
	require.NoError(t, x.Crawl(context.Background()))
	_, err := ask(t, x, "list-type=2&prefix=acme/", nil, "")
	assert.ErrorIs(t, err, ErrDirty, "an unresolved write is held for as long as the fallback holds it")
	x.Released(key)
	require.NoError(t, x.Crawl(context.Background()))
	_, err = ask(t, x, "list-type=2&prefix=acme/", nil, "")
	assert.NoError(t, err)
}

func TestAFailedCrawlDoesNotClearAMark(t *testing.T) {
	s := newStore(tree...)
	x, _ := newIndex(t, s)
	require.NoError(t, x.Crawl(context.Background()))
	x.Claimed([]string{"bucket/acme/a.csv"})
	x.Released([]string{"bucket/acme/a.csv"})

	s.mu.Lock()
	s.pages, s.failPage = 0, 3
	s.mu.Unlock()
	require.Error(t, x.Crawl(context.Background()))
	_, err := ask(t, x, "list-type=2&prefix=acme/", nil, "")
	assert.ErrorIs(t, err, ErrDirty, "the old generation is still from before the write")
}

func TestWritesOutsideEveryScopeAreNotTracked(t *testing.T) {
	x, _ := newIndex(t, newStore(tree...))
	x.Claimed([]string{"bucket/other/x", "elsewhere/acme/x"})
	assert.Zero(t, x.Stats().DirtyKeys)
}

func TestTooManyDirtyKeysRefuseTheScopeUntilTheNextCrawl(t *testing.T) {
	x, _ := newIndex(t, newStore(tree...), func(o *Options) { o.MaxDirtyKeys = 2 })
	require.NoError(t, x.Crawl(context.Background()))
	for i := range 3 {
		key := []string{"bucket/acme/zz/" + strconv.Itoa(i)}
		x.Claimed(key)
		x.Released(key)
	}
	assert.LessOrEqual(t, x.Stats().DirtyKeys, 2)
	_, err := ask(t, x, "list-type=2&prefix=acme/data/", nil, "")
	assert.ErrorIs(t, err, ErrDirty, "folded marks refuse the whole scope")
	require.NoError(t, x.Crawl(context.Background()))
	_, err = ask(t, x, "list-type=2&prefix=acme/data/", nil, "")
	assert.NoError(t, err)
}

func TestPurgeForgetsTheInventoryAndACrawlInProgress(t *testing.T) {
	s := newStore(tree...)
	x, _ := newIndex(t, s)
	require.NoError(t, x.Crawl(context.Background()))
	x.Purged()
	assert.False(t, x.Covers("bucket", "acme/"))

	s.during = func(page int) {
		if page == 6 {
			x.Purged()
		}
	}
	require.NoError(t, x.Crawl(context.Background()))
	assert.False(t, x.Covers("bucket", "acme/"), "a crawl that began before the purge does not publish after it")
}

func TestContinueFromCursorTrimsALiveAnswer(t *testing.T) {
	live := `<ListBucketResult><Name>bucket</Name><Prefix>acme%2F</Prefix><EncodingType>url</EncodingType><IsTruncated>false</IsTruncated>` +
		`<StartAfter>acme%2Fdata%2F</StartAfter><Contents><Key>acme%2Fz.csv</Key></Contents>` +
		`<CommonPrefixes><Prefix>acme%2Fdata%2F</Prefix></CommonPrefixes><CommonPrefixes><Prefix>acme%2Fnew%2F</Prefix></CommonPrefixes></ListBucketResult>`
	out := string(ContinueFromCursor([]byte(live), Cursor{After: "acme/data/", Prefix: true}, "lix1.tok"))
	assert.NotContains(t, out, "StartAfter")
	assert.NotContains(t, out, "acme%2Fdata%2F")
	assert.Contains(t, out, "<Prefix>acme%2Fnew%2F</Prefix>")
	assert.Contains(t, out, "<IsTruncated>false</IsTruncated><ContinuationToken>lix1.tok</ContinuationToken>")

	out = string(ContinueFromCursor([]byte(live), Cursor{After: "acme/data/"}, "lix1.tok"))
	assert.Contains(t, out, "<Prefix>acme%2Fdata%2F</Prefix>", "after a key, nothing is dropped but the echo")
}

func TestParseScope(t *testing.T) {
	s, err := ParseScope("bucket/tenant/")
	require.NoError(t, err)
	assert.Equal(t, Scope{Bucket: "bucket", Prefix: "tenant/"}, s)
	s, err = ParseScope("bucket")
	require.NoError(t, err)
	assert.Equal(t, Scope{Bucket: "bucket"}, s)
	_, err = ParseScope("/tenant/")
	assert.Error(t, err)
}
