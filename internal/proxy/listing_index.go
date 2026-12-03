package proxy

// The prefix index, seen from the request lifecycle.
//
// The listing fallback in listing.go answers a listing the object store does
// not answer with the object store's last answer to the same listing. The
// index is its second tier: when there is no such answer — a sub-folder
// nobody listed before the outage, the next page of one — a page is built
// from the last complete inventory of the configured scope instead. See
// internal/listindex for what keeps that consistent.
//
// Listings go upstream first unless the timeout is zero and the index can
// answer. What the index adds on the live path is the translation of its
// own continuation tokens. A client
// paging through an answer the index gave holds a token the object store has
// never seen; once the object store is back, the next page is asked of it as
// a start-after at the token's position, and the answer is trimmed to what
// the continuation would have returned. A token the object store minted is
// never touched, and never read as a key.
//
// An index page is an upstream-shaped document. It goes through the same
// rewrite as a live answer — tenant prefix stripped, entries the caller's
// level may not read filtered out — with the policy in force when it is
// served.

import (
	"bytes"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/Kriechi/aws-s3-reverse-proxy/internal/listcache"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/listindex"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/s3"
)

// listingIndexed is the X-Cache value and access-log result of a listing
// answered from the prefix index.
const listingIndexed = "index"

// endResponseListingWrite releases the listing claim before the response is
// sent. Successful PUTs and DELETEs can repair the index immediately, using
// the decoded upload size and the metadata returned by the object store.
func (h *Handler) endResponseListingWrite(st *requestState, status int, header http.Header, size int64) {
	outcome := writeOutcome(status)
	if h.cfg.ListIndex == nil || status < 200 || status >= 300 {
		h.endListingWrite(st.listingWrite, outcome)
		return
	}
	var entry *listindex.Entry
	switch st.operation.Kind {
	case s3.PutObject:
		etag := s3.NormalizeETag(header.Get("ETag"))
		if etag == "" || size < 0 {
			h.endListingWrite(st.listingWrite, outcome)
			return
		}
		modified, err := http.ParseTime(header.Get("Date"))
		if err != nil {
			modified = time.Now().Truncate(time.Second)
		}
		storageClass := header.Get("X-Amz-Storage-Class")
		if storageClass == "" {
			storageClass = "STANDARD"
		}
		entry = &listindex.Entry{
			ETag: etag, Size: size, StorageClass: storageClass,
			LastModified: modified.UTC().Format("2006-01-02T15:04:05.000Z"),
		}
	case s3.DeleteObject:
	default:
		h.endListingWrite(st.listingWrite, outcome)
		return
	}
	stale := st.listingWrite.EndWithConfirmation(listcache.Answered, func(key string) {
		h.cfg.ListIndex.Confirm(key, entry)
	})
	h.listingRefresh.schedule(stale)
}

// openIndexCursor replaces one of the index's continuation tokens in an
// upstream listing query with the position it names, as a start-after the
// object store understands. A token that looks like the index's and does not
// open for this listing is refused: it was minted for another tenant, prefix
// or delimiter, or not by this deployment at all.
func (h *Handler) openIndexCursor(u *url.URL, st *requestState) error {
	if h.cfg.ListIndex == nil || st.operation.Kind != s3.ListObjects {
		return nil
	}
	q := u.Query()
	token := q.Get("continuation-token")
	if !listindex.IsToken(token) {
		return nil
	}
	cursor, err := h.cfg.ListIndex.OpenToken(token, st.operation.Bucket, q.Get("prefix"), q.Get("delimiter"))
	if err != nil {
		return err
	}
	q.Del("continuation-token")
	q.Set("start-after", cursor.After)
	u.RawQuery = q.Encode()
	st.indexCursor, st.indexToken = &cursor, token
	return nil
}

// indexCovers reports whether the index could answer this listing, should
// the object store not.
func (h *Handler) indexCovers(req *http.Request, st *requestState) bool {
	if h.cfg.ListIndex == nil {
		return false
	}
	return h.cfg.ListIndex.Covers(st.operation.Bucket, req.URL.Query().Get("prefix"))
}

// answerFromIndex builds the page this listing asks for from the index, or
// returns nil — with the reason, for the log — when it will not.
func (h *Handler) answerFromIndex(req *http.Request, st *requestState) (*http.Response, error) {
	if h.cfg.ListIndex == nil {
		return nil, listindex.ErrNotCovered
	}
	query := req.URL.Query()
	query.Del("x-id")
	q, err := listindex.ParseQuery(st.operation.Bucket, query, st.indexCursor, st.indexToken)
	if err != nil {
		return nil, err
	}
	answer, err := h.cfg.ListIndex.Answer(q)
	if err != nil {
		return nil, err
	}
	st.cacheResult = listingIndexed
	return servedListing(req, http.Header{"Content-Type": {"application/xml"}}, answer.Body, answer.Age), nil
}

// servedListing is a listing this proxy answered itself, from memory.
func servedListing(req *http.Request, header http.Header, body []byte, age time.Duration) *http.Response {
	// How old the answer is, in the standard header for it. Date is left to
	// the server, so it says when this response was sent.
	header.Set("Age", strconv.FormatInt(int64(age/time.Second), 10))
	return &http.Response{
		Status:        "200 OK",
		StatusCode:    http.StatusOK,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        header,
		Body:          io.NopCloser(bytes.NewReader(body)),
		ContentLength: int64(len(body)),
		Request:       req,
	}
}

// fetchObservedListing adds a complete live listing to the prefix index
// before tenant rewriting. The request itself supplies all inventory data.
func (h *Handler) fetchObservedListing(req *http.Request, st *requestState) listingAnswer {
	observation := h.cfg.ListIndex.Observe(st.operation.Bucket, req.URL.Query())
	answer := h.fetchListing(req, st.maxRewriteSize)
	if observation == nil {
		return answer
	}
	if answer.err != nil {
		observation.Complete(0, nil)
		return answer
	}
	if answer.resp.StatusCode != http.StatusOK {
		observation.Complete(answer.resp.StatusCode, nil)
		return answer
	}
	body, err := s3.DecodeContentEncoding(answer.body, answer.resp.Header.Get("Content-Encoding"), st.maxRewriteSize)
	if err != nil {
		body = nil
	}
	observation.Complete(answer.resp.StatusCode, body)
	return answer
}
