package proxy

import (
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/Kriechi/aws-s3-reverse-proxy/internal/listindex"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/s3"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/sigv4"
	"github.com/stretchr/testify/require"
)

type fixtureIndex struct {
	*listindex.Index
	h *Handler
}

// Seed through the live response path without adding an exact fallback.
func crawl(t *testing.T, index *fixtureIndex) {
	t.Helper()
	h := index.h
	q := url.Values{"list-type": {"2"}, "prefix": {tenantA + "/"}, "fetch-owner": {"true"}, "encoding-type": {"url"}}
	u := url.URL{Scheme: h.cfg.UpstreamScheme, Host: h.cfg.UpstreamEndpoint, Path: "/bucket", RawQuery: q.Encode()}
	req, err := http.NewRequest(http.MethodGet, u.String(), nil)
	require.NoError(t, err)
	req.Header.Set("X-Amz-Content-Sha256", sigv4.EmptyPayloadSHA256)
	require.NoError(t, h.cfg.UpstreamSigner.Sign(req, h.cfg.UpstreamRegion, time.Now()))
	answer := h.fetchObservedListing(req, &requestState{operation: &s3.Operation{Bucket: "bucket"}, maxRewriteSize: h.cfg.Limits.RewriteBody})
	require.NoError(t, answer.err)
	defer answer.resp.Body.Close()
	require.Equal(t, http.StatusOK, answer.resp.StatusCode)
	require.True(t, index.Covers("bucket", tenantA+"/"))
}
