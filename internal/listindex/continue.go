package listindex

import (
	"bytes"
	"html"
	"net/url"
	"regexp"
)

var (
	startAfterRegexp     = regexp.MustCompile(`<StartAfter>[^<]*</StartAfter>`)
	commonPrefixesRegexp = regexp.MustCompile(`<CommonPrefixes>[\s\S]*?</CommonPrefixes>`)
	prefixValueRegexp    = regexp.MustCompile(`<Prefix>([^<]*)</Prefix>`)
	encodingURLRegexp    = regexp.MustCompile(`<EncodingType>url</EncodingType>`)
	isTruncatedRegexp    = regexp.MustCompile(`</IsTruncated>`)
)

// ContinueFromCursor trims an object store's answer to a listing continued
// from an index token, which the proxy asked of it as a start-after at the
// token's position, into the answer the continuation stands for:
//
//   - The StartAfter the object store echoes is dropped. It is the token's
//     position, which may be a key the caller's policy hides.
//   - When the position is a common prefix, the object store lists that
//     prefix again first — its keys sort after it — and the page that ended
//     on it already did. It is dropped.
//   - The token is echoed as ContinuationToken, as it would have been.
//
// A page the index answered itself passes through unchanged.
func ContinueFromCursor(body []byte, cur Cursor, token string) []byte {
	body = startAfterRegexp.ReplaceAll(body, nil)
	if cur.Prefix {
		encoded := encodingURLRegexp.Match(body)
		dropped := false
		body = commonPrefixesRegexp.ReplaceAllFunc(body, func(block []byte) []byte {
			if dropped {
				return block
			}
			m := prefixValueRegexp.FindSubmatch(block)
			if m == nil {
				return block
			}
			value := html.UnescapeString(string(m[1]))
			if encoded {
				decoded, err := url.QueryUnescape(value)
				if err != nil {
					return block
				}
				value = decoded
			}
			if value != cur.After {
				return block
			}
			dropped = true
			return nil
		})
	}
	if token != "" && !bytes.Contains(body, []byte("<ContinuationToken>")) {
		// A token is base64url behind a fixed prefix: nothing to escape.
		body = isTruncatedRegexp.ReplaceAllLiteral(body, []byte("</IsTruncated><ContinuationToken>"+token+"</ContinuationToken>"))
	}
	return body
}
