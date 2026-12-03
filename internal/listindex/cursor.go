package listindex

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"strings"
)

// The continuation tokens of pages the index answered.
//
// An object store's own token is opaque: nothing outside the object store can
// tell which key it stands for, and the index never guesses. Its own tokens
// are therefore its own format, and they say exactly one thing — the position
// after which the next page begins — so that the page after can be answered
// by the index, by another replica's index, or by the object store once it is
// back (the proxy turns the token into a start-after then).
//
// A token is sealed with AES-GCM under a key derived from the deployment's
// secret, and bound to the bucket, the upstream prefix and the delimiter of
// the listing it continues:
//
//   - sealed, because the position may be a key the caller's policy hides,
//     which the page itself filtered out;
//   - bound, because a token is a position inside one listing. Presented to
//     another — another tenant's prefix, another delimiter — it does not
//     open, and the request is refused rather than continued somewhere else.

// TokenPrefix marks a continuation token the index minted.
const TokenPrefix = "lix1."

// ErrBadToken is a continuation token that looks like one of the index's own
// but does not open for this listing.
var ErrBadToken = errors.New("the continuation token is not valid for this listing")

// Cursor is a position in a listing: the next page begins after After. When
// Prefix is set, After is a common prefix the last page rolled keys up into,
// and every key under it is skipped too.
type Cursor struct {
	After  string
	Prefix bool
}

// IsToken reports whether a continuation token is one the index minted.
func IsToken(token string) bool { return strings.HasPrefix(token, TokenPrefix) }

type cursorCodec struct{ aead cipher.AEAD }

func newCursorCodec(secret []byte) *cursorCodec {
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte("s3proxy list index cursor v1"))
	block, err := aes.NewCipher(mac.Sum(nil))
	if err != nil {
		panic(err) // a 32-byte key is always valid
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		panic(err)
	}
	return &cursorCodec{aead: aead}
}

func bindingOf(bucket, prefix, delimiter string) []byte {
	return []byte(bucket + "\x00" + prefix + "\x00" + delimiter)
}

func (c *cursorCodec) seal(cur Cursor, bucket, prefix, delimiter string) string {
	plain := make([]byte, 0, 1+len(cur.After))
	if cur.Prefix {
		plain = append(plain, 1)
	} else {
		plain = append(plain, 0)
	}
	plain = append(plain, cur.After...)
	nonce := make([]byte, c.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		panic(err)
	}
	sealed := c.aead.Seal(nonce, nonce, plain, bindingOf(bucket, prefix, delimiter))
	return TokenPrefix + base64.RawURLEncoding.EncodeToString(sealed)
}

func (c *cursorCodec) open(token, bucket, prefix, delimiter string) (Cursor, error) {
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(token, TokenPrefix))
	if err != nil || len(raw) < c.aead.NonceSize() {
		return Cursor{}, ErrBadToken
	}
	nonce, sealed := raw[:c.aead.NonceSize()], raw[c.aead.NonceSize():]
	plain, err := c.aead.Open(nil, nonce, sealed, bindingOf(bucket, prefix, delimiter))
	if err != nil || len(plain) < 1 || plain[0] > 1 {
		return Cursor{}, ErrBadToken
	}
	cur := Cursor{After: string(plain[1:]), Prefix: plain[0] == 1}
	// A position has to lie inside the listing it continues; a sealed one
	// always does, so this only guards against a mistake here.
	if !strings.HasPrefix(cur.After, prefix) {
		return Cursor{}, ErrBadToken
	}
	return cur, nil
}

// OpenToken reads one of the index's continuation tokens for the listing of
// prefix, with delimiter, in bucket. prefix is the upstream prefix.
func (x *Index) OpenToken(token, bucket, prefix, delimiter string) (Cursor, error) {
	return x.cursors.open(token, bucket, prefix, delimiter)
}
