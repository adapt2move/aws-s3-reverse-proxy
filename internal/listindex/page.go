package listindex

import (
	"encoding/xml"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
)

// entryOverhead approximates the space of an entry beyond its strings.
const entryOverhead = 96

// publishLocked replays confirmed writes that overlapped the upstream
// listing so a delayed answer cannot undo them.
func (x *Index) publishLocked(g *generation) error {
	s := g.scope
	for key, m := range x.dirty {
		if m.change != nil && m.ended >= g.startSeq && strings.HasPrefix(key, s.full()) {
			g.apply(m.change)
		}
	}
	x.expireLocked()
	budget := x.maxBytes
	for other, live := range x.gens {
		if other != s {
			budget -= live.bytes
		}
	}
	if g.bytes > budget {
		return errors.New("the updated inventory exceeds the memory left for it")
	}
	x.gens[s] = g
	return nil
}

// listPage is one upstream ListObjectsV2 page. The tags carry
// no namespace, so they match the S3 namespace and none alike.
type listPage struct {
	XMLName               xml.Name `xml:"ListBucketResult"`
	Name                  string   `xml:"Name"`
	Prefix                string   `xml:"Prefix"`
	EncodingType          string   `xml:"EncodingType"`
	IsTruncated           *bool    `xml:"IsTruncated"`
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

func newGeneration(scope Scope) *generation {
	return &generation{scope: scope, bytes: int64(128 + len(scope.Bucket) + len(scope.Prefix))}
}

func appendPage(g *generation, body []byte, budget int64) (listPage, error) {
	s := g.scope
	var p listPage
	if err := xml.Unmarshal(body, &p); err != nil {
		return listPage{}, fmt.Errorf("unreadable: %v", err)
	}
	if p.IsTruncated == nil {
		return listPage{}, errors.New("missing IsTruncated")
	}
	if p.Name != s.Bucket {
		return listPage{}, fmt.Errorf("lists bucket %q", p.Name)
	}
	if p.EncodingType != "" && p.EncodingType != "url" {
		return listPage{}, fmt.Errorf("unsupported encoding %q", p.EncodingType)
	}
	if prefix, err := decodeListingKey(p.Prefix, p.EncodingType); err != nil || prefix != s.Prefix {
		return listPage{}, fmt.Errorf("lists prefix %q", p.Prefix)
	}
	if len(p.CommonPrefixes) > 0 {
		return listPage{}, fmt.Errorf("rolled keys up without a delimiter")
	}
	for _, c := range p.Contents {
		key, err := decodeListingKey(c.Key, p.EncodingType)
		if err != nil {
			return listPage{}, fmt.Errorf("key %q: %v", c.Key, err)
		}
		if key == "" || !strings.HasPrefix(key, s.Prefix) {
			return listPage{}, fmt.Errorf("key %q is outside the scope", key)
		}
		if len(g.entries) > 0 && key <= g.entries[len(g.entries)-1].Key {
			return listPage{}, fmt.Errorf("key %q is not after %q", key, g.entries[len(g.entries)-1].Key)
		}
		size, err := strconv.ParseInt(c.Size, 10, 64)
		if err != nil || size < 0 {
			return listPage{}, fmt.Errorf("key %q has size %q", key, c.Size)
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
			return listPage{}, fmt.Errorf("the inventory exceeds the memory left for it (%d bytes)", budget)
		}
		g.entries = append(g.entries, e)
	}
	return p, nil
}

func decodeListingKey(value, encoding string) (string, error) {
	if encoding == "url" {
		return decodeKey(value)
	}
	return value, nil
}

// decodeKey undoes encoding-type=url. S3 percent-encodes, and some stores
// write a space as `+`: QueryUnescape reads both, and a literal `+` always
// arrives as %2B.
func decodeKey(v string) (string, error) {
	return url.QueryUnescape(v)
}
