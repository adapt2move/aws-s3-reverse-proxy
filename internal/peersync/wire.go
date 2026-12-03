package peersync

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
)

// What travels between peers. Everything is JSON except payloads, which are
// framed: a four-byte big-endian length, that many bytes of JSON describing the
// payload, then the payload itself.

const (
	pathEvents  = "/peer/v1/events"
	pathObject  = "/peer/v1/object"
	pathListing = "/peer/v1/listing"
	pathIndex   = "/peer/v1/index"

	headerFrom = "X-Peer-From"
	headerBoot = "X-Peer-Boot"

	// maxBatchEvents bounds one delivery, and maxBatchBody what a receiver
	// reads of it.
	maxBatchEvents = 512
	maxBatchBody   = 4 << 20

	// maxMeta bounds the description in front of a payload: a few hundred
	// bytes of headers as a rule.
	maxMeta = 1 << 20

	// maxIndexBody bounds the warm-up index a receiver reads.
	maxIndexBody = 64 << 20

	// maxIndexEntries caps what one index lists, of objects and of
	// listings each.
	maxIndexEntries = 100000
)

// Event operations.
const (
	// opInvalidate: the key is about to change or has changed. Carries a
	// sequence number.
	opInvalidate = "inv"
	// opPurge: everything was dropped. Carries a sequence number.
	opPurge = "purge"
	// opObject: an object is cached on the sender and may be copied.
	opObject = "obj"
	// opListing: a listing is remembered on the sender and may be copied.
	opListing = "list"
)

type event struct {
	// Seq orders invalidations and purges within one boot of the sender.
	// Hints carry none.
	Seq   uint64 `json:"seq,omitempty"`
	Op    string `json:"op"`
	Key   string `json:"key,omitempty"`
	Scope string `json:"scope,omitempty"`
}

type batch struct {
	Events []event `json:"events,omitempty"`
	// Lost says the sender dropped events meant for this receiver, the last
	// time LostAgoMs milliseconds ago.
	Lost      bool  `json:"lost,omitempty"`
	LostAgoMs int64 `json:"lost_ago_ms,omitempty"`
	// Final says the sender is shutting down and has delivered everything
	// it ever queued for this receiver.
	Final bool `json:"final,omitempty"`
}

type batchReply struct {
	// Applied is the highest sequence number of the sender's current boot
	// that the receiver has applied, everything before it included.
	Applied  uint64 `json:"applied"`
	Boot     string `json:"boot"`
	UptimeMs int64  `json:"uptime_ms"`
}

type objectMeta struct {
	Header http.Header `json:"header"`
	Size   int64       `json:"size"`
	AgeNs  int64       `json:"age_ns"`
	// Applied is the receiver-side watermark of the asker's events, taken
	// before the entry was opened.
	Applied uint64 `json:"applied"`
}

type listingMeta struct {
	Header  http.Header `json:"header"`
	Scope   string      `json:"scope"`
	Origin  string      `json:"origin"`
	Size    int64       `json:"size"`
	AgeNs   int64       `json:"age_ns"`
	Applied uint64      `json:"applied"`
}

type indexObject struct {
	Key  string `json:"key"`
	Size int64  `json:"size"`
}

type indexListing struct {
	Key   string `json:"key"`
	Scope string `json:"scope"`
}

type index struct {
	Objects  []indexObject  `json:"objects"`
	Listings []indexListing `json:"listings"`
}

// writeFrame writes meta in front of a payload and returns how many bytes it
// took.
func encodeFrame(meta any) ([]byte, error) {
	raw, err := json.Marshal(meta)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 4+len(raw))
	binary.BigEndian.PutUint32(out, uint32(len(raw)))
	copy(out[4:], raw)
	return out, nil
}

func readFrame(r io.Reader, meta any) error {
	var size [4]byte
	if _, err := io.ReadFull(r, size[:]); err != nil {
		return err
	}
	n := binary.BigEndian.Uint32(size[:])
	if n > maxMeta {
		return fmt.Errorf("peersync: a payload description of %d bytes", n)
	}
	raw := make([]byte, n)
	if _, err := io.ReadFull(r, raw); err != nil {
		return err
	}
	if err := json.Unmarshal(raw, meta); err != nil {
		return errors.New("peersync: an unreadable payload description")
	}
	return nil
}
