package peersync

import (
	"net/http"

	"github.com/Kriechi/aws-s3-reverse-proxy/internal/peersync/peerpb"
)

const (
	headerFrom = "x-peer-from"
	headerBoot = "x-peer-boot"

	maxBatchEvents   = 512
	maxBatchBody     = 4 << 20
	maxMeta          = 1 << 20
	maxIndexBody     = 64 << 20
	maxIndexEntries  = 100000
	indexPageEntries = 128
	copyChunkSize    = 64 << 10
)

const (
	opInvalidate = "inv"
	opPurge      = "purge"
	opObject     = "obj"
	opListing    = "list"
)

type event struct {
	// Seq orders invalidations and purges within a sender boot. Hints carry none.
	Seq            uint64
	Op, Key, Scope string
}

type batch struct {
	Events []event
	// Lost reports undelivered events and how long ago the last loss occurred.
	Lost      bool
	LostAgoMs int64
	// Final marks a clean handover after the last queued events were delivered.
	Final bool
}

func (b batch) encode() *peerpb.Batch {
	out := &peerpb.Batch{Lost: b.Lost, LostAgoMs: b.LostAgoMs, Final: b.Final}
	out.Events = make([]*peerpb.Event, 0, len(b.Events))
	for _, e := range b.Events {
		out.Events = append(out.Events, &peerpb.Event{Seq: e.Seq, Op: e.Op, Key: []byte(e.Key), Scope: []byte(e.Scope)})
	}
	return out
}

func decodeBatch(in *peerpb.Batch) batch {
	out := batch{Lost: in.Lost, LostAgoMs: in.LostAgoMs, Final: in.Final}
	out.Events = make([]event, 0, len(in.Events))
	for _, e := range in.Events {
		out.Events = append(out.Events, event{Seq: e.GetSeq(), Op: e.GetOp(), Key: string(e.GetKey()), Scope: string(e.GetScope())})
	}
	return out
}

func encodeHeader(h http.Header) map[string]*peerpb.HeaderValues {
	out := make(map[string]*peerpb.HeaderValues, len(h))
	for name, values := range h {
		v := &peerpb.HeaderValues{Values: make([][]byte, 0, len(values))}
		for _, value := range values {
			v.Values = append(v.Values, []byte(value))
		}
		out[name] = v
	}
	return out
}

func decodeHeader(h map[string]*peerpb.HeaderValues) http.Header {
	out := make(http.Header, len(h))
	for name, values := range h {
		for _, value := range values.GetValues() {
			out[name] = append(out[name], string(value))
		}
	}
	return out
}
