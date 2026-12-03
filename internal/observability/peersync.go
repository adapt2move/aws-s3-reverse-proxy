package observability

import "github.com/prometheus/client_golang/prometheus"

// PeerSyncStats is what the peer cache sync reports, through a function like
// CacheStats.
type PeerSyncStats struct {
	Connected       bool
	Queued          int
	Sent            uint64
	SendFailures    uint64
	Received        uint64
	Gaps            uint64
	Overflows       uint64
	HintsDropped    uint64
	Imported        uint64
	ImportedBytes   uint64
	ImportsRejected uint64
	ImportFailures  uint64
	ImportsDropped  uint64
	Superseded      uint64
	Served          uint64
}

// RegisterPeerSyncStats exports the peer sync's state as metrics.
func RegisterPeerSyncStats(read func() PeerSyncStats) {
	gauge := func(name, help string, value func(PeerSyncStats) float64) prometheus.Collector {
		return prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: name, Help: help},
			func() float64 { return value(read()) })
	}
	counter := func(name, help string, value func(PeerSyncStats) float64) prometheus.Collector {
		return prometheus.NewCounterFunc(prometheus.CounterOpts{Name: name, Help: help},
			func() float64 { return value(read()) })
	}
	prometheus.MustRegister(
		gauge("s3proxy_peer_sync_connected", "1 while the last delivery to the peer succeeded.",
			func(s PeerSyncStats) float64 {
				if s.Connected {
					return 1
				}
				return 0
			}),
		gauge("s3proxy_peer_sync_queued", "Invalidations and copy announcements waiting to be delivered to the peer.",
			func(s PeerSyncStats) float64 { return float64(s.Queued) }),
		counter("s3proxy_peer_sync_events_sent_total", "Invalidations and announcements delivered to the peer.",
			func(s PeerSyncStats) float64 { return float64(s.Sent) }),
		counter("s3proxy_peer_sync_send_failures_total", "Deliveries to the peer that failed and are retried.",
			func(s PeerSyncStats) float64 { return float64(s.SendFailures) }),
		counter("s3proxy_peer_sync_invalidations_applied_total", "Invalidations and purges received from the peer and applied.",
			func(s PeerSyncStats) float64 { return float64(s.Received) }),
		counter("s3proxy_peer_sync_gaps_total", "Times invalidations from the peer may have been missed and the gap policy applied.",
			func(s PeerSyncStats) float64 { return float64(s.Gaps) }),
		counter("s3proxy_peer_sync_queue_overflows_total", "Times the invalidation queue for the peer overflowed and was dropped.",
			func(s PeerSyncStats) float64 { return float64(s.Overflows) }),
		counter("s3proxy_peer_sync_announcements_dropped_total", "Copy announcements not sent because the queue was full.",
			func(s PeerSyncStats) float64 { return float64(s.HintsDropped) }),
		counter("s3proxy_peer_sync_imports_total", "Objects and listings copied from the peer.",
			func(s PeerSyncStats) float64 { return float64(s.Imported) }),
		counter("s3proxy_peer_sync_imported_bytes_total", "Bytes copied from the peer.",
			func(s PeerSyncStats) float64 { return float64(s.ImportedBytes) }),
		counter("s3proxy_peer_sync_imports_rejected_total", "Copies refused because they could predate a change announced here.",
			func(s PeerSyncStats) float64 { return float64(s.ImportsRejected) }),
		counter("s3proxy_peer_sync_imports_superseded_total", "Copies thrown away because the key was invalidated while they were fetched.",
			func(s PeerSyncStats) float64 { return float64(s.Superseded) }),
		counter("s3proxy_peer_sync_import_failures_total", "Copies that failed.",
			func(s PeerSyncStats) float64 { return float64(s.ImportFailures) }),
		counter("s3proxy_peer_sync_imports_dropped_total", "Copies not fetched because the queue was full.",
			func(s PeerSyncStats) float64 { return float64(s.ImportsDropped) }),
		counter("s3proxy_peer_sync_served_total", "Objects and listings handed to the peer.",
			func(s PeerSyncStats) float64 { return float64(s.Served) }),
	)
}
