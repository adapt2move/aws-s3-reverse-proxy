package observability

import "github.com/prometheus/client_golang/prometheus"

// ListIndexStats is what the list index knows about itself, reported the
// same way ListFallbackStats is.
type ListIndexStats struct {
	Generations int
	Entries     int
	Bytes       int64
	Capacity    int64
	DirtyKeys   int
	Learned     uint64
	Answers     uint64
	Refusals    uint64
}

// RegisterListIndexStats publishes the list index's gauges and counters,
// once, and only when it is configured. How often it was actually served is
// also s3proxy_cache_lookups_total{operation="ListObjects",result="index"}.
func RegisterListIndexStats(read func() ListIndexStats) {
	prometheus.MustRegister(
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "s3proxy_list_index_generations",
			Help: "Scopes with a published inventory.",
		}, func() float64 { return float64(read().Generations) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "s3proxy_list_index_entries",
			Help: "Keys in the published inventories.",
		}, func() float64 { return float64(read().Entries) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "s3proxy_list_index_bytes",
			Help: "Memory the published inventories occupy.",
		}, func() float64 { return float64(read().Bytes) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "s3proxy_list_index_capacity_bytes",
			Help: "Configured memory limit of the list index.",
		}, func() float64 { return float64(read().Capacity) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "s3proxy_list_index_dirty_keys",
			Help: "Keys written through this proxy that the inventories do not reflect yet.",
		}, func() float64 { return float64(read().DirtyKeys) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "s3proxy_list_index_learned_total",
			Help: "Complete live listings accepted into the prefix index.",
		}, func() float64 { return float64(read().Learned) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "s3proxy_list_index_answers_total",
			Help: "Listing pages answered from an inventory.",
		}, func() float64 { return float64(read().Answers) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "s3proxy_list_index_refusals_total",
			Help: "Listing pages not answered because a write through this proxy may have changed them.",
		}, func() float64 { return float64(read().Refusals) }),
	)
}
