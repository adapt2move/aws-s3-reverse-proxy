package peersync

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestCompactionDoesNotSettleACopyOpenedBeforeAnInvalidation(t *testing.T) {
	s := &Syncer{opts: Options{QueueLimit: 1}, peer: &link{}, mem: make(map[string]uint64)}
	const key = "bucket/tenant/deleted"
	s.rememberLocked(key, 1)

	// The peer opened a copy at zero, then applied the invalidation.
	s.peer.acked.Store(1)
	for seq, other := range []string{"a", "b", "c", "d"} {
		s.rememberLocked("other/"+other, uint64(seq)+2)
	}

	assert.NotContains(t, s.mem, key, "the acknowledged record was compacted")
	assert.False(t, s.settledKey(key, 0), "the old object is still in flight")
	assert.False(t, s.settledScope("bucket/tenant/", 0), "the old listing is still in flight")
	assert.True(t, s.settledKey(key, 1))
	assert.True(t, s.settledScope("bucket/tenant/", 1))
}
