package peersync

import (
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Kriechi/aws-s3-reverse-proxy/internal/listcache"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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

func TestAnUnresolvedWriteIsInvalidatedAgainAfterTheHold(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const key, query, scope = "bucket/tenant/object", "bucket?prefix=tenant/", "bucket/tenant/"
		const hold = 2 * time.Second
		a := &Syncer{
			boot: "a",
			opts: Options{
				QueueLimit: 16, UnresolvedHold: hold,
				Listings: listcache.New(listcache.Options{MaxBytes: 1024, MaxAge: time.Minute}),
			},
			mem:     make(map[string]uint64),
			delayed: make(map[*time.Timer]struct{}),
		}
		a.peer = &link{s: a, wake: make(chan struct{}, 1), invs: make(map[string]uint64)}
		b := &Syncer{opts: Options{
			Listings: listcache.New(listcache.Options{MaxBytes: 1024, MaxAge: time.Minute}),
		}}

		a.Invalidate(key)
		a.Invalidate(key)
		a.Unresolved(key)
		first, delivery := a.peer.take()
		require.Len(t, first.Events, 1, "the initial invalidations may coalesce")
		b.receive(a.boot, first)
		a.peer.done(delivery)

		for _, c := range []*listcache.Cache{a.opts.Listings, b.opts.Listings} {
			require.True(t, c.Begin(query, scope, "").Commit(http.Header{}, []byte("<listing/>")))
		}
		time.Sleep(hold - time.Nanosecond)
		synctest.Wait()
		assert.NotNil(t, a.opts.Listings.Get(query))
		assert.NotNil(t, b.opts.Listings.Get(query))

		time.Sleep(time.Nanosecond)
		synctest.Wait()
		assert.Nil(t, a.opts.Listings.Get(query))
		last, _ := a.peer.take()
		require.Equal(t, []event{{Seq: 3, Op: opInvalidate, Key: key}}, last.Events)
		b.receive(a.boot, last)
		assert.Nil(t, b.opts.Listings.Get(query))
	})
}
