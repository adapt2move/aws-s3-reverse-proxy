package proxy

// Telling peers about writes, seen from the request lifecycle.
//
// When proxy pods sync their caches (see internal/peersync), every write that
// passes through this one is announced to the others twice: once before it is
// sent upstream, so that a peer stops serving and stops capturing the version
// it is about to replace, and once its outcome is known, so that whatever a
// peer cached while the write was in flight goes too. Neither announcement
// waits for anything: they are queued and the request carries on. A write
// whose outcome is unknown is announced once more after a hold, because the
// object store may still apply it.
//
// The keys are spelled like cacheKeyFor spells them, which is also how the
// listing fallback recognises a write under a listing's scope, so one
// announcement covers both caches on the other side.

import (
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/listcache"
)

// PeerSync is what the handler tells the other proxy pods. Every method must
// return at once: a write is never held up by a peer, whether it is slow,
// unreachable or gone.
type PeerSync interface {
	// Invalidate announces that these upstream keys are about to change, or
	// have changed.
	Invalidate(keys ...string)
	// Unresolved announces that a write to these keys was sent and never
	// answered, so it may still land: they are announced again later.
	Unresolved(keys ...string)
	// Stored announces that a write's own body is now cached here, and may
	// be copied.
	Stored(key string)
}

// peerBegin announces a write that is about to be sent upstream, and
// remembers its keys for peerEnd. It runs before the local caches claim the
// keys, so a peer's copy of one can never be taken after the claim without the
// announcement already being on record.
func (h *Handler) peerBegin(st *requestState, keys ...string) {
	if h.cfg.Peers == nil || len(keys) == 0 {
		return
	}
	st.peerKeys = keys
	h.cfg.Peers.Invalidate(keys...)
}

// peerEnd announces what became of the write peerBegin announced. A refused
// write changed nothing, and is not announced again.
func (h *Handler) peerEnd(st *requestState) {
	if h.cfg.Peers == nil || st == nil || len(st.peerKeys) == 0 || st.peerEnded {
		return
	}
	st.peerEnded = true
	switch st.listingWriteOutcome() {
	case listcache.Refused:
	case listcache.Unresolved:
		h.cfg.Peers.Invalidate(st.peerKeys...)
		h.cfg.Peers.Unresolved(st.peerKeys...)
	default:
		h.cfg.Peers.Invalidate(st.peerKeys...)
		if st.mutation.Stored() {
			// Announced only now, after the second invalidation: a peer
			// that copied the body before it would drop it again.
			h.cfg.Peers.Stored(st.peerKeys[0])
		}
	}
}

// peerInvalidate announces a change this process made or found outside a
// client's request: a repair, an object found re-encrypted.
func (h *Handler) peerInvalidate(keys ...string) {
	if h.cfg.Peers != nil && len(keys) > 0 {
		h.cfg.Peers.Invalidate(keys...)
	}
}

// peerUnresolved is peerInvalidate for a background write whose outcome is
// not known.
func (h *Handler) peerUnresolved(keys ...string) {
	if h.cfg.Peers != nil && len(keys) > 0 {
		h.cfg.Peers.Invalidate(keys...)
		h.cfg.Peers.Unresolved(keys...)
	}
}

// ForgetListIndex invalidates the local prefix inventory after a peer gap.
// The index can answer before contacting upstream, so even the revalidate
// policy cannot keep potentially stale inventories as first-choice answers.
func (h *Handler) ForgetListIndex() {
	if h.cfg.ListIndex != nil {
		h.cfg.ListIndex.Purged()
	}
}

// RefreshListings has listings that a peer's write dropped from the fallback
// asked for again once writes under them settle, like a local write's.
func (h *Handler) RefreshListings(stale []listcache.Stale) {
	h.listingRefresh.schedule(stale)
}

// PeerSync is what this handler tells about writes, nil when nobody.
func (h *Handler) PeerSync() PeerSync { return h.cfg.Peers }
