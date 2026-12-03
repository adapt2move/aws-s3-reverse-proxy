package listindex

import (
	"slices"
	"strings"
)

// confirmedChange is a PUT with known metadata or a DELETE (nil entry).
// It is retained only while a listing that started before the write may still
// publish an inventory that needs the change.
type confirmedChange struct {
	key   string
	entry *Entry
}

// Confirm releases a claim after a successful PUT or DELETE and updates
// every covering inventory. Contested writes and updates that would exceed
// the inventory budget stay dirty for the next complete listing.
func (x *Index) Confirm(key string, entry *Entry) {
	x.mu.Lock()
	defer x.mu.Unlock()
	m := x.dirty[key]
	if m == nil || m.inflight == 0 {
		return
	}
	x.seq++
	m.inflight--
	m.ended = x.seq
	m.change = nil
	if m.contested {
		m.contested = m.inflight > 0
		x.foldLocked()
		return
	}

	_, objectKey, _ := strings.Cut(key, "/")
	change := &confirmedChange{key: objectKey}
	if entry != nil {
		local := *entry
		local.Key, local.Owner, local.optimistic = objectKey, nil, true
		change.entry = &local
	}
	x.expireLocked()
	var bytes int64
	for s, g := range x.gens {
		bytes += g.bytes
		if strings.HasPrefix(key, s.full()) {
			bytes += g.changeCost(change)
		}
	}
	if bytes > x.maxBytes {
		x.foldLocked()
		return
	}
	for s, g := range x.gens {
		if strings.HasPrefix(key, s.full()) {
			g.apply(change)
		}
	}
	m.change = change
	if !x.neededLocked(key, m) {
		delete(x.dirty, key)
	}
	x.foldLocked()
}

func entryCost(e Entry) int64 {
	cost := entryOverhead + len(e.Key) + len(e.LastModified) + len(e.ETag) + len(e.StorageClass)
	if e.Owner != nil {
		cost += 32 + len(e.Owner.ID) + len(e.Owner.DisplayName)
	}
	return int64(cost)
}

func (g *generation) changeCost(change *confirmedChange) int64 {
	return g.changeAt(change, search(g.entries, change.key))
}

func (g *generation) changeAt(change *confirmedChange, at int) int64 {
	var delta int64
	if change.entry != nil {
		delta = entryCost(*change.entry)
	}
	if at < len(g.entries) && g.entries[at].Key == change.key {
		delta -= entryCost(g.entries[at])
	}
	return delta
}

func (g *generation) apply(change *confirmedChange) {
	at := search(g.entries, change.key)
	g.bytes += g.changeAt(change, at)
	exists := at < len(g.entries) && g.entries[at].Key == change.key
	switch {
	case exists && change.entry == nil:
		g.entries = slices.Delete(g.entries, at, at+1)
	case exists:
		g.entries[at] = *change.entry
	case change.entry != nil:
		g.entries = slices.Insert(g.entries, at, *change.entry)
	}
}
