package peersync

import (
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/Kriechi/aws-s3-reverse-proxy/internal/cache"
)

// Handler serves the peer listener. It belongs on a listener of its own,
// served with ServerTLS: it hands out decrypted objects, so it refuses any
// request that did not arrive over TLS with a verified client certificate, and
// any that does not carry the shared token and the peer's name.
func (s *Syncer) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+pathEvents, s.serveEvents)
	mux.HandleFunc("GET "+pathObject, s.serveObject)
	mux.HandleFunc("GET "+pathListing, s.serveListing)
	mux.HandleFunc("GET "+pathIndex, s.serveIndex)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 {
			http.Error(w, "peer requests need mutual TLS\n", http.StatusForbidden)
			return
		}
		if !s.authorized(r) {
			http.Error(w, "a peer token is required\n", http.StatusUnauthorized)
			return
		}
		if r.Header.Get(headerFrom) != s.peer.name || r.Header.Get(headerBoot) == "" {
			http.Error(w, "not a configured peer\n", http.StatusForbidden)
			return
		}
		if s.closed.Load() {
			http.Error(w, "shutting down\n", http.StatusServiceUnavailable)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func (s *Syncer) serveEvents(w http.ResponseWriter, r *http.Request) {
	var b batch
	if err := json.NewDecoder(io.LimitReader(r.Body, maxBatchBody)).Decode(&b); err != nil {
		http.Error(w, "unreadable delivery\n", http.StatusBadRequest)
		return
	}
	if len(b.Events) > maxBatchEvents {
		http.Error(w, "too many events\n", http.StatusRequestEntityTooLarge)
		return
	}
	applied := s.receive(r.Header.Get(headerBoot), b)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(batchReply{
		Applied:  applied,
		Boot:     s.boot,
		UptimeMs: time.Since(s.started).Milliseconds(),
	})
}

// serveObject hands out one cached object: only a fresh one, and only one this
// pod would serve a client right now.
func (s *Syncer) serveObject(w http.ResponseWriter, r *http.Request) {
	if s.opts.Cache == nil {
		http.NotFound(w, r)
		return
	}
	// The watermark first, then the entry: whatever it says was applied had
	// already dropped what it invalidated when the entry was opened.
	applied := s.senderFor(r.Header.Get(headerBoot)).applied.Load()
	entry, result := s.opts.Cache.Get(r.URL.Query().Get("key"))
	if entry == nil {
		http.NotFound(w, r)
		return
	}
	defer entry.Close()
	if result != cache.Hit || entry.Size > s.opts.ReplicateMaxObjectSize {
		http.NotFound(w, r)
		return
	}
	frame, err := encodeFrame(objectMeta{Header: entry.Header, Size: entry.Size, AgeNs: int64(entry.Age), Applied: applied})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(int64(len(frame))+entry.Size, 10))
	if _, err := w.Write(frame); err != nil {
		return
	}
	if _, err := io.Copy(w, entry.Body()); err == nil {
		s.stats.served.Add(1)
	}
}

func (s *Syncer) serveListing(w http.ResponseWriter, r *http.Request) {
	if s.opts.Listings == nil {
		http.NotFound(w, r)
		return
	}
	applied := s.senderFor(r.Header.Get(headerBoot)).applied.Load()
	remembered, ok := s.opts.Listings.Peek(r.URL.Query().Get("key"))
	if !ok || int64(len(remembered.Body)) > s.opts.MaxListingSize {
		http.NotFound(w, r)
		return
	}
	frame, err := encodeFrame(listingMeta{
		Header:  remembered.Header,
		Scope:   remembered.Scope,
		Origin:  remembered.Origin,
		Size:    int64(len(remembered.Body)),
		AgeNs:   int64(remembered.Age),
		Applied: applied,
	})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(frame)+len(remembered.Body)))
	_, _ = w.Write(frame)
	if _, err := w.Write(remembered.Body); err == nil {
		s.stats.served.Add(1)
	}
}

// serveIndex lists what a starting peer may want to copy, most recently used
// first.
func (s *Syncer) serveIndex(w http.ResponseWriter, r *http.Request) {
	// The asker's limit, not this pod's own warm-up setting.
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 || limit > maxIndexEntries {
		limit = maxIndexEntries
	}
	// Seen as contact: a peer that restarted is noticed before it is handed
	// anything to copy.
	s.senderFor(r.Header.Get(headerBoot))
	var out index
	if s.opts.Cache != nil && limit > 0 {
		for _, k := range s.opts.Cache.Keys(limit) {
			if k.Size <= s.opts.ReplicateMaxObjectSize {
				out.Objects = append(out.Objects, indexObject{Key: k.Key, Size: k.Size})
			}
		}
	}
	if s.opts.Listings != nil && limit > 0 {
		for _, k := range s.opts.Listings.Keys(limit) {
			out.Listings = append(out.Listings, indexListing{Key: k.Key, Scope: k.Scope})
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}
