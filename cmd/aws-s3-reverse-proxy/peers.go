package main

import (
	"errors"
	"net/http"
	"sync/atomic"
	"time"

	log "github.com/sirupsen/logrus"

	"github.com/Kriechi/aws-s3-reverse-proxy/internal/cache"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/config"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/observability"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/peersync"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/proxy"
)

// peerHandoverTimeout bounds how long a shutdown spends handing what is still
// queued to the peer.
const peerHandoverTimeout = 3 * time.Second

// peerForwarder is what the handler is given to tell the sync about writes:
// the sync is built after the handler, and put behind it then.
type peerForwarder struct {
	syncer atomic.Pointer[peersync.Syncer]
}

func (p *peerForwarder) Invalidate(keys ...string) { p.syncer.Load().Invalidate(keys...) }
func (p *peerForwarder) Unresolved(keys ...string) { p.syncer.Load().Unresolved(keys...) }
func (p *peerForwarder) Stored(key string)         { p.syncer.Load().Stored(key) }

// peerSyncOrNil keeps a nil forwarder from becoming a non-nil interface.
func peerSyncOrNil(p *peerForwarder) proxy.PeerSync {
	if p == nil {
		return nil
	}
	return p
}

// buildPeerSync builds the peer sync, or returns nil when it was not asked
// for. Every part of it is required rather than defaulted away: a sync that
// starts without TLS would hand decrypted objects to anything on the network.
func buildPeerSync(opts config.Options, handler *proxy.Handler, objectCache *cache.Cache) (*peersync.Syncer, error) {
	if !opts.PeerSync {
		return nil, nil
	}
	listings := handler.ListFallback()
	if objectCache == nil && listings == nil {
		return nil, errors.New("--peer-sync needs --cache-dir or --list-fallback: there is nothing to sync")
	}
	if !isListenAddr(opts.PeerListenAddr) {
		return nil, errors.New("--peer-sync needs --peer-listen-addr")
	}
	serverTLS, clientTLS, err := peersync.LoadTLS(opts.PeerTLSCertFile, opts.PeerTLSKeyFile, opts.PeerTLSCAFile)
	if err != nil {
		return nil, err
	}
	syncer, err := peersync.New(peersync.Options{
		Self:                   opts.PeerSyncSelf,
		Peers:                  opts.PeerSyncPeers,
		Token:                  opts.PeerSyncToken,
		ServerTLS:              serverTLS,
		ClientTLS:              clientTLS,
		Cache:                  objectCache,
		Listings:               listings,
		OnListingsDropped:      handler.RefreshListings,
		QueueLimit:             opts.PeerSyncQueue,
		Replicate:              opts.PeerSyncReplicate,
		ReplicateQueue:         opts.PeerSyncReplicateQueue,
		ReplicateConcurrency:   opts.PeerSyncReplicateConcurrency,
		ReplicateMaxObjectSize: opts.PeerSyncReplicateMaxObject,
		MaxListingSize:         opts.MaxRewriteBodySize,
		WarmupMaxEntries:       opts.PeerSyncWarmupMaxEntries,
		Gap:                    peersync.GapPolicy(opts.PeerSyncGapPolicy),
		UnresolvedHold:         opts.PeerSyncUnresolvedHold,
		Logf:                   func(format string, args ...any) { log.Warnf(format, args...) },
	})
	if err != nil {
		return nil, err
	}
	if forwarder, ok := handler.PeerSync().(*peerForwarder); ok {
		forwarder.syncer.Store(syncer)
	}
	observability.RegisterPeerSyncStats(func() observability.PeerSyncStats {
		s := syncer.Stats()
		return observability.PeerSyncStats{
			Connected:       s.Connected,
			Queued:          s.Queued,
			Sent:            s.Sent,
			SendFailures:    s.SendFailures,
			Received:        s.Received,
			Gaps:            s.Gaps,
			Overflows:       s.Overflows,
			HintsDropped:    s.HintsDropped,
			Imported:        s.Imported,
			ImportedBytes:   s.ImportedBytes,
			ImportsRejected: s.ImportsRejected,
			ImportFailures:  s.ImportFailures,
			ImportsDropped:  s.ImportsDropped,
			Superseded:      s.Superseded,
			Served:          s.Served,
		}
	})
	return syncer, nil
}

// servePeers starts the peer listener: mutual TLS, nothing else on it.
func servePeers(opts config.Options, syncer *peersync.Syncer) *http.Server {
	server := &http.Server{
		Addr:              opts.PeerListenAddr,
		Handler:           syncer.Handler(),
		TLSConfig:         syncer.ServerTLS(),
		ReadHeaderTimeout: 10 * time.Second,
		MaxHeaderBytes:    64 << 10,
	}
	go func() {
		log.Infof("Listening for peer cache sync on %s (mutual TLS)", opts.PeerListenAddr)
		if err := server.ListenAndServeTLS("", ""); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.WithError(err).Errorf("peer listener on %s stopped", opts.PeerListenAddr)
		}
	}()
	return server
}

func logPeerSyncStartup(opts config.Options) {
	if !opts.PeerSync {
		return
	}
	log.Infof("Peer cache sync on: writes are announced to %v as %q; nothing waits for the peer.", opts.PeerSyncPeers, opts.PeerSyncSelf)
	if opts.PeerSyncReplicate {
		log.Infof("Cached objects up to %d bytes and remembered listings are copied to and from the peer; "+
			"a starting pod copies up to %d of each from it.", opts.PeerSyncReplicateMaxObject, opts.PeerSyncWarmupMaxEntries)
	}
	log.Infof("If invalidations from the peer may have been missed, gap policy %q applies.", opts.PeerSyncGapPolicy)
}
