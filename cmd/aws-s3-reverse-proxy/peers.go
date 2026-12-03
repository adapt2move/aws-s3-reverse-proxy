package main

import (
	"crypto/tls"
	"errors"
	"google.golang.org/grpc"
	"net"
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
// uses plaintext must explicitly rely on an independently secured network.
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
	var serverTLS, clientTLS *tls.Config
	if opts.PeerSyncAllowPlaintext {
		if opts.PeerTLSCertFile != "" || opts.PeerTLSKeyFile != "" || opts.PeerTLSCAFile != "" {
			return nil, errors.New("--peer-sync-allow-plaintext cannot be combined with peer TLS files")
		}
	} else {
		var err error
		serverTLS, clientTLS, err = peersync.LoadTLS(opts.PeerTLSCertFile, opts.PeerTLSKeyFile, opts.PeerTLSCAFile)
		if err != nil {
			return nil, err
		}
	}
	syncer, err := peersync.New(peersync.Options{
		Self:                   opts.PeerSyncSelf,
		Peers:                  opts.PeerSyncPeers,
		Token:                  opts.PeerSyncToken,
		AllowPlaintext:         opts.PeerSyncAllowPlaintext,
		ServerTLS:              serverTLS,
		ClientTLS:              clientTLS,
		Cache:                  objectCache,
		Listings:               listings,
		OnListingsDropped:      handler.RefreshListings,
		OnGap:                  handler.ForgetListIndex,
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

// servePeers starts the dedicated gRPC listener.
func servePeers(opts config.Options, syncer *peersync.Syncer) (*grpc.Server, error) {
	listener, err := net.Listen("tcp", opts.PeerListenAddr)
	if err != nil {
		return nil, err
	}
	server := syncer.GRPCServer()
	go func() {
		transport := "TLS"
		if opts.PeerSyncAllowPlaintext {
			transport = "plaintext gRPC on a trusted network"
		}
		log.Infof("Listening for peer cache sync on %s (%s)", opts.PeerListenAddr, transport)
		if err := server.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			log.WithError(err).Errorf("peer listener on %s stopped", opts.PeerListenAddr)
		}
	}()
	return server, nil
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
