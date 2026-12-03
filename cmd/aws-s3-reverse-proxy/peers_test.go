package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Kriechi/aws-s3-reverse-proxy/internal/cache"
	"github.com/Kriechi/aws-s3-reverse-proxy/internal/proxy"
)

func TestPeerSyncIsOffByDefault(t *testing.T) {
	handler, _, objectCache, err := buildProxy(baseOptions(t))
	require.NoError(t, err)
	assert.Nil(t, objectCache)
	assert.Nil(t, handler.PeerSync(), "the handler tells nobody about writes")
	peers, err := buildPeerSync(baseOptions(t), handler, nil)
	require.NoError(t, err)
	assert.Nil(t, peers)
}

// Peer sync hands decrypted objects to whoever holds the certificate and the
// token, so starting it half-configured must fail rather than fall back to
// anything weaker.
func TestPeerSyncRefusesToStartHalfConfigured(t *testing.T) {
	opts := baseOptions(t)
	opts.PeerSync = true
	opts.PeerListenAddr = ":8101"
	opts.PeerSyncSelf = "s3proxy-0"
	opts.PeerSyncPeers = []string{"https://s3proxy-1.peers:8101"}
	opts.PeerSyncToken = "peer-token-0123456789"

	handler, _, _, err := buildProxy(opts)
	require.NoError(t, err)
	_, err = buildPeerSync(opts, handler, nil)
	assert.ErrorContains(t, err, "nothing to sync", "neither a cache nor a listing fallback")

	_, isProxySync := handler.PeerSync().(proxy.PeerSync)
	assert.True(t, isProxySync, "with peer sync on, the handler announces its writes")
	// Built here rather than by buildProxy, which would register the
	// cache's metrics a second time in this process.
	objectCache, err := cache.New(cache.Options{Dir: t.TempDir()})
	require.NoError(t, err)
	defer objectCache.Close()
	_, err = buildPeerSync(opts, handler, objectCache)
	assert.ErrorContains(t, err, "certificate", "no TLS files")
}
