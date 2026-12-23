# Peer cache sync

With `--peer-sync`, two proxy pods keep their caches in step: a write through
one drops what it changed from the other's object cache and listing
fallback, and whatever one pod caches is copied to the other in the
background. The second half is what it is for: when one pod fails while the
object store is also unreachable, the remaining pod has a warm cache — objects
with their headers, ranges of them, and remembered listings — to answer from.

It is off by default and supports exactly two pods. Its dedicated listener
serves decrypted objects to callers with the shared token and
configured peer name.

Nothing a client does ever waits for the peer. A write is acknowledged as soon
as the object store acknowledges it, whether the peer is healthy, slow,
unreachable or gone, and no write is refused because a peer is missing. The
price is a short window of eventual consistency: for the moment it takes to
deliver the announcement — milliseconds while both pods are up — the other pod
can still serve the version the write replaced.

The code is in `internal/peersync`; the hooks it needs in the request path are
in `internal/proxy/peer.go`.

## What travels, and how

Each pod listens on `--peer-listen-addr` (default `:8101`) for gRPC. By
default, TLS 1.3 protects the transport and clients verify the server
certificate and hostname. Every RPC authenticates the sending pod with the
shared token (`PEER_SYNC_TOKEN`) and checks its configured peer name.

Set `--peer-sync-allow-plaintext` only where the network independently protects
the peer connection. The RPC carries both the shared token and decrypted SSE-C
object data. For Cilium WireGuard, enforce placement on separate nodes and
restrict the peer port to the proxy pods. In this mode use `http://` peer URLs
and omit all peer TLS settings. The peer token remains required.

The transport is selected at startup. Peers using different transport modes
cannot sync during a rolling change. Account for the resulting replication gap
or prepare a separate pair on the new transport before switching clients.

Invalidation batches and the warm-up catalog use Protobuf. The catalog streams
in pages of up to 128 entries with a 64 MiB total encoded size limit. Copies
send their metadata first, then body chunks of up to 64 KiB.

Two paths, of different priority:

  * **Invalidations.** Every write through a pod — `PutObject`, `CopyObject`,
    `DeleteObject`, `DeleteObjects`, `CompleteMultipartUpload`, an SSE-C
    repair, an object found re-encrypted, and an admin purge — is announced
    to the peer **before** it is sent upstream and **again** once its outcome
    is known. The first announcement makes the peer stop serving, and stop
    capturing, the version about to be replaced; the second drops whatever
    the peer cached while the write was in flight. On the peer, each
    announcement drops the object and every remembered listing whose prefix
    covers it, and schedules those listings to be listed again like a local
    write would. Announcements are queued per key — a key written a thousand
    times while the peer is unreachable is one entry — and always delivered
    before anything else.
  * **Copies.** Whatever a pod caches on its own account — a read, a
    background range fill, an upload's own body, a remembered listing,
    including a refreshed one — is announced as available, and the peer
    pulls it in the background: the object's bytes with its stored headers,
    or the listing's unfiltered body with its scope and origin. A copy keeps
    the age it had: it expires on the peer when it would have expired where
    it came from. A copy is never announced back, so nothing echoes.

A pod that starts asks its peer for an index of what it holds, most recently
used first, and copies up to `--peer-sync-warmup-max-entries` objects and as
many listings, behind live traffic. With a StatefulSet's ordered rolling
update, each new pod warms up from the one that is still running, so a rolling
update no longer empties the caches. A pod restarted after a crash warms up
the same way.

## What keeps a copy from reviving an old version

A copy is the peer's current entry at the moment it is served. It can only be
wrong if that entry predates something the receiving pod already knows, and
three mechanisms close that:

  * **A ticket before the request.** Before a copy is asked for, the receiver
    takes a ticket on the key (`cache.Watch`, `listcache.BeginImport`). Any
    invalidation there between then and the commit — a local write, an
    announcement from the peer, a purge, a gap — makes the copy be thrown
    away when it lands, however late. The same tickets fix a race the
    object cache had on its own, see below.
  * **Sequence numbers.** Every announcement a pod makes carries a sequence
    number, and the pod remembers the latest one per key. The peer serves a
    copy together with the highest of the receiver's sequence numbers it had
    applied before it opened the entry; a copy of a key the receiver
    announced a later change to is refused. That is what covers a write
    through the receiving pod whose announcement is still on its way while
    the peer serves its old entry. The memory is bounded: what the peer
    confirmed is forgotten, and beyond 4 × `--peer-sync-queue` keys
    everything is, behind a floor that refuses every copy until the peer has
    caught up.
  * **No echo.** What a pod applies or copies on its peer's behalf is not
    announced again.

The exporting side only hands out what it would serve a client right now: a
fresh entry, not one that is being written, stale, or over the copy size
limit.

### The race the tickets also fix

Without peer sync too, a read could cache a version a write had already
replaced: its capture was only claimed once the object store's response
headers arrived, so a read sent before an upload or delete whose answer
arrived after the write had ended carried the old version, and nothing that
was in flight any more could say so. A ticket is now taken before the read is
sent — and before the background fetch after a ranged miss — and its response
is not committed if the key was invalidated in the meantime.
`TestAReadOvertakenByADeleteIsNotCached` and
`TestARangeFillOvertakenByADeleteIsNotCached` reproduce it.

## Disconnects, overflows and restarts

| What happens | What the pods do |
| --- | --- |
| The peer is slow or unreachable | Announcements queue up, per key, and are retried with backoff. Writes carry on. Copies wait or are dropped. |
| More than `--peer-sync-queue` distinct keys queue up | The queue is dropped and the peer is told, with its next delivery, that it missed announcements: a **gap**. |
| A pod shuts down cleanly | It delivers what it queued, within 3 seconds, and says goodbye. Its peer treats its return as a clean one. |
| A pod crashes | What it had queued is lost. When it comes back under a new boot id without having said goodbye, its peer treats that as a **gap**. |
| A pod restarts | Its own cache is empty; it warms up from the peer. Announcements the peer had dropped before it started are not a gap for it. |
| A write is never answered | Its keys are announced as usual and invalidated once more, here and on the peer, after `--peer-sync-unresolved-hold`: the object store may still apply it. |

### Gaps, and the trade-off they force

After a gap, a pod cannot know which of the keys it holds were changed. What
it does is `--peer-sync-gap-policy`, and it is a choice between bounded
staleness and reading while the object store is down:

  * **`revalidate`** (default). Every cached object becomes stale as of the
    gap, keeping its bytes. The next read asks the object store with a `HEAD`
    whether it changed, so what is unchanged costs a round trip, not a
    transfer, and what changed is fetched again. **When the object store
    cannot be asked** — it fails, times out or is overloaded — an object that
    would otherwise still be within `--cache-max-age` is served anyway,
    marked `X-Cache: UNVERIFIED`. Remembered listings are kept: they are only
    ever served while the object store does not answer anyway. Staleness
    after a gap is then bounded by `--cache-max-age` and
    `--list-fallback-max-age`, exactly as without peer sync. An object named
    by `--cache-immutable` has no such bound.
  * **`strict`**. Every cached object becomes stale and is not served until
    the object store has confirmed it; every remembered listing is dropped. A
    missed invalidation is never served, and a gap during an outage costs the
    warm cache.

Under either policy, objects still being written into the cache when a gap is
noticed are thrown away rather than committed. The local prefix index is cleared
under either policy because it can answer immediately without checking upstream.
A gap is counted in `s3proxy_peer_sync_gaps_total` and logged.

Only crashes and long partitions cause gaps; a rolling update does not. The
window that remains without a gap is the delivery latency: a write
acknowledged by one pod in the instant before it crashes may never reach the
other. The other then serves its copy for up to `--cache-max-age`, or, for an
object named by `--cache-immutable`, until the crashed pod returns and its
return is treated as a gap.

### What a partition does

If the two pods cannot reach each other but both keep serving clients and
writing to the object store, each serves what it cached for up to
`--cache-max-age` regardless of the other's writes — the situation without
peer sync. An object named by `--cache-immutable` has no such limit, so one
deleted through one pod stays readable through the other until the partition
heals. As soon as it does, the queued announcements are delivered, or the
overflow is a gap.

## Configuration

| Flag (env) | Default | Meaning |
| --- | --- | --- |
| `--peer-sync` (`PEER_SYNC`) | `false` | turn it on; needs `--cache-dir` or `--list-fallback` |
| `--peer-listen-addr` (`PEER_LISTEN_ADDR`) | `:8101` | the gRPC listener peers sync through |
| `--peer-sync-self` (`PEER_SYNC_SELF`) | the hostname | this pod's name |
| `--peer-sync-peers` (`PEER_SYNC_PEERS`) | — | repeat once per pod. Use `https://` for TLS or `http://` with plaintext enabled. A pod's name is the first DNS label or an explicit `name=` prefix |
| `--peer-sync-allow-plaintext` (`PEER_SYNC_ALLOW_PLAINTEXT`) | `false` | use gRPC on a network that independently secures the peer path |
| `--peer-tls-cert-file`, `--peer-tls-key-file` (`PEER_TLS_CERT_FILE`, `PEER_TLS_KEY_FILE`) | — | server certificate, reloaded when the files change |
| `--peer-tls-ca-file` (`PEER_TLS_CA_FILE`) | — | CA that issued the peers' certificates |
| `--peer-sync-queue` (`PEER_SYNC_QUEUE`) | `4096` | distinct keys that may wait to be announced |
| `--peer-sync-replicate` (`PEER_SYNC_REPLICATE`) | `true` | copy objects and listings, not only invalidations |
| `--peer-sync-replicate-max-object-size` (`PEER_SYNC_REPLICATE_MAX_OBJECT_SIZE`) | 16 MiB | largest object copied; never more than `--cache-max-object-size` |
| `--peer-sync-replicate-concurrency` (`PEER_SYNC_REPLICATE_CONCURRENCY`) | `2` | copies fetched at once |
| `--peer-sync-replicate-queue` (`PEER_SYNC_REPLICATE_QUEUE`) | `1024` | copies that may wait to be announced, and to be fetched; more are dropped |
| `--peer-sync-warmup-max-entries` (`PEER_SYNC_WARMUP_MAX_ENTRIES`) | `10000` | objects, and listings, a starting pod copies; `0` disables warm-up |
| `--peer-sync-gap-policy` (`PEER_SYNC_GAP_POLICY`) | `revalidate` | `revalidate` or `strict`, see above |
| `--peer-sync-unresolved-hold` (`PEER_SYNC_UNRESOLVED_HOLD`) | `2m` | when an unanswered write's keys are invalidated again |
| `PEER_SYNC_TOKEN` (or `PEER_SYNC_TOKEN_FILE`) | — | shared secret, at least 16 bytes, the same on both pods |

A copy is stored through the same cache as everything else: it claims its
room under `--cache-max-bytes` before it is written, is refused rather than
waited for when there is none, and steps aside for a key that is being written
or captured locally. Listings copied count against `--list-fallback-max-bytes`
and are capped at `--max-rewrite-body-size`. A listing reached through a
continuation token is copied like any other; it is not refreshed.

### Coverage

| | Invalidated on the peer | Copied to the peer | After a restart |
| --- | --- | --- | --- |
| Objects read, range-filled or uploaded | yes, before and after every write | yes, up to the size limit | warmed up, most recently used first |
| Remembered listings | yes, every listing whose prefix covers a written key | yes, including refreshes | warmed up |
| Revalidations (`REVALIDATED`) | — | no: the peer's copy keeps its own age and revalidates itself | — |
| Admin purge | the peer purges too | — | — |
| Changes that bypass both proxies | no | — | — |

## On Kubernetes

A StatefulSet of two replicas behind a headless Service gives each pod a
stable name and address, which is all the discovery this needs — no access to
the Kubernetes API:

```yaml
args:
  - --peer-sync-peers=https://s3proxy-0.s3proxy-peers.storage.svc:8101
  - --peer-sync-peers=https://s3proxy-1.s3proxy-peers.storage.svc:8101
env:
  - name: PEER_SYNC
    value: "true"
  - name: PEER_TLS_CERT_FILE
    value: /etc/s3proxy/peer-tls/tls.crt
  - name: PEER_TLS_KEY_FILE
    value: /etc/s3proxy/peer-tls/tls.key
  - name: PEER_TLS_CA_FILE
    value: /etc/s3proxy/peer-tls/ca.crt
  - name: PEER_SYNC_TOKEN_FILE
    value: /etc/s3proxy/peer-token/token
  - name: PEER_SYNC_REPLICATE_CONCURRENCY
    value: "1"
  - name: PEER_SYNC_WARMUP_MAX_ENTRIES
    value: "500"
```

`--peer-sync-self` defaults to the hostname, which in a StatefulSet is the pod
name, and is how each pod finds itself in the shared list. The certificate
needs server auth usage and a SAN for each pod's peer address — a
cert-manager `Certificate` for `*.s3proxy-peers.storage.svc` with
`usages: [server auth]`, issued by a CA used for nothing else,
mounted from its Secret. Rotated server certificates are picked up on new
connections. A change to the trusted CA or shared token requires a restart.

The example uses one parallel copy and at most 500 entries per category for a
conservative first warm-up.

Let a NetworkPolicy admit port 8101 only from the other proxy pod. Set
`SHUTDOWN_DELAY` and a `terminationGracePeriodSeconds` long enough that the 3
seconds of hand-over at shutdown fit after draining.

See also [More than one replica](kubernetes.md#more-than-one-replica).

## Observability

| Metric | |
| --- | --- |
| `s3proxy_peer_sync_connected` | 1 while the last delivery to the peer succeeded |
| `s3proxy_peer_sync_queued` | announcements waiting to be delivered |
| `s3proxy_peer_sync_events_sent_total`, `s3proxy_peer_sync_send_failures_total` | deliveries |
| `s3proxy_peer_sync_invalidations_applied_total` | the peer's invalidations applied here |
| `s3proxy_peer_sync_gaps_total` | gaps, see above — worth an alert |
| `s3proxy_peer_sync_queue_overflows_total` | dropped invalidation queues |
| `s3proxy_peer_sync_imports_total`, `s3proxy_peer_sync_imported_bytes_total` | copies stored |
| `s3proxy_peer_sync_imports_rejected_total`, `s3proxy_peer_sync_imports_superseded_total` | copies refused as possibly older than a change known here |
| `s3proxy_peer_sync_import_failures_total`, `s3proxy_peer_sync_imports_dropped_total`, `s3proxy_peer_sync_announcements_dropped_total` | copies that did not happen |
| `s3proxy_peer_sync_served_total` | copies handed to the peer |

An object read served after a gap without confirmation carries
`X-Cache: UNVERIFIED`, and `cache=unverified` in the access log.

## Limits

  * **Two pods.** With more, a copy from one peer could predate an
    invalidation a third announced, which is not tracked; startup refuses
    any other number.
  * **No acknowledgement.** A write is never held until the peer has applied
    its announcement. Read-after-write across pods holds once the
    announcement is delivered, not before.
  * Copies share the configured concurrency limit. Warm-up loads the most
    recently used entries in the background. The copy limits bound count and
    concurrency. The transfer rate is uncapped.
