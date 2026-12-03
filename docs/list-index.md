# List index

The [listing fallback](listing-fallback.md) answers a listing the object store
does not answer with the object store's last answer to *the same* listing. That
covers a client that lists the same prefixes over and over. It does not cover
the workflow that matters most in an outage: a client that opens a sub-folder
nobody listed before, or pages further than anybody paged before.

The list index is the fallback's second tier for exactly that. Name one or
more upstream prefixes with `--list-index-scope`, and the proxy keeps a
complete inventory of the keys under each in memory — listed in full in the
background, every `--list-index-interval`. When the object store does not
answer a listing, the fallback has no remembered answer to it, and the listing
lies inside a scope, the page is built from the inventory: any prefix inside
the scope, with or without a delimiter, any `max-keys`, `start-after`, and
pagination through tokens of its own.

It is off by default, and needs `--list-fallback`: it is the fallback's second
tier and follows the fallback's write tracking.

## When it answers

With a positive `--list-fallback-timeout`, listings are upstream-first:

  * It is answered from the index when the object store has not answered
    within `--list-fallback-timeout`, or failed with a server error (`5xx`),
    was throttled (`429`, `408`), or could not be reached.
  * Any other refusal (`4xx`), such as `403` or `404 NoSuchBucket`, is passed on.
  * The fallback's own remembered answer to the same listing wins over the
    index: it is the object store's exact answer.
  * When the index will not answer the page either (see below), the request
    goes on as it would have without the index: it waits for the object store,
    or passes on its failure.

With `--list-fallback-timeout=0`, a usable index page answers immediately
without sending that listing to the object store. Proxy authentication and
authorization still apply. The proxy trusts its inventory until the next scan,
so upstream-side changes, including access changes, are not discovered by
those requests. If the index cannot answer, the listing goes upstream, and a
remembered exact answer is available on upstream failure.

A page answered from the index carries `X-Cache: INDEX` and an `Age` header
measured from the crawl's start, even for pages with optimistic updates.
The access log records `cache=index`.

It answers `ListObjectsV2` (`list-type=2`) only, with `prefix`, `delimiter`
(any string), `max-keys` (capped at 1000), `start-after`, `encoding-type=url`,
`fetch-owner`, and the index's own continuation tokens. It does not answer
ListObjects v1 (`marker`), and it never answers a page continued from a token
the object store minted: those are opaque, and the index does not guess which
key one stands for.

## What a page contains

The same document the object store would have sent, built from what the crawl
recorded of each object: `Key`, `Size`, `LastModified`, `ETag`,
`StorageClass`, and `Owner` when `fetch-owner` is set. Checksum fields
(`ChecksumAlgorithm`, `ChecksumType`) and `RestoreStatus` are not recorded,
and are missing from an index page.

That document is upstream-shaped — tenant prefix included — and goes through
exactly the rewrite a live answer does: the tenant prefix is stripped, entries
the caller's level may not read are filtered out with the policy in force when
the page is served, ETags are normalized. Authentication and authorization of
the listing itself happen before any of this, as always. A tenant can only be
answered from keys under its own prefix: the query is the upstream one, with
the tenant prefix injected, so a scope wider than one tenant still answers
each tenant only from its own keys.

As on a live answer, `KeyCount` counts the entries before the policy filter,
and a page may come out emptier than `max-keys` when the filter removes some.

## Scopes

A scope is `bucket/prefix`, where the prefix is the **upstream** one — the
tenant prefix included. `--list-index-scope=data/7f3a…e1/` indexes one tenant;
`--list-index-scope=data/` indexes the whole bucket, every tenant together.
A listing is covered when it is in the scope's bucket and its upstream prefix
starts with the scope's prefix; when scopes nest, the most specific one with a
usable inventory answers. The flag is repeatable; `LIST_INDEX_SCOPES` takes
one scope per line, or a comma-separated list.

Each round lists the scopes one after the other, each one in full: a
`ListObjectsV2` without a delimiter, 1000 keys a page, following the object
store's continuation tokens to the end, requested with `encoding-type=url` and
`fetch-owner=true`. Sizing it is a matter of keys: a scope with a million keys
costs a thousand listing requests per round and, at roughly 100 bytes plus the
key, ETag and timestamp per object, around 200 MiB.

## What keeps it consistent

  * **An inventory is published whole, or not at all.** Every page has to
    arrive and pass the checks — the bucket asked for, the prefix asked for,
    keys URL-encoded as requested, every key inside the scope and strictly
    after the one before, a new continuation token on every truncated page, no
    rolled-up prefixes. A crawl that fails halfway, runs past
    `--list-index-scan-timeout`, or would exceed `--list-index-max-bytes`
    publishes nothing. An empty scope is a valid, empty inventory.
  * **An inventory is as old as its crawl's start,** and is not used after
    `--list-index-max-age`. After a failed crawl the previous inventory stays
    in use until then — and no longer. A crawl the object store *refuses*
    (`4xx` other than `408`/`429`) drops the previous inventory at once: the
    bucket is gone or no longer reachable with these credentials, and the
    inventory describes a state the object store no longer agrees with.
    Index listings overlapping that scope stay unavailable until a crawl of
    the refused scope succeeds, even when a wider inventory still exists.
  * **A write through this proxy makes the pages that cover it dirty.** Every
    write the listing fallback tracks — `PutObject`, `CopyObject`,
    `DeleteObject`, every key of a `DeleteObjects`, `CompleteMultipartUpload`,
    and the in-place encryption repair of a legacy object — marks its key the
    moment it is claimed, before it is sent upstream. A page whose key range
    contains a dirty key is not answered: one with no next page covers
    everything after its start; one with a next page covers its start up to
    the last key it consumed, including every key rolled up into a common
    prefix on it. Pages elsewhere in the scope keep being answered.
  * **A confirmed single-object PUT or DELETE updates the inventory.** PUT
    uses the accepted upload size, the response ETag, and the response Date
    (or the proxy clock if missing) as an approximate modification time.
    Storage class defaults to STANDARD unless returned by the store. A page
    requesting owner metadata goes upstream if it includes an optimistic
    entry. DELETE removes the key. A crawl already in progress replays
    these changes before publishing. Neither write triggers a full scan.
  * **Other writes stay dirty until a crawl begun after they ended publishes.**
    This includes contested writes to the same key, PUTs without usable
    metadata, changes over the index memory budget, batch deletes, copies,
    and multipart completions. A write that was sent and never answered
    stays in flight for as long as the
    listing fallback holds it (`--list-fallback-max-age`): the object store may
    still apply it. A refused write is treated like any other: conservative,
    and cleared by the next crawl.

Dirty keys are tracked one by one up to 10 000. Beyond that, the ones whose
writes have ended are folded into one mark per scope, which keeps the whole
scope from being answered until the next crawl that began after them.

## Continuation tokens

A truncated page from the index carries a `NextContinuationToken` of the
index's own: `lix1.` followed by the position after which the next page begins,
sealed with AES-GCM under a key derived from `CREDENTIAL_PEPPER`.

  * **Sealed**, because the position may be a key the caller's level may not
    read and that the policy filter removed from the page.
  * **Bound** to the bucket, the upstream prefix — tenant prefix included —
    and the delimiter of the listing it continues. Presented with any other
    listing, or by another tenant, it does not open, and the request is
    refused with `400 InvalidArgument` before anything goes upstream.
  * **Portable.** Every replica with the same pepper opens it, and it stays
    valid across restarts and new inventories: it names a position, not a
    page of one particular inventory, so pages from two inventories can meet
    just as two pages of a live listing can see different states.

When the object store is back, a client still holding such a token keeps
paging without noticing. The proxy turns the token into `start-after` at its
position and asks the object store; if the position is a common prefix, the
object store lists that prefix first again — its keys sort after it — and the
proxy drops it from the answer. The echoed `StartAfter` is removed and the
token is echoed as `ContinuationToken`. From there on the client holds the
object store's own tokens. Such a page may come back emptier than `max-keys`,
or empty and truncated, when the dropped common prefix took up a slot; that is
a valid page, and the next token continues it.

## Configuration

| Flag (env) | Default | Meaning |
| --- | --- | --- |
| `--list-index-scope` (`LIST_INDEX_SCOPES`) | none | `bucket/prefix` to keep an inventory of; repeatable. Setting one turns the index on |
| `--list-index-max-bytes` (`LIST_INDEX_MAX_BYTES`) | 128 MiB | memory all inventories may occupy together |
| `--list-index-max-age` (`LIST_INDEX_MAX_AGE`) | `48h` | how old an inventory may be, from its crawl's start, and still be answered from |
| `--list-index-interval` (`LIST_INDEX_INTERVAL`) | `24h` | pause between two rounds of crawls; at least `10s` |
| `--list-index-scan-timeout` (`LIST_INDEX_SCAN_TIMEOUT`) | `10m` | how long one crawl of one scope may take before it is abandoned |

For deployments where the proxy sees nearly all writes, enable index-first
listings with `LIST_FALLBACK_TIMEOUT=0s`. Set `LIST_INDEX_INTERVAL=24h` and
`LIST_INDEX_MAX_AGE=48h` to replace any shorter settings already in use.

Startup refuses an index without `--list-fallback`, a `--list-index-max-age`
that is not longer than the interval, an interval under ten seconds, and a
scope named twice. It warns when the maximum age is shorter than interval
plus scan timeout, which can leave a scope without a usable inventory after a
slow crawl.

While a scope is being crawled, its new inventory is built next to the one in
use, so memory can briefly reach `--list-index-max-bytes` plus the inventory
being replaced. Pages of a crawl are buffered up to `--max-rewrite-body-size`
each.

## What it cannot see

The same as the listing fallback: writes that do not pass through this process
— another replica, another client, a lifecycle rule — can be missing from an
index page for up to `--list-index-max-age`. Each replica keeps and crawls its
own inventories; nothing is shared between replicas but the token key, and
nothing is persisted: a restart starts with none, and the first crawl starts
at once. Purging the cache (`POST /cache/purge`) empties the index too, and a
crawl running at the time does not publish.

## Observability

| Metric | |
| --- | --- |
| `s3proxy_cache_lookups_total{operation="ListObjects",result="index"}` | listings answered from the index |
| `s3proxy_list_index_generations`, `s3proxy_list_index_entries`, `s3proxy_list_index_bytes`, `s3proxy_list_index_capacity_bytes` | what the index holds |
| `s3proxy_list_index_crawls_total`, `s3proxy_list_index_crawl_failures_total` | crawls begun, and the ones that published nothing |
| `s3proxy_list_index_answers_total` | pages answered from an inventory |
| `s3proxy_list_index_refusals_total` | pages not answered because a write may have changed them |
| `s3proxy_list_index_dirty_keys` | written keys the inventories do not reflect yet |

A failed crawl is logged as a warning with its reason. A page the index would
not answer is logged at debug level.
