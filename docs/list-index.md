# List index

The [listing fallback](listing-fallback.md) answers a listing the object store
does not answer with the object store's last answer to *the same* listing. That
covers a client that lists the same prefixes over and over. It does not cover
the workflow that matters most in an outage: a client that opens a sub-folder
nobody listed before, or pages further than anybody paged before.

The index learns a prefix when a client LIST gets a complete `ListObjectsV2`
answer from the object store. It keeps that inventory in memory for
`--list-index-max-age` (the TTL). It never lists on startup or on a schedule,
and never fetches missing pages. It needs `--list-fallback` for write tracking
and is enabled by one or more `--list-index-scope` flags.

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
authorization still apply. The proxy trusts its inventory until it expires,
so upstream-side changes, including access changes, are not discovered by
those requests. If the index cannot answer, the listing goes upstream, and a
remembered exact answer is available on upstream failure.

A page answered from the index carries `X-Cache: INDEX` and an `Age` header
measured from the live listing's start, even for pages with optimistic updates.
The access log records `cache=index`.

It answers `ListObjectsV2` (`list-type=2`) only, with `prefix`, `delimiter`
(any string), `max-keys` (capped at 1000), `start-after`, `encoding-type=url`,
`fetch-owner`, and the index's own continuation tokens. It does not answer
ListObjects v1 (`marker`), and it never answers a page continued from a token
the object store minted: those are opaque, and the index does not guess which
key one stands for.

## What a page contains

The same document the object store would have sent, built from what the live listing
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

A configured scope is an allowlist for learning. A narrower prefix is learned
only after a successful, complete, ungrouped `ListObjectsV2` response for that
prefix. Delimiter listings, truncated responses, continuations, and requests
starting after a key cannot establish complete coverage. They can still be
remembered as exact answers by the listing fallback. A complete empty result
is a valid inventory.

## Consistency and TTL

- A learned inventory expires 24 hours after the source request started by
  default. Index hits and writes do not extend its TTL. After expiry, the
  next client LIST goes upstream and can repopulate the prefix. A cold or
  restarted proxy starts empty. Untouched prefixes cause no S3 calls.
- Confirmed single-object PUT and DELETE responses update existing covering
  inventories immediately. PUT uses the accepted upload size, response ETag,
  approximate modification time from the response Date, and STANDARD storage
  unless the store reports another class. A page requesting an unknown owner
  goes upstream. DELETE removes the key.
- Concurrent or ambiguous writes, copies, batch deletes, multipart
  completions and repairs can leave individual keys dirty. Affected pages go
  upstream until a complete live listing reestablishes coverage. Confirmed
  writes that overlap a live listing are replayed before it is published.
- A definitive upstream 403 or 404 for an eligible live LIST discards
  overlapping inventories. That prefix remains unavailable from the index
  until the refusal expires or a complete listing of it succeeds. Writes
  outside the proxy and provider-side
  changes can be invisible until the existing inventory expires.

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
| `--list-index-max-age` (`LIST_INDEX_MAX_AGE`) | `24h` | TTL measured from the start of the source listing |

The previous `--list-index-interval` and `--list-index-scan-timeout` flags
and their environment variables are accepted for configuration compatibility
and ignored. Set `LIST_FALLBACK_TIMEOUT=0s` to prefer the index when it has a
usable page. Existing background refreshes of exact listing answers are
controlled separately by `LIST_FALLBACK_REFRESH_DELAY`.

## Observability

| Metric | |
| --- | --- |
| `s3proxy_cache_lookups_total{operation="ListObjects",result="index"}` | listings answered from the index |
| `s3proxy_list_index_generations`, `s3proxy_list_index_entries`, `s3proxy_list_index_bytes`, `s3proxy_list_index_capacity_bytes` | what the index holds |
| `s3proxy_list_index_learned_total` | complete live listings published to the index |
| `s3proxy_list_index_answers_total` | pages answered from an inventory |
| `s3proxy_list_index_refusals_total` | pages not answered because a write may have changed them |
| `s3proxy_list_index_dirty_keys` | written keys the inventories do not reflect yet |

When the index serves a fallback response after an upstream failure, the reason is logged.
