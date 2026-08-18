# HTTP read replica protocol

A read-only HTTP transport for Litestream's LTX store, plus a position
long-poll for `restore -f` followers.

Two components implement it:

- `httpfeed` — a read-only feed server over an existing **file** replica.
- `httpreplica` — a read-only `litestream.ReplicaClient` for `http`/`https`
  replica configs, implementing `litestream.PositionWaiter`.

Design invariants:

- Position notifications are advisory. They never carry page data and never
  advance follower state. The follower's periodic reconciliation owns
  correctness: the long-poll timeout IS the reconcile interval, and the
  follow loop reconciles after every wait regardless of how it returned.
- The server serves immutable LTX files from configured feeds only. Request
  paths never touch the filesystem without exact validation against the
  configured feed set and the strict LTX filename grammar.
- No mutation of any kind is reachable through the feed listener.
- All responses are discrete; there is no streaming connection anywhere.

## Feed identity

A feed's identity is configuration, not generated state. The server computes
one immutable effective ID at configuration load:

```
effective feed ID = configured feed-id, or the absolute source database path
```

The default is the cleaned absolute path of the configured `db` entry (the
main SQLite database whose WAL is replicated) after environment and home
expansion — an endpoint identity, not a history epoch. The value is opaque to
the protocol: non-empty printable ASCII, at most 512 bytes. No `feed-id`
file, follower sidecar, or other identity state is ever created.

Every response for a recognized feed — metadata, listings, files, ranges,
position long-polls (200 and 204), and errors — carries:

```
Litestream-Feed-Id: <effective-feed-id>
```

Client expectation:

- With a configured `feed-id`, that value is expected before the first
  request and survives client restarts through ordinary configuration.
- Without one, the first successful metadata response pins the server value
  in memory for that process lifetime only. A replacement identity is never
  learned after that.
- The identity header is validated before the response status or body is
  interpreted. A header that is present but different is **always fatal**
  (`litestream.ErrFeedIdentity` via `*litestream.FeedIdentityError`). A
  missing header is fatal only on 2xx responses; a non-2xx response without
  the header follows the ordinary retryable HTTP error path, so
  intermediary-generated errors cannot hard-kill a follower.

On a fatal identity error the follower exits: `restore -f` returns non-zero,
the follow loop stops, and the local database and `<db>-txid` sidecar remain
untouched. There is no automatic rebootstrap, stale-file rotation, or
recovery; replacing a history is an explicit operator action (configure a
new feed ID on both sides, reset the follower files, restore fresh).

## Authentication

Both sides require an explicit `auth: {type: none}` acknowledgment; there is
no default and no other mode. The transport (e.g. a private network) is the
entire security boundary.

## Endpoints

Base path per feed: `/v1/feeds/{feed}` where `{feed}` matches
`^[a-z0-9][a-z0-9-]{0,63}$` and must equal a configured feed name exactly.
Unknown feeds: `404` (no identity header possible). Any method other than
GET: `405`. Levels are integers `0..9` (9 = snapshot level). Errors are
`application/json`: `{"error": "<message>"}`, never containing filesystem
paths or credentials.

### `GET /v1/feeds/{feed}/meta`

```json
{"txid": "<16 hex>", "now": "<RFC3339 UTC>"}
```

`txid` is the max L0 TXID currently published (0 if none yet). The feed
identity is in the header only, not the body.

### `GET /v1/feeds/{feed}/ltx?level={level}&seek={txid}`

Lists LTX files at one level, sorted by `min_txid` ascending, skipping files
with `min_txid < seek` (identical semantics to the file backend's
`LTXFiles`). `seek` is optional 16-hex; absent means 0.

```json
{
  "level": 0,
  "truncated": false,
  "files": [
    {"level": 0, "min_txid": "<16 hex>", "max_txid": "<16 hex>",
     "size": 4096, "created_at": "<RFC3339 UTC>"}
  ]
}
```

`created_at` comes from the replica file's ModTime (preserved from the LTX
header). If more than the server's listing cap match (default 8192), the
first cap-many are returned with `"truncated": true`; the client logs a
warning and proceeds. An empty or missing level directory returns
`"files": []`, not 404.

### `GET /v1/feeds/{feed}/ltx/{level}/{min}-{max}.ltx`

Returns raw LTX bytes. The filename segment must satisfy `ltx.ParseFilename`
exactly — anything else is 404 without touching the filesystem. `Range` is
supported (`206` + `Content-Range`) — the page-index fetch requires it —
with stdlib `http.ServeContent` semantics: malformed or unsatisfiable ranges
get `416` (with a plain-text body, the one non-JSON error), conditional
requests are disabled (no ETag, zero modtime). Sends
`Cache-Control: public, max-age=31536000, immutable`. `404` when the file
does not exist (client maps to `os.ErrNotExist`).

### `GET /v1/feeds/{feed}/position?after={txid}&timeout={duration}`

Position long-poll. `after` and the 200 body are **unpadded** lowercase
hexadecimal TXIDs; everywhere else TXIDs stay fixed-width.

```http
HTTP/1.1 200 OK
Content-Type: text/plain
Cache-Control: no-store
Litestream-Feed-Id: <effective-feed-id>

67
```

- If the current position already exceeds `after`, respond immediately.
  Otherwise hold the request until it does, or answer `204 No Content`
  (identity header, no body) when `timeout` elapses.
- `timeout` is capped by the server (default 55s). Invalid `after` or
  `timeout` is a 400. Missing `after` means 0.
- Responses may be duplicated or raced; the TXID is advisory and only ever
  wakes reconciliation.
- Concurrent waiters per feed are bounded (default 64); excess requests get
  `503` and the follower degrades to plain interval waits.

## Server internals contract

- The server reads only through `file.ReplicaClient` rooted at the feed's
  configured replica path; it never lists or serves outside it.
- Position advance: a synchronous refresh on every meta and long-poll
  request plus a 1-second safety tick; a published position wakes all
  current long-poll waiters via a per-feed broadcast.
- Wildcard bind addresses (`0.0.0.0`, `::`, empty host) are refused at
  config validation unless `allow-public-bind: true` is set explicitly.
- No unbounded queues or per-request goroutines.

## Client internals contract

- Implements all `litestream.ReplicaClient` methods; `WriteLTXFile`,
  `DeleteLTXFiles`, `DeleteAll` return `ErrReadOnly` without any request.
- `OpenLTXFile` uses `Range` when offset/size are non-zero and requires
  `206` there (a `200` full-body response to a range request is an error);
  it limits the reader to `size` when set.
- `WaitPosition(ctx, after, wait)` issues one blocking GET to `position`
  with a request deadline of `wait` plus a small grace, so a hung server
  cannot stall the follow loop past one interval. A 200 parses one unpadded
  hex line; a 204 is a nil advance; a 503 degrades to a plain interval
  wait; transport errors make the follow loop sleep one interval before
  reconciling. `notify: false` disables the request entirely (plain
  interval waits).
- Default follow interval for HTTP replicas is 30s (`poll-interval`
  overrides); the long-poll keeps propagation latency low regardless.

## Configuration

Server (inside `litestream replicate`):

```yaml
feed:
  addr: "127.0.0.1:20203"
  feeds:
    - name: main
      db: /var/lib/app/source.db
      feed-id: users-v1 # optional; default /var/lib/app/source.db
      auth: { type: none }

dbs:
  - path: /var/lib/app/source.db
    replica:
      type: file
      path: /var/lib/litestream/app
```

Follower:

```yaml
dbs:
  - path: /var/lib/app/replica.db
    replica:
      type: http
      url: http://backend.internal:20203/v1/feeds/main
      feed-id: users-v1 # optional expected identity
      auth: { type: none }
      notify: true
      poll-interval: 30s
```

Or directly: `litestream restore -f -o replica.db -auth none
http://backend.internal:20203/v1/feeds/main`.
