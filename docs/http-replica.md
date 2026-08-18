# HTTP read replica protocol

A read-only transport for Litestream's LTX store, plus an advisory
Server-Sent-Events notification stream for `restore -f` followers.

Two components implement it:

- `httpfeed` — a read-only feed server over an existing **file** replica.
- `httpreplica` — a `litestream.ReplicaClient` (reads only) registered for
  `http` and `https` URLs, implementing `litestream.PositionNotifier`.

Design invariants:

- Notifications are advisory. They never carry page data and never advance
  follower state. The follower's periodic reconciliation owns correctness;
  if every event is dropped, the follower still converges.
- The server serves immutable LTX files from configured feeds only. Request
  paths never touch the filesystem without exact validation against the
  configured feed set and the strict LTX filename grammar.
- No mutation of any kind is reachable through the feed listener.

## Feed identity

Each feed has an opaque `feed_id`: 32 lowercase hex characters (16 random
bytes), generated when the feed first serves an LTX history and persisted at
`<replica-root>/feed-id`. It survives process restarts. A deliberate history
reset replaces the file before serving new files.

Every HTTP response (including errors and the SSE stream) carries:

```
Litestream-Feed-Id: <32 hex>
```

The client pins the identity at `Init` and compares on every response. On
mismatch it returns `*ErrFeedChanged` (which wraps
`litestream.ErrReplicaInvalidated`), causing the follower to stop applying
and rebootstrap. The follower also persists the pinned identity in a
`<db>-feed` sidecar beside the existing `<db>-txid` sidecar.

## Authentication

Both sides require an explicit auth mode; there is no default and a missing
mode fails configuration validation.

- `none` — no application credential. The server logs one startup warning per
  feed and sets `litestream_http_feed_auth_mode_info{mode="none"}`.
- `bearer` — requests carry `Authorization: Bearer <token>`. The server holds
  a JSON digest file `{"digests": ["<sha256 hex>", ...]}` and compares
  `sha256(token)` in constant time. Missing/invalid tokens get `401` with a
  `WWW-Authenticate: Bearer` header. Applies uniformly to every endpoint,
  including SSE and range requests. Raw tokens never appear in logs, errors,
  or metrics.

## Endpoints

Base path per feed: `/v1/feeds/{feed}` where `{feed}` matches
`^[a-z0-9][a-z0-9-]{0,63}$` and must equal a configured feed name exactly.
Unknown feeds: `404`. Any method other than GET (and HEAD where meaningful):
`405`. Levels are integers `0..9` (9 = snapshot level).

### `GET /v1/feeds/{feed}/meta`

```json
{"feed_id": "<32 hex>", "txid": "<16 hex>", "now": "<RFC3339 UTC>"}
```

`txid` is the max L0 TXID currently published (0 if none yet).

### `GET /v1/feeds/{feed}/ltx?level={level}&seek={txid}`

Lists LTX files at one level, sorted by `min_txid` ascending, skipping files
with `min_txid < seek` (identical semantics to the file backend's
`LTXFiles`). `seek` is optional 16-hex; absent means 0.

```json
{
  "feed_id": "<32 hex>",
  "level": 0,
  "truncated": false,
  "files": [
    {"level": 0, "min_txid": "<16 hex>", "max_txid": "<16 hex>",
     "size": 4096, "created_at": "<RFC3339 UTC>"}
  ]
}
```

`created_at` comes from the replica file's ModTime (which the file backend
preserves from the LTX header via Chtimes), so it satisfies both
`useMetadata` modes. If more than the server's listing cap match, the first
cap-many are returned with `"truncated": true`; the client logs a warning and
proceeds (a follower re-reconciles; truncation never silently ends a level's
history mid-plan without the flag).

An empty or missing level directory returns `"files": []`, not 404.

### `GET /v1/feeds/{feed}/ltx/{level}/{min}-{max}.ltx`

Returns raw LTX bytes. The filename segment must satisfy
`ltx.ParseFilename` exactly (16-hex min, 16-hex max) — anything else is 404
without touching the filesystem. Supports:

- single-part `Range` (`206`, `Content-Range`), rejects multipart ranges
  (`416` for unsatisfiable);
- strong `ETag: "<level>-<min>-<max>-<size>"` and `If-None-Match` (`304`);
- `Cache-Control: public, max-age=31536000, immutable`;
- `404` when the file does not exist (client maps to `os.ErrNotExist`).

### `GET /v1/feeds/{feed}/events?after={txid}`

`text/event-stream`. Response headers additionally include
`Cache-Control: no-store` and `X-Accel-Buffering: no`.

- If the current published TXID is newer than `after`, one `position` event
  is emitted immediately on connect.
- Thereafter, a `position` event is emitted only after the corresponding LTX
  file is fully published and readable through the file replica.
- A comment heartbeat (`:hb`) is written at least every 15 seconds when idle.
- `Last-Event-ID` is accepted for resume, but the `after` query parameter
  always wins when both are present.
- Events may be duplicated, coalesced, or lost; they carry no data needed
  for correctness.

Event framing:

```
id: <feed_id>:<16-hex txid>
event: position
data: {"feed_id":"<32 hex>","txid":"<16 hex>"}

```

### Errors

Non-2xx responses are `application/json`: `{"error": "<message>"}`. Messages
never contain filesystem paths, tokens, or query credentials.

## Server internals contract

- The server reads only through `file.ReplicaClient` rooted at the feed's
  configured replica path; it never lists or serves outside it.
- Position advance: an fsnotify watch on the L0 directory
  (`litestream.LTXLevelDir(root, 0)`) plus a 5s safety tick trigger a
  listing; if the max L0 TXID advanced, publish to SSE subscribers. The L0
  directory may not exist yet at startup — retry via the safety tick.
- Subscriber channels are buffered(1) and coalesce by dropping when full.
- Bounds: per-feed max concurrent event streams (default 64; excess gets
  `503`), listing cap (default 8192 entries), and no unbounded queues or
  goroutines per request.
- Wildcard bind addresses (`0.0.0.0`, `::`, empty host) are refused at
  config validation unless `allow-public-bind: true` is set explicitly.

## Client internals contract

- Implements all `litestream.ReplicaClient` methods; `WriteLTXFile`,
  `DeleteLTXFiles`, `DeleteAll` return `ErrReadOnly` without any request.
- `Init` GETs `meta`, validates the auth mode is set (`none` or `bearer`),
  and pins `feed_id`.
- `LTXFiles` decodes the listing into `[]*ltx.FileInfo` and returns
  `ltx.NewFileInfoSliceIterator(infos)`.
- `OpenLTXFile` uses `Range` when offset/size are non-zero and requires
  `206` there (a `200` full-body response to a range request is an error);
  it limits the reader to `size` when set.
- `Positions` runs a single goroutine: connect SSE with `after=<after()>`,
  forward parsed `position` events into the coalescing channel, reconnect
  with capped exponential backoff plus jitter (500ms initial, 30s cap),
  close the channel on ctx cancellation. Feed-identity verification happens
  in the read path (headers), not in the notifier — the notifier stays dumb.
- Default HTTP client: explicit connect/header timeouts; no overall request
  timeout on the SSE stream or large file GETs (context governs those).

## Metrics

Server (per feed label where applicable): `litestream_http_feed_position_txid`,
`litestream_http_feed_event_connections`, `litestream_http_feed_events_total`,
`litestream_http_feed_requests_total`, `litestream_http_feed_response_bytes_total`,
`litestream_http_feed_auth_failures_total`, `litestream_http_feed_auth_mode_info`.

Client: `litestream_http_follow_remote_txid`, `litestream_http_follow_stream_connected`,
`litestream_http_follow_reconnects_total`.

Labels are bounded values only — never TXIDs, URLs, filenames, tokens, or
error text.
