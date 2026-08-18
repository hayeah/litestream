#!/usr/bin/env bash
# End-to-end proof of the HTTP read replica: a primary litestream process
# replicates a SQLite database to a local file replica and serves it as an
# HTTP feed; a follower process restore-follows over HTTP into a second
# database. A writer inserts rows and the script measures propagation
# latency from INSERT to visibility in the follower database.
#
# Usage: scripts/e2e-http-replica.sh [num_writes] [write_interval_sec]
set -euo pipefail

N=${1:-20}
INTERVAL=${2:-1}
PORT=${E2E_PORT:-20203}
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
WORK="$(mktemp -d /tmp/ls-http-e2e.XXXXXX)"
BIN="$WORK/litestream"

echo "workdir: $WORK"
cleanup() {
  kill "${FOLLOWER_PID:-0}" "${PRIMARY_PID:-0}" 2>/dev/null || true
  wait 2>/dev/null || true
}
trap cleanup EXIT

( cd "$ROOT" && go build -o "$BIN" ./cmd/litestream )

sqlite3 "$WORK/src.db" 'PRAGMA journal_mode=WAL; CREATE TABLE t(id INTEGER PRIMARY KEY, wrote_at REAL);'

cat > "$WORK/primary.yml" <<CFG
feed:
  addr: "127.0.0.1:$PORT"
  feeds:
    - name: main
      db: $WORK/src.db
      auth: { type: none }

dbs:
  - path: $WORK/src.db
    replica:
      type: file
      path: $WORK/replica
CFG

"$BIN" replicate -config "$WORK/primary.yml" >"$WORK/primary.log" 2>&1 &
PRIMARY_PID=$!

# Wait for the feed to serve metadata.
for i in $(seq 1 50); do
  if curl -fsS "http://127.0.0.1:$PORT/v1/feeds/main/meta" >/dev/null 2>&1; then break; fi
  sleep 0.2
  if ! kill -0 "$PRIMARY_PID" 2>/dev/null; then echo "primary died:"; tail -20 "$WORK/primary.log"; exit 1; fi
done
curl -fsS "http://127.0.0.1:$PORT/v1/feeds/main/meta"; echo

# Seed one row so the replica has content, then bootstrap the follower.
sqlite3 "$WORK/src.db" "INSERT INTO t(id, wrote_at) VALUES (0, $(python3 -c 'import time; print(time.time())'));"
sleep 2

"$BIN" restore -f -o "$WORK/follower.db" -auth none "http://127.0.0.1:$PORT/v1/feeds/main" >"$WORK/follower.log" 2>&1 &
FOLLOWER_PID=$!

# Wait for bootstrap.
for i in $(seq 1 100); do
  if [ -f "$WORK/follower.db" ] && [ "$(sqlite3 "file:$WORK/follower.db?mode=ro" 'SELECT COUNT(*) FROM t;' 2>/dev/null || echo '')" = "1" ]; then break; fi
  sleep 0.2
  if ! kill -0 "$FOLLOWER_PID" 2>/dev/null; then echo "follower died:"; tail -20 "$WORK/follower.log"; exit 1; fi
done
echo "follower bootstrapped"

# Write rows; measure propagation latency.
python3 - "$WORK" "$N" "$INTERVAL" <<'PY'
import sqlite3, sys, time

work, n, interval = sys.argv[1], int(sys.argv[2]), float(sys.argv[3])
src = sqlite3.connect(f"{work}/src.db")
src.execute("PRAGMA journal_mode=WAL")
lat = []
for i in range(1, n + 1):
    t0 = time.time()
    src.execute("INSERT INTO t(id, wrote_at) VALUES (?, ?)", (i, t0))
    src.commit()
    while True:
        try:
            ro = sqlite3.connect(f"file:{work}/follower.db?mode=ro", uri=True)
            row = ro.execute("SELECT id FROM t WHERE id=?", (i,)).fetchone()
            ro.close()
        except sqlite3.Error:
            row = None
        if row:
            lat.append(time.time() - t0)
            break
        if time.time() - t0 > 40:
            print(f"FAIL: row {i} not visible after 40s")
            sys.exit(1)
        time.sleep(0.05)
    print(f"row {i}: {lat[-1]*1000:.0f} ms")
    time.sleep(interval)

lat.sort()
p50 = lat[len(lat)//2]; mx = lat[-1]
print(f"\nrows: {len(lat)}  p50: {p50*1000:.0f} ms  max: {mx*1000:.0f} ms")
if mx > 35:
    print("FAIL: max latency exceeds the 30s+5s reconcile bound")
    sys.exit(1)
print("PASS" if mx <= 5 else "PASS (within reconcile bound; long-poll latency above 5s target)")
PY

echo "--- follower log tail ---"; tail -5 "$WORK/follower.log"
echo "--- request count on quiet feed (sanity) ---"
grep -c "GET /v1/feeds" "$WORK/primary.log" 2>/dev/null || true
