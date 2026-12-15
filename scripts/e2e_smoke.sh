#!/usr/bin/env bash
#
# vectum E2E smoke test.
#
# Builds the erlang-shipment, starts a real HTTP destination (python3) on an
# ephemeral port, starts vectum with a temp config + temp SQLite DB, POSTs an
# event, and asserts end-to-end that:
#   - vectum answers /ready and accepts the POST with 202
#   - the destination received the envelope carrying x-event-id/idempotency-key
#   - the delivery row in SQLite is 'succeeded'
#   - /metrics reports deliveries_success_total >= 1
#
# Self-contained: requires only `gleam` and `python3` in PATH. Uses temp dirs,
# traps cleanup, and exits non-zero on any failure. Runnable locally.
#
# The destination writes its own PID to a file because on macOS `python3` may
# be a launcher wrapper, so `$!` is not always the PID of the actual Python
# server. Cleanup kills the PID from that file (and the job PID as fallback).
# captured.json is written atomically, and the DB/metrics assertions poll with
# a bounded timeout instead of racing the delivery worker.
#
# Note: runs via `gleam export erlang-shipment` + `entrypoint.sh run` (not the
# escript) because the esqlite NIF is only resolvable when priv/ dirs sit
# alongside the ebin dirs in the shipment layout.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

# --- temp workspace ---------------------------------------------------------
WORK="$(mktemp -d)"
CONFIG="$WORK/router.toml"
DB="$WORK/router.db"
DEST_READY="$WORK/dest.ready"
DEST_PIDFILE="$WORK/dest.pid"
DEST_LOG="$WORK/dest.log"
VECTUM_LOG="$WORK/vectum.log"

cleanup() {
  set +e
  if [[ -n "${VECTUM_PID:-}" ]] && kill -0 "$VECTUM_PID" 2>/dev/null; then
    kill -TERM "$VECTUM_PID" 2>/dev/null
    wait "$VECTUM_PID" 2>/dev/null
  fi
  local real_dest_pid=""
  if [[ -f "$DEST_PIDFILE" ]]; then
    real_dest_pid="$(cat "$DEST_PIDFILE" 2>/dev/null || true)"
  fi
  for candidate in "$real_dest_pid" "${DEST_PID:-}"; do
    if [[ -n "$candidate" ]] && kill -0 "$candidate" 2>/dev/null; then
      kill -TERM "$candidate" 2>/dev/null
    fi
  done
  if [[ -n "$real_dest_pid" ]]; then
    for _ in $(seq 1 40); do
      kill -0 "$real_dest_pid" 2>/dev/null || break
      sleep 0.05
    done
    if kill -0 "$real_dest_pid" 2>/dev/null; then
      kill -KILL "$real_dest_pid" 2>/dev/null
    fi
  fi
  if [[ -n "${DEST_PID:-}" ]]; then
    wait "$DEST_PID" 2>/dev/null
  fi
  rm -rf "$WORK"
}
trap cleanup EXIT

fail() {
  echo "E2E FAIL: $*" >&2
  echo "--- vectum.log ---" >&2
  tail -n 40 "$VECTUM_LOG" >&2 || true
  echo "--- dest.log ---" >&2
  tail -n 40 "$DEST_LOG" >&2 || true
  exit 1
}

# --- build ------------------------------------------------------------------
echo ">> gleam export erlang-shipment"
gleam export erlang-shipment >/dev/null
ENTRYPOINT="$ROOT/build/erlang-shipment/entrypoint.sh"

# --- ephemeral ports --------------------------------------------------------
# Pick free ports for both the destination and vectum.
DEST_PORT="$(python3 - <<'PY'
import socket
s = socket.socket()
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
s.close()
PY
)"
VECTUM_PORT="$(python3 - <<'PY'
import socket
s = socket.socket()
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
s.close()
PY
)"

# --- HTTP destination (python3) ---------------------------------------------
# Responds 200 to POST, writes captured.json atomically, writes its own PID so
# cleanup can terminate the real Python process, and prints "ready" once
# listening.
cat >"$WORK/dest.py" <<'PY'
import http.server
import json
import os
import tempfile

WORK = os.environ["WORK"]
CAPTURED = os.path.join(WORK, "captured.json")
READY = os.path.join(WORK, "dest.ready")
PIDFILE = os.path.join(WORK, "dest.pid")
PORT = int(os.environ["DEST_PORT"])


def write_atomic(path, text):
    directory = os.path.dirname(path) or "."
    fd, tmp = tempfile.mkstemp(prefix=".tmp.", dir=directory)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(text)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


class H(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _handle(self):
        length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(length).decode("utf-8", "replace")
        rec = {
            "method": self.command,
            "path": self.path,
            "user-agent": self.headers.get("user-agent"),
            "x-event-id": self.headers.get("x-event-id"),
            "idempotency-key": self.headers.get("idempotency-key"),
            "body": body,
        }
        write_atomic(CAPTURED, json.dumps(rec))
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"ok")

    do_POST = _handle
    do_GET = _handle


with open(PIDFILE, "w", encoding="utf-8") as f:
    f.write(str(os.getpid()))

httpd = http.server.ThreadingHTTPServer(("127.0.0.1", PORT), H)
write_atomic(READY, "ready")
print(f"destination listening on {PORT}", flush=True)
httpd.serve_forever()
PY

WORK="$WORK" DEST_PORT="$DEST_PORT" python3 "$WORK/dest.py" >>"$DEST_LOG" 2>&1 &
DEST_PID=$!

for _ in $(seq 1 100); do
  [[ -f "$DEST_READY" ]] && break
  sleep 0.05
done
[[ -f "$DEST_READY" ]] || fail "destination did not become ready"

# --- vectum config ----------------------------------------------------------
cat >"$CONFIG" <<TOML
[server]
host = "127.0.0.1"
port = $VECTUM_PORT
max_body_bytes = 1048576

[storage]
path = "$DB"

[[sources]]
name = "internal"
type_from_json = "type"

[[destinations]]
name = "echo"
type = "http"
url = "http://127.0.0.1:$DEST_PORT/events"

[[routes]]
name = "internal-all"
source = "internal"
event = "*"
destinations = ["echo"]

[delivery]
max_attempts = 8
timeout_ms = 5000
initial_backoff_ms = 100
max_backoff_ms = 2000
jitter = false
TOML

echo ">> starting vectum on 127.0.0.1:$VECTUM_PORT (config: $CONFIG)"
"$ENTRYPOINT" run run --config "$CONFIG" >>"$VECTUM_LOG" 2>&1 &
VECTUM_PID=$!

# --- wait for /ready --------------------------------------------------------
http_get_status() {
  python3 - "$1" <<'PY'
import sys
import urllib.request

try:
    with urllib.request.urlopen(sys.argv[1], timeout=1) as response:
        print(response.status)
except Exception:
    print(0)
PY
}

READY=0
for _ in $(seq 1 100); do
  if [[ "$(http_get_status "http://127.0.0.1:$VECTUM_PORT/ready")" == "200" ]]; then
    READY=1
    break
  fi
  kill -0 "$VECTUM_PID" 2>/dev/null || fail "vectum exited before /ready"
  sleep 0.05
done
[[ "$READY" -eq 1 ]] || fail "vectum never became ready"

echo ">> POST event"
RESP="$(python3 - "$VECTUM_PORT" "$WORK/post.body" <<'PY'
import sys
import urllib.error
import urllib.request

port, out = sys.argv[1], sys.argv[2]
request = urllib.request.Request(
    f"http://127.0.0.1:{port}/events/internal",
    data=b'{"type":"ping","payload":{"n":1}}',
    headers={"Content-Type": "application/json"},
    method="POST",
)
try:
    with urllib.request.urlopen(request, timeout=5) as response:
        status, body = response.status, response.read()
except urllib.error.HTTPError as error:
    status, body = error.code, error.read()
except Exception as error:
    status, body = 0, str(error).encode("utf-8")
with open(out, "wb") as f:
    f.write(body)
print(status)
PY
)"
[[ "$RESP" == "202" ]] || fail "expected 202, got $RESP: $(cat "$WORK/post.body" 2>/dev/null)"
echo "   202 accepted"

# --- wait for destination delivery ------------------------------------------
DELIVERED=0
for _ in $(seq 1 100); do
  if [[ -f "$WORK/captured.json" ]]; then
    DELIVERED=1
    break
  fi
  sleep 0.05
done
[[ "$DELIVERED" -eq 1 ]] || fail "destination never received the envelope"

echo ">> verifying destination capture"
python3 - "$WORK/captured.json" <<'PY'
import json, sys
rec = json.load(open(sys.argv[1]))
assert rec["method"] == "POST", rec
assert rec.get("user-agent") == "vectum/0.1.0", f"unexpected user-agent: {rec.get('user-agent')}"
assert rec["x-event-id"], "missing x-event-id header"
assert rec["idempotency-key"], "missing idempotency-key header"
assert rec["x-event-id"] == rec["idempotency-key"], "idempotency-key != x-event-id"
assert rec["body"], "empty body"
print(f"   destination got x-event-id={rec['x-event-id']}")
PY

echo ">> verifying SQLite delivery row is succeeded"
python3 - "$DB" "$WORK/captured.json" <<'PY'
import json, sqlite3, sys, time
db, captured = sys.argv[1], sys.argv[2]
rec = json.load(open(captured))
event_id = rec["x-event-id"]
deadline = time.monotonic() + 10
rows = None
while True:
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=1)
    try:
        rows = con.execute(
            "select status from deliveries where event_id = ?",
            (event_id,),
        ).fetchall()
    finally:
        con.close()
    if rows and all(r[0] == "succeeded" for r in rows):
        break
    if time.monotonic() >= deadline:
        break
    time.sleep(0.05)
assert rows, f"no delivery row for event {event_id}"
assert all(r[0] == "succeeded" for r in rows), f"delivery not succeeded: {rows}"
print(f"   delivery row(s) succeeded: {rows}")
PY

echo ">> verifying /metrics"
python3 - "http://127.0.0.1:$VECTUM_PORT/metrics" <<'PY'
import re, sys, time, urllib.request

url = sys.argv[1]
deadline = time.monotonic() + 5
value = 0
while True:
    text = urllib.request.urlopen(url, timeout=5).read().decode()
    match = re.search(r"^deliveries_success_total\s+(\d+)", text, re.M)
    assert match, "deliveries_success_total not found in /metrics"
    value = int(match.group(1))
    if value >= 1 or time.monotonic() >= deadline:
        break
    time.sleep(0.05)
assert value >= 1, f"deliveries_success_total={value} < 1"
print(f"   deliveries_success_total={value}")
PY

echo "E2E OK: event delivered, DB row succeeded, metrics incremented"
