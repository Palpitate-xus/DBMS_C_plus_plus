#!/bin/bash
# Soak / load test for DBMS_C_plus_plus.
#
# Runs ONE dbms_main --server process (the real concurrency architecture:
# one process, thread-per-connection) and drives it with N concurrent
# PostgreSQL-wire-protocol clients (scripts/soak_client.py), each looping a
# mixed INSERT/SELECT/UPDATE/DELETE workload on its own key range for the
# configured duration.
#
# Every statement must succeed and affect exactly the expected rows. Check
# all columns against the acknowledged workload before stopping the server,
# on restart, and after an explicit CHECKPOINT and a second restart.
# tests/crash_matrix_test.sh covers abrupt process termination separately.
#
# Usage:
#   scripts/soak.sh [duration-seconds] [clients]
#   DURATION=1800 CLIENTS=8 scripts/soak.sh
#   PORT=15432 scripts/soak.sh 60 4
#
# Defaults: 1800s (30 min), 6 clients. Example of a short run:
#   scripts/soak.sh 60 4

set -euo pipefail
ulimit -c 0

SRC_DIR="$(cd "$(dirname "$0")/.." && pwd)"
DBMS_MAIN="${DBMS_MAIN:-${SRC_DIR}/dbms_main}"
DURATION="${DURATION:-${1:-1800}}"
CLIENTS="${CLIENTS:-${2:-6}}"
# The server must confirm listening on its own port before workers start.
if [[ -z "${PORT:-}" ]]; then
    PORT="$(python3 - <<'PYEOF'
import socket
with socket.socket() as sock:
    sock.bind(("127.0.0.1", 0))
    print(sock.getsockname()[1])
PYEOF
)"
fi

if [ ! -x "$DBMS_MAIN" ]; then
    echo "[soak] dbms_main not found at $DBMS_MAIN" >&2
    exit 2
fi

if ! [[ $DURATION =~ ^[1-9][0-9]*$ && $CLIENTS =~ ^[1-9][0-9]*$ ]]; then
    echo "[soak] duration and client count must be positive integers" >&2
    exit 2
fi
DBMS_MAIN="$(realpath "$DBMS_MAIN")"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/dbms_soak.XXXXXX")"
export DBMS_DATA_DIR="$WORK"
SERVER_PID=""
cleanup() {
    # Only stop processes launched by this shell. A port number cannot
    # establish ownership if bind failed or two tests chose the same port.
    local pid
    for pid in $(jobs -pr); do
        kill -KILL "$pid" 2>/dev/null || true
        wait "$pid" 2>/dev/null || true
    done
    if [ "${SOAK_KEEP_DIR:-0}" != "1" ]; then rm -rf -- "$WORK"; fi
}
trap cleanup EXIT
trap 'exit 130' INT TERM

echo "[soak] dbms_main:  $DBMS_MAIN"
echo "[soak] duration:   ${DURATION}s"
echo "[soak] clients:    $CLIENTS"
echo "[soak] port:       $PORT"
echo "[soak] workdir:    $WORK"

# --- cluster setup ---------------------------------------------------------
mkdir -p "$WORK/info/pg_catalog"
python3 - "$WORK" <<'PYEOF'
import base64, hashlib, hmac, sys, os
root = sys.argv[1]
def verifier(password, salt=b"0123456789abcdef", iterations=4096):
    salted = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, iterations)
    ck = hmac.new(salted, b"Client Key", hashlib.sha256).digest()
    sk = hmac.new(salted, b"Server Key", hashlib.sha256).digest()
    return "SCRAM-SHA-256$%d:%s$%s:%s" % (iterations, base64.b64encode(salt).decode(), base64.b64encode(hashlib.sha256(ck).digest()).decode(), base64.b64encode(sk).decode())
os.makedirs(os.path.join(root, "info/pg_catalog"), exist_ok=True)
open(os.path.join(root, "info/pg_catalog/pg_authid.cat"), "w").write(
    '10,"admin",t,t,t,t,t,f,f,-1,"%s",""\n' % verifier("admin"))
open(os.path.join(root, "info/tlist.lst"), "wb").close()
# HBA: the network layer consults pg_hba.conf to decide the auth method;
# without an entry the server stalls the connection pre-auth.
with open(os.path.join(root, "pg_hba.conf"), "w") as hba:
    hba.write("host all admin 127.0.0.1/32 scram-sha-256\n")
PYEOF

(cd "$WORK" && printf 'admin admin\nCREATE DATABASE soakdb;\nexit\n' \
    | timeout 60 "$DBMS_MAIN" > "$WORK/setup.log" 2>&1) || {
    echo "[soak] FATAL: database setup failed"; tail -5 "$WORK/setup.log"; exit 1; }

# All workers use the same server. Finish schema creation before the first
# query so a worker cannot race the CREATE TABLE statement.
client=(python3 "$SRC_DIR/scripts/soak_client.py" --port "$PORT" --db soakdb)
start_server() {
    local log="$WORK/server_$1.log"
    (cd "$WORK" && exec "$DBMS_MAIN" --data-dir "$WORK" --server "$PORT" --insecure >"$log" 2>&1) &
    SERVER_PID=$!
    for _ in $(seq 1 300); do
        if ! kill -0 "$SERVER_PID" 2>/dev/null; then break; fi
        if grep -qi 'listening' "$log" 2>/dev/null; then return; fi
        sleep 0.1
    done
    echo "[soak] server failed to start" >&2
    tail -10 "$log" >&2
    return 1
}

stop_server() {
    local status=0
    kill -TERM "$SERVER_PID"
    for _ in $(seq 1 300); do
        if ! kill -0 "$SERVER_PID" 2>/dev/null; then
            wait "$SERVER_PID" || status=$?
            SERVER_PID=""
            if [ "$status" -eq 0 ] || [ "$status" -eq 143 ]; then return 0; fi
            echo "[soak] unexpected server exit $status" >&2
            return 1
        fi
        sleep 0.1
    done
    echo "[soak] server shutdown timed out" >&2
    return 1
}

start_server load
"${client[@]}" --bootstrap-sql "CREATE TABLE soak_t (id BIGINT PRIMARY KEY, worker INT, seq INT, payload VARCHAR(64)); CREATE INDEX soak_idx ON soak_t (worker)"
declare -a CPIDS=()
for i in $(seq 1 "$CLIENTS"); do
    "${client[@]}" --worker "$i" --duration "$DURATION" \
        > "$WORK/client_$i.json" 2> "$WORK/client_$i.err" &
    CPIDS+=($!)
done
for i in "${!CPIDS[@]}"; do
    if ! wait "${CPIDS[$i]}"; then
        echo "[soak] worker $((i+1)) failed" >&2
        tail -10 "$WORK/client_$((i+1)).err" >&2
        exit 1
    fi
done

verify=(--verify-dir "$WORK" --clients "$CLIENTS")
echo "[soak] checking all live rows"
"${client[@]}" "${verify[@]}"
stop_server
start_server recovery
echo "[soak] checking recovered rows before checkpoint"
"${client[@]}" "${verify[@]}" --checkpoint
stop_server
start_server checkpoint
echo "[soak] checking rows after checkpoint and restart"
"${client[@]}" "${verify[@]}"
stop_server
echo "[soak] RESULT: PASS (duration=${DURATION}s clients=$CLIENTS)"
