#!/bin/bash
# Crash-recovery matrix test for DBMS_C_plus_plus.
#
# Spawns real dbms_main processes, drives them through SQL piped on stdin,
# and SIGKILLs them at defined moments.  Every case then verifies that a
# successor process can open the database, that committed rows are present,
# and that uncommitted work is absent (atomicity) — the crash-recovery
# contract.
#
# Matrix axes:
#   workload : wal-insert           — plain INSERTs inside BEGIN..COMMIT
#              tde-insert           — same under a TDE keyring
#              ddl-mixed            — DDL + DML interleaved
#              connection-pool      — CLI with transaction pooling configured
#   kill at  : mid-transaction      — killed with the txn open
#              post-commit          — killed right after COMMIT output
#              post-checkpoint      — killed after CHECKPOINT
#
# Usage: tests/crash_matrix_test.sh [path-to-dbms_main]
# Exit 0 only when every combination passes.

set -u

SRC_DIR="$(cd "$(dirname "$0")/.." && pwd)"
DBMS_MAIN="${1:-${SRC_DIR}/dbms_main}"
export DBMS_COMPATIBILITY_MODE=extended

if [ ! -x "$DBMS_MAIN" ]; then
    echo "[crash-matrix] dbms_main not found at $DBMS_MAIN" >&2
    exit 2
fi

DBMS_MAIN="$(realpath "$DBMS_MAIN")" || exit 2
WORK="$(mktemp -d /tmp/dbms_crash_matrix.XXXXXX)" || exit 2
active_child=""
cleanup_work() {
    if [ -n "$active_child" ]; then
        kill -9 "$active_child" 2>/dev/null
        wait "$active_child" 2>/dev/null
    fi
    if [ "${DBMS_CRASH_MATRIX_KEEP_WORK:-0}" = "1" ]; then
        echo "[crash-matrix] preserved workdir: $WORK"
    else
        rm -rf "$WORK"
    fi
}
trap cleanup_work EXIT

PASS=0
FAIL=0
declare -a RESULTS

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

setup_auth() {
    mkdir -p "$1/info/pg_catalog"
    python3 - "$1" <<'PYEOF'
import base64, hashlib, hmac, sys
root = sys.argv[1]
def verifier(password, salt=b"0123456789abcdef", iterations=4096):
    salted = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, iterations)
    ck = hmac.new(salted, b"Client Key", hashlib.sha256).digest()
    sk = hmac.new(salted, b"Server Key", hashlib.sha256).digest()
    return "SCRAM-SHA-256$%d:%s$%s:%s" % (iterations, base64.b64encode(salt).decode(), base64.b64encode(hashlib.sha256(ck).digest()).decode(), base64.b64encode(sk).decode())
import os
os.makedirs(os.path.join(root, "info/pg_catalog"), exist_ok=True)
open(os.path.join(root, "info/pg_catalog/pg_authid.cat"), "w").write(
    '10,"admin",t,t,t,t,t,f,f,-1,"%s",""\n' % verifier("admin"))
open(os.path.join(root, "info/tlist.lst"), "wb").close()
PYEOF
}

# The CLI flushes each command acknowledgement. Read the actual sequence,
# including both commits, so a slow insert cannot move the crash point.
expect_line() {
    local expected="$1" line
    if ! IFS= read -r -t 60 -u 8 line; then
        echo "[crash-matrix] CLI stopped or timed out waiting for '$expected'"
        return 1
    fi
    printf '%s\n' "$line" >> "$dir/out.log"
    if [ "$line" != "$expected" ]; then
        echo "[crash-matrix] expected '$expected', received '$line'"
        return 1
    fi
}

drive_to_crash_point() {
    local workload="$1" killat="$2" payload=committed-late
    if [ "$workload" = "tde-insert" ]; then
        expect_line "TDE enabled (keyring $dir/master.key)" || return 1
    fi
    expect_line "login" || return 1
    printf 'admin admin\nUSE DATABASE crashdb\n' >&9
    expect_line "successfully login" && expect_line "set Database to crashdb" || return 1
    if [ "$workload" = "ddl-mixed" ]; then
        printf 'CREATE INDEX crash_idx ON crash_t (payload)\n' >&9
        expect_line "CREATE INDEX succeeded" || return 1
    fi
    printf "BEGIN\nINSERT INTO crash_t VALUES (1, 'committed-early')\nCOMMIT\n" >&9
    expect_line "Transaction started" && expect_line "1 row(s) inserted" &&
        expect_line "Transaction committed" || return 1
    if [ "$killat" = "mid-transaction" ]; then payload=uncommitted-must-vanish; fi
    printf "BEGIN\nINSERT INTO crash_t VALUES (2, '%s')\n" "$payload" >&9
    expect_line "Transaction started" && expect_line "1 row(s) inserted" || return 1
    if [ "$killat" != "mid-transaction" ]; then
        printf 'COMMIT\n' >&9
        expect_line "Transaction committed" || return 1
    fi
    if [ "$killat" = "post-checkpoint" ]; then
        printf 'CHECKPOINT\n' >&9
        expect_line "Checkpoint completed" || return 1
    fi
}

# Check the whole result, including the first commit, unexpected extra
# rows, duplicate recovery and a missing/failed SELECT.
verify() {
    local dir="$1" killat="$2" result expected actual
    if ! result="$(cd "$dir" && printf 'admin admin\nUSE DATABASE crashdb;\nSELECT id, payload FROM crash_t ORDER BY id;\nexit\n' \
              | timeout 60 "$DBMS_MAIN" -D "$dir" 2>&1)"; then
        echo "[crash-matrix] restart process failed"
        echo "$result" | tail -5
        return 1
    fi
    expected=$'id payload\n1 committed-early'
    if [ "$killat" != "mid-transaction" ]; then expected+=$'\n2 committed-late'; fi
    actual="$(printf '%s\n' "$result" | sed 's/[[:space:]]*$//; /^id payload$/,$!d')"
    if [ "$actual" != "$expected" ]; then
        echo "[crash-matrix] unexpected recovered rows, expected:"
        echo "$expected"
        echo "[crash-matrix] received:"
        echo "$result"
        return 1
    fi
}

run_case() {
    local workload="$1" killat="$2"
    local tag="${workload}+${killat}"
    local dir="$WORK/${workload}_${killat}"
    mkdir -p "$dir"
    setup_auth "$dir"

    # TDE workload arms the keyring via dbms.conf.
    if [ "$workload" == "tde-insert" ]; then
        echo "tde_keyring=${dir}/master.key" > "$dir/dbms.conf"
    fi
    # Connection-pool workload runs with pooling armed.
    if [ "$workload" == "connection-pool" ]; then
        printf 'pool_mode=transaction\npool_size=4\n' > "$dir/dbms.conf"
    fi

    local setup_sql='admin admin
CREATE DATABASE crashdb;
USE DATABASE crashdb;
CREATE TABLE crash_t (id INT PRIMARY KEY, payload VARCHAR(64));'
    if ! (cd "$dir" && printf '%s\nexit\n' "$setup_sql" | timeout 60 "$DBMS_MAIN" -D "$dir" > setup.log 2>&1) ||
            ! grep -Fxq "CREATE TABLE succeeded" "$dir/setup.log"; then
        RESULTS+=("FAIL $tag (setup)"); FAIL=$((FAIL+1)); return
    fi

    local reached=0 status
    mkfifo "$dir/in.fifo" "$dir/out.fifo" || exit 2
    ( cd "$dir" && exec "$DBMS_MAIN" -D "$dir" < "$dir/in.fifo" > "$dir/out.fifo" 2>&1 ) &
    active_child=$!
    exec 9>"$dir/in.fifo" 8<"$dir/out.fifo"
    if drive_to_crash_point "$workload" "$killat"; then reached=1; fi
    kill -9 "$active_child" 2>/dev/null
    wait "$active_child" 2>/dev/null
    status=$?
    active_child=""
    exec 9>&- 8<&-
    rm -f "$dir/in.fifo" "$dir/out.fifo"

    if [ "$reached" != 1 ] || [ "$status" != 137 ]; then
        RESULTS+=("FAIL $tag (crash point)"); FAIL=$((FAIL+1))
    elif verify "$dir" "$killat"; then
        RESULTS+=("PASS $tag")
        PASS=$((PASS+1))
    else
        RESULTS+=("FAIL $tag (verify)")
        FAIL=$((FAIL+1))
        tail -8 "$dir/out.log" 2>/dev/null | sed 's/^/    | /'
    fi
}

echo "[crash-matrix] dbms_main: $DBMS_MAIN"
echo "[crash-matrix] workdir:   $WORK"
echo

for workload in wal-insert tde-insert ddl-mixed connection-pool; do
    for killat in mid-transaction post-commit post-checkpoint; do
        echo "[crash-matrix] --- $workload / kill at $killat"
        run_case "$workload" "$killat"
    done
done

echo
echo "=================================================================="
echo "[crash-matrix] summary"
echo "=================================================================="
for r in "${RESULTS[@]}"; do echo "  $r"; done
echo "[crash-matrix] PASS=$PASS FAIL=$FAIL"
[ "$FAIL" -eq 0 ] || exit 1
exit 0
