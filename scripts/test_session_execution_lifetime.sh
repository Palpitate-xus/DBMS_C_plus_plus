#!/usr/bin/env bash
# Real Main dispatcher, no test stubs. Only the test TU uses -O0.
set -euo pipefail
task_root=$(cd "$(dirname "$0")/.." && pwd)
cd "$task_root"
source scripts/build_common.sh
dbms_init_build_config "$task_root"
dbms_main_sources
dbms_build_main
dbms_frontend_objects
task_binary="$task_root/build/session_execution_lifetime_frontend"
g++ "${DBMS_CXXFLAGS[@]}" -O0 "${DBMS_TEST_INCLUDES[@]}" \
    tests/frontend/session_execution_lifetime.cpp "${DBMS_FRONTEND_OBJECTS[@]}" \
    "${DBMS_LDFLAGS[@]}" -o "$task_binary"
DBMS_DATA_DIR=. dbms_run_isolated_test session_execution_lifetime_frontend "$task_binary"
