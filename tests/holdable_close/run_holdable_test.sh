#!/bin/bash
#
# run_holdable_test.sh
#   CCI holdable cursor deferred(batched) close test (holdable_close_test) build & run.
#   Same scenarios as the JDBC driver's test/HoldableCloseTest.java.
#
#   The checks read the broker SQL log (SQL_LOG=ON): the CAS writes "cursor_close srv_h_id N" for each
#   cursor it closes. A PROTOCOL_V13 or later broker (multi srv_h_id CAS_FC_CURSOR_CLOSE) is required.
#
# usage:
#   ./run_holdable_test.sh [options] [-- test args...]
#
#   options:
#     -B, --cci-build DIR  CCI cmake build dir containing cci/libcascci.so (default: ../../build_x86_64_release)
#     -b, --build-only     build only
#     -n, --no-build       run the existing binary
#     -h, --help           help
#
#   env:
#     CCI_URL                  connection url (default cci:CUBRID:localhost:33000:demodb:::)
#     CCI_USER / CCI_PASSWORD  (default dba / empty)
#     HOLDABLE_ITERS           point-select iterations (default 2000)
#     HOLDABLE_BROKER_LOG_DIR  broker SQL log dir (default $CUBRID/log/broker/sql_log)
#     HOLDABLE_SHARD_ID        shard broker only: shard of the test table (default 0)
#
#   A shard broker is detected by the driver (cci_is_shard): the statements get shard_id hints and the
#   shard scenarios 10~13 run (scenario 9 is skipped: the proxy has no next_result).
#
# example:
#   ./run_holdable_test.sh -B /path/to/cci_build
#   CCI_URL=cci:CUBRID:localhost:33000:testdb::: ./run_holdable_test.sh -- verbose
#   CCI_URL=cci:CUBRID:localhost:45511:shard1::: CCI_USER=shard CCI_PASSWORD=shard123 ./run_holdable_test.sh
#

set -u

SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd -P )"
SRC_ROOT="$( cd "$SCRIPT_DIR/../.." && pwd -P )"
CCI_BUILD="$SRC_ROOT/build_x86_64_release"
OUT_DIR="$SCRIPT_DIR/output"
BIN="$OUT_DIR/holdable_close_test"

DO_BUILD=1
DO_RUN=1
TEST_ARGS=()

usage() { sed -n '2,33p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; }

while [ $# -gt 0 ]; do
  case "$1" in
    -B|--cci-build)  shift; CCI_BUILD="${1:-}" ;;
    -b|--build-only) DO_RUN=0 ;;
    -n|--no-build)   DO_BUILD=0 ;;
    -h|--help)       usage; exit 0 ;;
    --)              shift; while [ $# -gt 0 ]; do TEST_ARGS+=("$1"); shift; done; break ;;
    *)               TEST_ARGS+=("$1") ;;
  esac
  shift
done

LIB_DIR="$CCI_BUILD/cci"

if [ "$DO_BUILD" -eq 1 ]; then
  if [ ! -f "$LIB_DIR/libcascci.so" ]; then
    echo "[ERROR] $LIB_DIR/libcascci.so not found. build CCI first (or give -B <cci build dir>)"; exit 2
  fi
  mkdir -p "$OUT_DIR"
  echo "[INFO] compile: $BIN (lib $LIB_DIR)"
  if ! gcc -Wall -O0 -g -I"$SRC_ROOT/src/cci" -o "$BIN" "$SCRIPT_DIR/holdable_close_test.c" \
        -L"$LIB_DIR" -lcascci -lpthread -Wl,-rpath,"$LIB_DIR"; then
    echo "[ERROR] compile failed"; exit 1
  fi
  echo "[INFO] compile OK"
fi

if [ "$DO_RUN" -eq 0 ]; then
  echo "[INFO] build-only"; exit 0
fi

URL="${CCI_URL:-cci:CUBRID:localhost:33000:demodb:::}"
echo "[INFO] run: $BIN url=$URL user=${CCI_USER:-dba} broker-log=${HOLDABLE_BROKER_LOG_DIR:-${CUBRID:+$CUBRID/log/broker/sql_log}}"
echo "----------------------------------------------------------------"
exec "$BIN" "$URL" "${CCI_USER:-dba}" "${CCI_PASSWORD:-}" "${HOLDABLE_ITERS:-2000}" ${TEST_ARGS[@]+"${TEST_ARGS[@]}"}
