#!/usr/bin/env bash
set -euo pipefail

REPOSITORY_ROOT=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
TASK_TEMP_ROOT=${TMPDIR:-/tmp}
WORK_DIRECTORY=$(mktemp -d "$TASK_TEMP_ROOT/littlegraph-bolt-interop.XXXXXX")
SERVER_PID=""

cleanup() {
    local status=$?
    trap - EXIT INT TERM
    if [[ -n "$SERVER_PID" ]] && kill -0 "$SERVER_PID" 2>/dev/null; then
        kill -TERM "$SERVER_PID" 2>/dev/null || true
        wait "$SERVER_PID" 2>/dev/null || true
    fi
    if [[ "$WORK_DIRECTORY" == "$TASK_TEMP_ROOT"/littlegraph-bolt-interop.* ]]; then
        find "$WORK_DIRECTORY" -depth -delete
    fi
    exit "$status"
}
trap cleanup EXIT INT TERM

cd "$REPOSITORY_ROOT"
cargo build -p littlegraph

DATABASE_PATH="$WORK_DIRECTORY/neo4j"
SERVER_LOG="$WORK_DIRECTORY/server.log"
SERVER_BINARY="$REPOSITORY_ROOT/target/debug/littlegraph"
"$SERVER_BINARY" serve "$DATABASE_PATH" --bolt 127.0.0.1:0 \
    >"$WORK_DIRECTORY/server.stdout" 2>"$SERVER_LOG" &
SERVER_PID=$!

ADDRESS=""
for _ in $(seq 1 200); do
    if ! kill -0 "$SERVER_PID" 2>/dev/null; then
        wait "$SERVER_PID" || true
        cat "$SERVER_LOG" >&2
        echo "littlegraph exited before reporting readiness" >&2
        exit 1
    fi
    ADDRESS=$(sed -n 's/^Bolt server listening on //p' "$SERVER_LOG" | tail -n 1)
    if [[ -n "$ADDRESS" ]]; then
        break
    fi
    sleep 0.05
done

if [[ -z "$ADDRESS" ]]; then
    cat "$SERVER_LOG" >&2
    echo "timed out waiting for littlegraph readiness" >&2
    exit 1
fi

export LITTLEGRAPH_BOLT_URI="bolt://$ADDRESS"

npm ci --prefix interop/javascript --ignore-scripts
npm run --prefix interop/javascript smoke

mvn -q -f interop/java/pom.xml compile exec:java

pip3 install \
    --disable-pip-version-check \
    --target "$WORK_DIRECTORY/python" \
    -r interop/python/requirements.txt
PYTHONPATH="$WORK_DIRECTORY/python" python3 interop/python/smoke.py

export LITTLEGRAPH_BOLT_URI="neo4j://$ADDRESS"
PYTHONPATH="$WORK_DIRECTORY/python" python3 interop/python/smoke.py

kill -TERM "$SERVER_PID"
if ! wait "$SERVER_PID"; then
    echo "littlegraph did not shut down successfully" >&2
    exit 1
fi
SERVER_PID=""

"$SERVER_BINARY" load "$DATABASE_PATH" - </dev/null
echo "all Bolt driver interoperability and routing suites passed"
