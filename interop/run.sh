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
SERVER_BINARY="$REPOSITORY_ROOT/target/debug/littlegraph"

npm ci --prefix interop/javascript --ignore-scripts
pip3 install \
    --disable-pip-version-check \
    --target "$WORK_DIRECTORY/python" \
    -r interop/python/requirements.txt

run_matrix() {
    local mode=$1
    local server_log="$WORK_DIRECTORY/server-$mode.log"
    local auth_args=()
    if [[ "$mode" == "basic" ]]; then
        export LITTLEGRAPH_BOLT_USER="interop-user"
        export LITTLEGRAPH_BOLT_PASSWORD="interop-password"
        local auth_file="$WORK_DIRECTORY/bolt-auth.txt"
        printf '%s\n' \
            "rw:unused-user:unused-password" \
            "rw:$LITTLEGRAPH_BOLT_USER:$LITTLEGRAPH_BOLT_PASSWORD" >"$auth_file"
        chmod 600 "$auth_file"
        auth_args=(--bolt-auth-file "$auth_file")
    else
        unset LITTLEGRAPH_BOLT_USER LITTLEGRAPH_BOLT_PASSWORD
    fi

    "$SERVER_BINARY" serve "$DATABASE_PATH" --bolt 127.0.0.1:0 "${auth_args[@]}" \
        >"$WORK_DIRECTORY/server-$mode.stdout" 2>"$server_log" &
    SERVER_PID=$!

    local address=""
    for _ in $(seq 1 200); do
        if ! kill -0 "$SERVER_PID" 2>/dev/null; then
            wait "$SERVER_PID" || true
            cat "$server_log" >&2
            echo "littlegraph exited before reporting readiness" >&2
            exit 1
        fi
        address=$(sed -n 's/^Bolt server listening on //p' "$server_log" | tail -n 1)
        if [[ -n "$address" ]]; then
            break
        fi
        sleep 0.05
    done

    if [[ -z "$address" ]]; then
        cat "$server_log" >&2
        echo "timed out waiting for littlegraph readiness" >&2
        exit 1
    fi

    export LITTLEGRAPH_BOLT_URI="bolt://$address"
    npm run --prefix interop/javascript smoke
    mvn -q -f interop/java/pom.xml compile exec:java
    PYTHONPATH="$WORK_DIRECTORY/python" python3 interop/python/smoke.py

    export LITTLEGRAPH_BOLT_URI="neo4j://$address"
    PYTHONPATH="$WORK_DIRECTORY/python" python3 interop/python/smoke.py

    kill -TERM "$SERVER_PID"
    if ! wait "$SERVER_PID"; then
        echo "littlegraph did not shut down successfully" >&2
        exit 1
    fi
    SERVER_PID=""
}

run_matrix none
run_matrix basic

"$SERVER_BINARY" load "$DATABASE_PATH" - </dev/null
echo "all no-auth and Basic Auth Bolt driver interoperability and routing suites passed"
