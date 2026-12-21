#!/usr/bin/env bash
set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BOOTSTRAP="${KAFKA_TEST_BROKERS:-127.0.0.1:9092}"
KAFKA_CONTAINER="${KAFKA_TEST_CONTAINER:-hookrelay-kafka}"
KAFKA_BIN="/opt/kafka/bin"
SUFFIX="$(date +%s)-$$"

SOURCE_TOPIC="hookrelay.shutdown-it-${SUFFIX}"
GROUP_ID="hookrelay-shutdown-it-${SUFFIX}"
DLQ_TOPIC="hookrelay.shutdown-it-dlq-${SUFFIX}"

TMP_DIR="$(mktemp -d)"
MOCK_PID=""
WORKER_PID=""
WORKER_LOG="${TMP_DIR}/worker-first.log"
RESTART_LOG="${TMP_DIR}/worker-restart.log"
MOCK_LOG="${TMP_DIR}/mock.log"

cleanup() {
    if [[ -n "${WORKER_PID}" ]] && kill -0 "${WORKER_PID}" 2>/dev/null; then
        kill -TERM "${WORKER_PID}" 2>/dev/null || true
        wait "${WORKER_PID}" 2>/dev/null || true
    fi

    if [[ -n "${MOCK_PID}" ]] && kill -0 "${MOCK_PID}" 2>/dev/null; then
        kill "${MOCK_PID}" 2>/dev/null || true
        wait "${MOCK_PID}" 2>/dev/null || true
    fi

    rm -rf "${TMP_DIR}"
}
trap cleanup EXIT

fail() {
    printf 'FAIL: %s\n' "$*" >&2

    for log in "${WORKER_LOG}" "${RESTART_LOG}" "${MOCK_LOG}"; do
        if [[ -s "${log}" ]]; then
            printf '\n========== %s ==========\n' "${log}" >&2
            cat "${log}" >&2
        fi
    done

    exit 1
}

kafka_cli() {
    docker exec "${KAFKA_CONTAINER}" "$@"
}

create_topic() {
    kafka_cli "${KAFKA_BIN}/kafka-topics.sh" \
        --bootstrap-server localhost:9092 \
        --create --if-not-exists \
        --topic "$1" --partitions 1 --replication-factor 1 >/dev/null
}

group_description() {
    kafka_cli "${KAFKA_BIN}/kafka-consumer-groups.sh" \
        --bootstrap-server localhost:9092 \
        --describe --group "${GROUP_ID}" 2>&1 || true
}

wait_for_offset_one() {
    local attempt output

    for attempt in $(seq 1 30); do
        output="$(group_description)"

        if awk -v topic="${SOURCE_TOPIC}" \
            '$2 == topic && $4 == "1" { found = 1 }
             END { exit !found }' <<<"${output}"; then
            return 0
        fi

        sleep 1
    done

    printf '%s\n' "${output}" >&2
    fail "Consumer group did not commit source offset 1"
}

wait_for_log() {
    local log="$1"
    local pattern="$2"
    local pid="$3"
    local attempt

    for attempt in $(seq 1 30); do
        if grep -Fq "${pattern}" "${log}"; then
            return 0
        fi

        if ! kill -0 "${pid}" 2>/dev/null; then
            wait "${pid}" || true
            fail "Process exited before expected log: ${pattern}"
        fi

        sleep 1
    done

    fail "Timed out waiting for log: ${pattern}"
}

printf 'Worker shutdown integration test\n'
printf 'Source topic: %s\nGroup:        %s\n' \
    "${SOURCE_TOPIC}" "${GROUP_ID}"

docker inspect "${KAFKA_CONTAINER}" >/dev/null 2>&1 ||
    fail "Kafka container '${KAFKA_CONTAINER}' is not available"

create_topic "${SOURCE_TOPIC}"
create_topic "${DLQ_TOPIC}"

# Start a local mock of the Django heartbeat/result endpoints and webhook.
# The first webhook request hangs; the second returns success.
cat > "${TMP_DIR}/mock_server.py" <<'PY'
import json
import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

directory = Path(sys.argv[1])
request_count = 0
lock = threading.Lock()

class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        print(fmt % args, flush=True)

    def respond(self, status=200, body=None):
        payload = json.dumps(body or {}).encode()
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_POST(self):
        global request_count
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length)

        if self.path.endswith("/heartbeat/"):
            self.respond(200, {"active": True})
            return

        if self.path.endswith("/signing-secret/"):
            self.respond(200, {"signing_secret": "test-signing-secret"})
            return

        if self.path == "/webhook":
            key = self.headers.get("Idempotency-Key", "")
            with lock:
                request_count += 1
                current = request_count
                with (directory / "keys.txt").open("a") as f:
                    f.write(key + "\n")

            print(f"WEBHOOK_REQUEST={current} KEY={key}", flush=True)

            if current == 1:
                (directory / "webhook-started").touch()
                # Intentionally keep the first request in flight.
                time.sleep(30)
                self.respond(200, {"received": True})
            else:
                (directory / "webhook-retried").touch()
                self.respond(200, {"received": True})
            return

        if self.path.endswith("/result/"):
            print("RESULT_CALLBACK_RECEIVED", flush=True)
            self.respond(200, {"accepted": True})
            return

        self.respond(404, {"error": "not found"})

server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
server.daemon_threads = True
(directory / "port").write_text(str(server.server_address[1]))
print(f"MOCK_SERVER_PORT={server.server_address[1]}", flush=True)
server.serve_forever()
PY

python3 "${TMP_DIR}/mock_server.py" "${TMP_DIR}" >"${MOCK_LOG}" 2>&1 &
MOCK_PID=$!

for _ in $(seq 1 30); do
    [[ -s "${TMP_DIR}/port" ]] && break
    kill -0 "${MOCK_PID}" 2>/dev/null ||
        fail "Mock HTTP server exited during startup"
    sleep 1
done

[[ -s "${TMP_DIR}/port" ]] || fail "Mock HTTP server did not start"
MOCK_PORT="$(cat "${TMP_DIR}/port")"
API_BASE="http://127.0.0.1:${MOCK_PORT}"
WEBHOOK_URL="http://mock-receiver:${MOCK_PORT}/webhook"
HOST_ALIAS_FILE="${TMP_DIR}/hostaliases"
printf 'mock-receiver localhost\n' > "${HOST_ALIAS_FILE}"
if ! HOSTALIASES="${HOST_ALIAS_FILE}" getent hosts mock-receiver >/dev/null; then
    fail "HOSTALIASES could not resolve mock-receiver; refusing to run the integration test"
fi

cd "${ROOT_DIR}/rust-worker"
cargo build --quiet

WORKER_BIN="${ROOT_DIR}/rust-worker/target/debug/rust-worker"
[[ -x "${WORKER_BIN}" ]] || fail "Compiled worker binary not found"

CLAIM_TOKEN="$(python3 -c 'import uuid; print(uuid.uuid4())')"

TASK_JSON="$(
    python3 - "${CLAIM_TOKEN}" "${API_BASE}" "${WEBHOOK_URL}" <<'PY'
import json
import sys

print(json.dumps({
    "delivery_id": 42001,
    "claim_token": sys.argv[1],
    "event_id": 7001,
    "event_type": "shutdown.integration.test",
    "payload": {"test": "graceful-shutdown"},
    "webhook_url": sys.argv[3],
}))
PY
)"

printf '%s\n' "${TASK_JSON}" |
    docker exec -i "${KAFKA_CONTAINER}" \
        "${KAFKA_BIN}/kafka-console-producer.sh" \
        --bootstrap-server localhost:9092 \
        --topic "${SOURCE_TOPIC}" >/dev/null

printf 'Published valid delivery task.\n'

KAFKA_BROKERS="${BOOTSTRAP}" \
KAFKA_TOPIC="${SOURCE_TOPIC}" \
KAFKA_GROUP_ID="${GROUP_ID}" \
KAFKA_DLQ_TOPIC="${DLQ_TOPIC}" \
DJANGO_API_BASE_URL="${API_BASE}" \
HOSTALIASES="${HOST_ALIAS_FILE}" \
HOOKRELAY_DEV_ALLOW_PRIVATE_WEBHOOK_DESTINATIONS=true \
HTTP_TIMEOUT_SECONDS=10 \
RUST_LOG=info \
"${WORKER_BIN}" >"${WORKER_LOG}" 2>&1 &
WORKER_PID=$!

# Do not signal the worker until the HTTP receiver confirms the webhook began.
for _ in $(seq 1 30); do
    [[ -e "${TMP_DIR}/webhook-started" ]] && break

    kill -0 "${WORKER_PID}" 2>/dev/null ||
        fail "Worker exited before starting the webhook"

    sleep 1
done

[[ -e "${TMP_DIR}/webhook-started" ]] ||
    fail "Webhook request did not start"

printf 'Webhook request is in flight; sending SIGTERM.\n'
kill -TERM "${WORKER_PID}"

set +e
wait "${WORKER_PID}"
SHUTDOWN_STATUS=$?
set -e
WORKER_PID=""

[[ "${SHUTDOWN_STATUS}" -eq 0 ]] ||
    fail "Worker did not exit cleanly after SIGTERM (status ${SHUTDOWN_STATUS})"

grep -Fq \
    "Shutdown signal received during delivery; leaving Kafka offset uncommitted" \
    "${WORKER_LOG}" ||
    fail "Expected shutdown-without-commit log was not found"

GROUP_OUTPUT="$(group_description)"
if awk -v topic="${SOURCE_TOPIC}" \
    '$2 == topic && $4 == "1" { found = 1 }
     END { exit !found }' <<<"${GROUP_OUTPUT}"; then
    fail "Worker committed the message despite interrupted processing"
fi

printf 'Verified: shutdown left the delivery offset uncommitted.\n'

# Restart using exactly the same topic and group. The mock server accepts
# the second webhook request and then accepts the result callback.
KAFKA_BROKERS="${BOOTSTRAP}" \
KAFKA_TOPIC="${SOURCE_TOPIC}" \
KAFKA_GROUP_ID="${GROUP_ID}" \
KAFKA_DLQ_TOPIC="${DLQ_TOPIC}" \
DJANGO_API_BASE_URL="${API_BASE}" \
HOSTALIASES="${HOST_ALIAS_FILE}" \
HOOKRELAY_DEV_ALLOW_PRIVATE_WEBHOOK_DESTINATIONS=true \
HTTP_TIMEOUT_SECONDS=10 \
RUST_LOG=info \
"${WORKER_BIN}" >"${RESTART_LOG}" 2>&1 &
WORKER_PID=$!

wait_for_log "${RESTART_LOG}" "Kafka task committed" "${WORKER_PID}"
wait_for_offset_one

kill -TERM "${WORKER_PID}" 2>/dev/null || true
wait "${WORKER_PID}" 2>/dev/null || true
WORKER_PID=""

[[ -e "${TMP_DIR}/webhook-retried" ]] ||
    fail "Restart did not deliver the webhook again"

python3 - "${TMP_DIR}/keys.txt" <<'PY'
from pathlib import Path
import sys

keys = Path(sys.argv[1]).read_text().splitlines()

assert len(keys) == 2, f"Expected two webhook attempts; found {len(keys)}: {keys}"
assert keys[0], "First webhook request had no Idempotency-Key"
assert keys[0] == keys[1], (
    f"Idempotency key changed across replay: {keys[0]!r} != {keys[1]!r}"
)

print(f"Verified: both attempts used the same Idempotency-Key: {keys[0]}")
PY

grep -Fq "RESULT_CALLBACK_RECEIVED" "${MOCK_LOG}" ||
    fail "Mock server did not receive the result callback"

printf '\nPASS: worker shutdown/restart integration test completed.\n'
printf 'Verified interrupted delivery remained uncommitted, was retried, and was committed after success.\n'
printf 'Source topic: %s\nGroup:        %s\n' "${SOURCE_TOPIC}" "${GROUP_ID}"
printf 'Test topics are retained for inspection; no topics were deleted.\n'
