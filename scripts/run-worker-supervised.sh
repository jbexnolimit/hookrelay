#!/usr/bin/env bash
set -uo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
WORKER_DIR="${ROOT_DIR}/rust-worker"
WORKER_BIN="${WORKER_BIN:-${WORKER_DIR}/target/debug/rust-worker}"

MAX_RESTART_DELAY=30
restart_delay=2
child_pid=""
sleep_pid=""
stopping=0

log() {
    printf '[%s] %s\n' "$(date -Is)" "$*"
}

shutdown() {
    stopping=1

    if [[ -n "${child_pid}" ]]; then
        kill -TERM "${child_pid}" 2>/dev/null || true
    fi

    if [[ -n "${sleep_pid}" ]]; then
        kill "${sleep_pid}" 2>/dev/null || true
    fi
}

trap shutdown INT TERM

log "Building HookRelay Rust worker"

if ! cargo build --manifest-path "${WORKER_DIR}/Cargo.toml"; then
    log "Worker build failed; exiting without restart"
    exit 1
fi

while (( ! stopping )); do
    started_at="$(date +%s)"
    log "Starting HookRelay Rust worker"

    (
        cd "${WORKER_DIR}" || exit 1
        exec "${WORKER_BIN}"
    ) &
    child_pid=$!

    wait "${child_pid}"
    exit_status=$?

    if (( stopping )); then
        wait "${child_pid}" || true
        child_pid=""
        log "Worker supervisor stopped"
        exit 0
    fi

    child_pid=""

    if (( exit_status == 0 )); then
        log "Worker exited normally; supervisor will stop"
        exit 0
    fi

    elapsed=$(( $(date +%s) - started_at ))

    if (( elapsed >= 60 )); then
        restart_delay=2
    fi

    log "Worker exited with status ${exit_status}; restarting in ${restart_delay}s"

    sleep "${restart_delay}" &
    sleep_pid=$!
    wait "${sleep_pid}" || true
    sleep_pid=""

    if (( stopping )); then
        log "Worker supervisor stopped"
        exit 0
    fi

    restart_delay=$(( restart_delay * 2 ))
    if (( restart_delay > MAX_RESTART_DELAY )); then
        restart_delay="${MAX_RESTART_DELAY}"
    fi
done
