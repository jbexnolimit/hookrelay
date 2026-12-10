#!/usr/bin/env bash
set -uo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
WORKER_DIR="${ROOT_DIR}/rust-worker"
WORKER_BIN="${WORKER_BIN:-${WORKER_DIR}/target/debug/rust-worker}"

MAX_RESTART_DELAY=30
WORKER_SHUTDOWN_GRACE_SECONDS="${WORKER_SHUTDOWN_GRACE_SECONDS:-10}"
restart_delay=2
restart_attempt=0
child_pid=""
sleep_pid=""
shutdown_watchdog_pid=""
stopping=0

log() {
    printf '[%s] %s\n' "$(date -Is)" "$*"
}

shutdown() {
    if (( stopping )); then
        return
    fi
    stopping=1

    log "Shutdown requested"
    if [[ -n "${child_pid}" ]]; then
        local worker_pid="${child_pid}"
        log "Sending SIGTERM to worker PID ${worker_pid}"
        kill -TERM "${worker_pid}" 2>/dev/null || true

        (
            timer_pid=""
            trap 'if [[ -n "${timer_pid}" ]]; then kill "${timer_pid}" 2>/dev/null || true; fi; exit 0' INT TERM
            sleep "${WORKER_SHUTDOWN_GRACE_SECONDS}" &
            timer_pid=$!
            wait "${timer_pid}" || exit 0
            if kill -0 "${worker_pid}" 2>/dev/null; then
                log "Worker did not stop within ${WORKER_SHUTDOWN_GRACE_SECONDS}s; sending SIGKILL"
                kill -KILL "${worker_pid}" 2>/dev/null || true
            fi
        ) &
        shutdown_watchdog_pid=$!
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

        if [[ -n "${shutdown_watchdog_pid}" ]]; then
            kill -TERM "${shutdown_watchdog_pid}" 2>/dev/null || true
            wait "${shutdown_watchdog_pid}" 2>/dev/null || true
            shutdown_watchdog_pid=""
        fi

        log "Worker supervisor stopped"
        exit 0
    fi

    child_pid=""

    elapsed=$(( $(date +%s) - started_at ))

    if (( exit_status == 0 )); then
        log "Worker exited normally after ${elapsed}s; supervisor will stop"
        exit 0
    fi

    if (( elapsed >= 60 )); then
        restart_delay=2
        restart_attempt=0
    fi

    restart_attempt=$(( restart_attempt + 1 ))
    log "Worker failed: exit_status=${exit_status}, uptime=${elapsed}s, restart_attempt=${restart_attempt}, next_restart_delay=${restart_delay}s"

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
