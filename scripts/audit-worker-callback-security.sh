#!/usr/bin/env bash
set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT_DIR}"

fail() {
    printf 'FAIL: %s\n' "$*" >&2
    exit 1
}

check_pattern() {
    local pattern="$1"
    local file="$2"
    local description="$3"

    if rg -q "$pattern" "$file"; then
        printf 'PASS: %s\n' "$description"
    else
        fail "$description (not found in $file)"
    fi
}

echo "========== BACKEND AUTHENTICATION =========="
check_pattern 'secrets\.compare_digest' \
    backend/apps/deliveries/permissions.py \
    "Constant-time worker-secret comparison"
check_pattern 'len\(expected\.strip\(\)\) < 32' \
    backend/apps/deliveries/permissions.py \
    "Backend rejects weak configured secrets"
check_pattern 'WorkerSecretPermission' \
    backend/apps/deliveries/views.py \
    "Delivery callback permission wiring"
check_pattern 'permission_classes = \[WorkerSecretPermission\]' \
    backend/apps/core/views.py \
    "Worker-instance heartbeat permission wiring"

echo
echo "========== RUST INTERNAL REQUEST HEADERS =========="
check_pattern '"X-HookRelay-Worker-Secret"' \
    rust-worker/src/heartbeat.rs \
    "Delivery heartbeat sends worker-secret header"
check_pattern '"X-HookRelay-Worker-Secret"' \
    rust-worker/src/worker.rs \
    "Signing-secret and result callbacks send worker-secret header"
check_pattern '"X-HookRelay-Worker-Secret"' \
    rust-worker/src/worker_heartbeat.rs \
    "Worker-instance heartbeat sends worker-secret header"
check_pattern 'worker_secret\.trim\(\)\.len\(\) < 32' \
    rust-worker/src/config.rs \
    "Worker rejects weak configured secrets"

echo
echo "========== RUST TEST SUITE =========="
cargo test --manifest-path "${ROOT_DIR}/rust-worker/Cargo.toml"

echo
echo "========== PATCH WHITESPACE CHECK =========="
git diff --check
echo "PASS: worker callback security audit completed"
