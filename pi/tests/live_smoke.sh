#!/usr/bin/env bash
# Manual smoke test against the director's installed Pi; no provider calls.
set -euo pipefail
scratch="$(mktemp -d)"
ast_bin="${scratch}-bin"
trap 'rm -rf "$scratch" "$ast_bin"' EXIT
tar -xzf "$TEST_SRCDIR/$TEST_WORKSPACE/projects/firestorm/pi/firestorm-pi.tgz" -C "$scratch"
export PI_CODING_AGENT_DIR="$scratch/agent"
export FIRESTORM_SMOKE_DIR="$scratch"
unset FIRESTORM_ACTIVATION_ID FIRESTORM_ROLE FIRESTORM_TTSR_RULES
if [[ -n "${PI_SMOKE_AST_GREP:-}" ]]; then
    mkdir "$ast_bin"
    ln -s "$(realpath "$PI_SMOKE_AST_GREP")" "$ast_bin/ast-grep"
    export PATH="$ast_bin:$PATH"
fi
pkg="$TEST_SRCDIR/$TEST_WORKSPACE/projects/firestorm/pi"
"$pkg/../watch_progress_fixture" > "$scratch/watch-progress.json"
cd "$scratch"
smoke() {
    rm -f "$scratch/smoke.result"
    printf '%s\n' '{"type":"get_state"}' | timeout 20 "${PI_SMOKE_BIN:-pi}" --no-extensions --no-session --mode rpc \
        -e "$1" -e "$pkg/tests/live_smoke.ts" > "$scratch/rpc.log"
    if ! grep -qx ok "$scratch/smoke.result"; then
        if [[ -f "$scratch/smoke.result" ]]; then head -30 "$scratch/smoke.result"; fi
        head -30 "$scratch/rpc.log"
        return 1
    fi
}
smoke "$scratch/package"
FIRESTORM_ACTIVATION_ID=smoke FIRESTORM_ROLE=mender smoke "$pkg/src/index.ts"
FIRESTORM_ACTIVATION_ID=smoke FIRESTORM_ROLE=critic smoke "$pkg/src/index.ts"
