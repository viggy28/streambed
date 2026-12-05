#!/usr/bin/env bash
# Tests for scripts/lib/compose.sh.
#
# Each case builds fake `docker` / `docker-compose` binaries in a temp dir
# and runs the helper with PATH pointing only there, so the result does not
# depend on which Compose flavour the machine running the test has installed.
#
# Usage: bash scripts/lib/compose_test.sh
set -euo pipefail

LIB_DIR="$(cd "$(dirname "$0")" && pwd)"
HELPER="$LIB_DIR/compose.sh"
# Resolved before cases restrict PATH, so the subshell can still start bash.
BASH_BIN="$(command -v bash)"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

failures=0

# make_bin <dir> <name> <body>: writes an executable fake binary.
# The body is a bash snippet that sees the binary's arguments as "$@".
make_bin() {
  mkdir -p "$1"
  printf '#!/bin/bash\n%s\n' "$3" > "$1/$2"
  chmod +x "$1/$2"
}

# Fake `docker` with the Compose plugin installed.
DOCKER_WITH_PLUGIN='
if [ "$1" = compose ] && [ "$2" = version ]; then
  if [ "$3" = --short ]; then echo "2.32.2"; else echo "Docker Compose version v2.32.2"; fi
  exit 0
fi
exit 0'

# Fake `docker` without the plugin (what this repo saw on a contributor Mac).
DOCKER_WITHOUT_PLUGIN='
if [ "$1" = compose ]; then
  echo "docker: '"'"'compose'"'"' is not a docker command." >&2
  exit 1
fi
exit 0'

# Fake standalone Compose v2 and legacy v1. Both support `version --short`.
COMPOSE_V2='if [ "$1" = version ] && [ "$2" = --short ]; then echo "2.32.2"; fi'
COMPOSE_V1='if [ "$1" = version ] && [ "$2" = --short ]; then echo "1.29.2"; fi'

# run_case <name> <bin dir> <expected exit> <expected COMPOSE_CMD or stderr substring>
run_case() {
  local name="$1" bin="$2" want_rc="$3" want="$4"
  local out err rc

  mkdir -p "$bin"
  # Subshell so PATH and helper state never leak between cases.
  set +e
  out="$(PATH="$bin" "$BASH_BIN" -c '
    set -euo pipefail
    source "$1"
    compose_detect
    printf "%s" "$COMPOSE_CMD"
  ' _ "$HELPER" 2>"$WORK/stderr")"
  rc=$?
  set -e
  err="$(cat "$WORK/stderr")"

  if [ "$rc" -ne "$want_rc" ]; then
    echo "FAIL $name: exit $rc, want $want_rc (stdout='$out' stderr='$err')"
    failures=$((failures + 1))
    return
  fi
  if [ "$want_rc" -eq 0 ] && [ "$out" != "$want" ]; then
    echo "FAIL $name: COMPOSE_CMD='$out', want '$want'"
    failures=$((failures + 1))
    return
  fi
  if [ "$want_rc" -ne 0 ] && [[ "$err" != *"$want"* ]]; then
    echo "FAIL $name: stderr='$err', want it to contain '$want'"
    failures=$((failures + 1))
    return
  fi
  echo "ok   $name"
}

# 1. Plugin available: prefer `docker compose`, even if standalone also exists.
B="$WORK/plugin"
make_bin "$B" docker "$DOCKER_WITH_PLUGIN"
make_bin "$B" docker-compose "$COMPOSE_V2"
run_case "plugin preferred" "$B" 0 "docker compose"

# 2. No plugin, standalone v2 installed: fall back to `docker-compose`.
B="$WORK/standalone"
make_bin "$B" docker "$DOCKER_WITHOUT_PLUGIN"
make_bin "$B" docker-compose "$COMPOSE_V2"
run_case "standalone v2 fallback" "$B" 0 "docker-compose"

# 3. Only legacy Compose v1: reject, because scripts rely on `up --wait`.
B="$WORK/v1"
make_bin "$B" docker "$DOCKER_WITHOUT_PLUGIN"
make_bin "$B" docker-compose "$COMPOSE_V1"
run_case "legacy v1 rejected" "$B" 1 "v2"

# 4. Neither available: clear error.
B="$WORK/none"
make_bin "$B" docker "$DOCKER_WITHOUT_PLUGIN"
run_case "none available" "$B" 1 "Docker Compose v2 is required"

if [ "$failures" -gt 0 ]; then
  echo "$failures case(s) failed"
  exit 1
fi
echo "all cases passed"
