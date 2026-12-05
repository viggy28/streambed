# Docker Compose detection shared by repo scripts.
#
# Supports both ways Compose v2 is installed:
#   - as a Docker CLI plugin:   docker compose ...
#   - as a standalone binary:   docker-compose ...
#
# Usage (from a script that runs with `set -euo pipefail`):
#   source "<repo>/scripts/lib/compose.sh"
#   compose_detect || exit 1
#   compose -f "$COMPOSE_FILE" up -d --wait
#
# Call compose_detect once at the top of the script. Detecting lazily inside
# `compose` would hide a missing-Compose error when the first call sits in an
# `if` condition, where `set -e` does not stop the script.
#
# Must stay compatible with bash 3.2 (the macOS default).

COMPOSE_CMD=""

# compose_detect sets COMPOSE_CMD to the first working Compose v2 command.
# Prints an error and returns 1 if none is found.
compose_detect() {
  local version

  if docker compose version >/dev/null 2>&1; then
    COMPOSE_CMD="docker compose"
  elif command -v docker-compose >/dev/null 2>&1; then
    COMPOSE_CMD="docker-compose"
  else
    echo "error: Docker Compose v2 is required (install the 'docker compose' plugin or 'docker-compose')" >&2
    return 1
  fi

  # `version --short` prints just the number ("2.32.2", sometimes "v2.32.2")
  # in both v1 and v2, which is simpler to check than the full banner.
  version="$($COMPOSE_CMD version --short 2>/dev/null || true)"
  version="${version#v}"

  # Accept major version 2-9 or any two-digit major. "1.29.2" fails both
  # patterns because the character after "1" is ".", not a digit.
  case "$version" in
    [2-9]* | [1-9][0-9]*) ;;
    *)
      echo "error: found '$COMPOSE_CMD' version '${version:-unknown}', but these scripts need Compose v2 (they use 'up --wait')" >&2
      COMPOSE_CMD=""
      return 1
      ;;
  esac
}

# compose runs the detected Compose command with the given arguments.
compose() {
  if [ -z "$COMPOSE_CMD" ]; then
    echo "error: compose_detect was not called" >&2
    return 1
  fi
  # COMPOSE_CMD is deliberately unquoted so "docker compose" splits into two
  # words. It only ever holds one of the two fixed values set above.
  $COMPOSE_CMD "$@"
}
