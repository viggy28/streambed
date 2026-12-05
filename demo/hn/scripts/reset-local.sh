#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
DEMO_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
PROJECT_DIR="$(cd "$DEMO_DIR/../.." && pwd)"

source "$PROJECT_DIR/scripts/lib/compose.sh"
compose_detect || exit 1

"$SCRIPT_DIR/stop-local.sh"
compose -f "$DEMO_DIR/docker-compose.yml" down -v --remove-orphans
rm -rf "$DEMO_DIR/.local"
echo "HN demo state was removed"
