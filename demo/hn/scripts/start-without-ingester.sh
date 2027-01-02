#!/usr/bin/env bash
# Starts the HN demo (Postgres, MinIO, Streambed) without the HN ingester.
# Insert rows yourself with psql; stop-ingester.sh stops a running ingester.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
HN_INGEST=0 exec "$SCRIPT_DIR/start-local.sh"
