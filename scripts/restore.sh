#!/usr/bin/env bash
set -euo pipefail

if [ "$#" -lt 1 ] || [ -z "${1:-}" ]; then
  echo "Usage: $0 <path-to-backup.sql>" >&2
  exit 1
fi

ARG_PATH="$1"
if [[ "$ARG_PATH" = /* ]]; then
  BACKUP_FILE="$ARG_PATH"
else
  BACKUP_FILE="$(pwd)/$ARG_PATH"
fi

if [ ! -f "$BACKUP_FILE" ] || [ ! -s "$BACKUP_FILE" ]; then
  echo "Error: backup file not found or empty: $BACKUP_FILE" >&2
  exit 1
fi

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

COMPOSE_FILE="${COMPOSE_FILE:-docker-compose.prod.yml}"
POSTGRES_USER="${POSTGRES_USER:-stepforge}"
POSTGRES_DB="${POSTGRES_DB:-stepforge}"

echo "Restoring PostgreSQL database ($POSTGRES_DB) from $BACKUP_FILE..."
docker compose -f "$COMPOSE_FILE" exec -T postgres \
  psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" < "$BACKUP_FILE"

echo "Restore completed from: $BACKUP_FILE"
