#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

COMPOSE_FILE="${COMPOSE_FILE:-docker-compose.prod.yml}"
POSTGRES_USER="${POSTGRES_USER:-stepforge}"
POSTGRES_DB="${POSTGRES_DB:-stepforge}"
BACKUP_DIR="${BACKUP_DIR:-$ROOT_DIR/backups}"

mkdir -p "$BACKUP_DIR"

TIMESTAMP="$(date -u +%Y%m%dT%H%M%SZ)"
OUT_FILE="${1:-$BACKUP_DIR/stepforge-${TIMESTAMP}.sql}"
TMP_FILE="${OUT_FILE}.tmp"

cleanup() {
  rm -f "$TMP_FILE"
}
trap cleanup EXIT

echo "Creating PostgreSQL backup from $COMPOSE_FILE ($POSTGRES_DB)..."
docker compose -f "$COMPOSE_FILE" exec -T postgres \
  pg_dump -U "$POSTGRES_USER" -d "$POSTGRES_DB" --clean --if-exists > "$TMP_FILE"

if [ ! -s "$TMP_FILE" ]; then
  echo "Error: generated backup file is empty." >&2
  exit 1
fi

mv "$TMP_FILE" "$OUT_FILE"
echo "Backup written to: $OUT_FILE"
