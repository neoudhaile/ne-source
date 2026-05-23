#!/usr/bin/env bash
# Apply pending SQL migrations to bh-postgres in order.
# Each file in migrations/[0-9]*.sql is applied exactly once; tracked in schema_migrations.
set -euo pipefail
cd "$(dirname "$0")/.."

# Load .env (DB_USER, DB_NAME, etc.). Assumes unquoted values (template format).
set -a
. .env
set +a

PG_USER="${PG_USER:-$DB_USER}"
PG_DB="${PG_DB:-$DB_NAME}"
CONTAINER="${PG_CONTAINER:-bh-postgres}"

shopt -s nullglob
for f in migrations/[0-9]*.sql; do
    base=$(basename "$f")
    applied=$(docker exec "$CONTAINER" psql -U "$PG_USER" -d "$PG_DB" -tAc \
              "SELECT 1 FROM schema_migrations WHERE filename = '$base'")
    if [ "$applied" = "1" ]; then
        continue
    fi
    echo "Applying $base"
    docker exec -i "$CONTAINER" psql -U "$PG_USER" -d "$PG_DB" -v ON_ERROR_STOP=1 < "$f"
    docker exec "$CONTAINER" psql -U "$PG_USER" -d "$PG_DB" -c \
        "INSERT INTO schema_migrations (filename) VALUES ('$base')"
done
echo "Migrations up to date."
