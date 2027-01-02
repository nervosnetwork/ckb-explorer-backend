#!/usr/bin/env bash
# Usage: scripts/setup-test-db.sh [pgdata_dir] [port]
# Creates a throwaway PostgreSQL cluster (trust auth) loaded with
# ../ckb-explorer/db/structure.sql + tests/parity/seed.sql.
set -euo pipefail
PGDATA="${1:-/tmp/ckb-pgtest-data}"
PORT="${2:-55432}"
INITDB="$(command -v initdb || echo /usr/lib/postgresql/16/bin/initdb)"
PGCTL="$(command -v pg_ctl || echo /usr/lib/postgresql/16/bin/pg_ctl)"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
if [ ! -d "$PGDATA" ]; then "$INITDB" -D "$PGDATA" -U postgres --auth=trust >/dev/null; fi
"$PGCTL" -D "$PGDATA" -o "-p $PORT -k /tmp" -l /tmp/ckb-pgtest.log start || true
psql -h /tmp -p "$PORT" -U postgres -qc "SELECT 1 FROM pg_database WHERE datname='ckb_explorer_test'" | grep -q 1 || \
  psql -h /tmp -p "$PORT" -U postgres -c "create database ckb_explorer_test" >/dev/null
psql -h /tmp -p "$PORT" -U postgres -d ckb_explorer_test -v ON_ERROR_STOP=1 -q -f "$ROOT/../ckb-explorer/db/structure.sql"
psql -h /tmp -p "$PORT" -U postgres -d ckb_explorer_test -v ON_ERROR_STOP=1 -q -f "$ROOT/scripts/quantum-statistics.sql"
psql -h /tmp -p "$PORT" -U postgres -d ckb_explorer_test -v ON_ERROR_STOP=1 -q -f "$ROOT/tests/parity/seed.sql"
echo "TEST_DATABASE_URL=postgres://postgres@127.0.0.1:$PORT/ckb_explorer_test?host=/tmp"
