#!/bin/bash
set -e

if [ -z "$(ls -A /var/lib/postgresql/data 2>/dev/null)" ]; then
  echo "Replica data dir empty, waiting for primary..."
  until pg_isready -h pg-primary -U postgres; do
    sleep 1
  done
  echo "Primary is ready, taking base backup..."
  pg_basebackup -h pg-primary -D /var/lib/postgresql/data -U replicator -Fp -Xs -P -R -S replica_slot
  chmod 700 /var/lib/postgresql/data
fi

exec docker-entrypoint.sh postgres
