#!/bin/bash
set -e

PGDATA_DIR="/var/lib/postgresql/data"

# Only clone from primary if this replica hasn't been initialized yet
if [ -z "$(ls -A "$PGDATA_DIR" 2>/dev/null)" ]; then
    echo "Replica data directory empty. Cloning from primary..."

    # Wait for the primary to be ready before attempting basebackup
    until pg_isready -h pg-primary -p 5432 -U admin; do
        echo "Waiting for primary to be ready..."
        sleep 2
    done

    PGPASSWORD=admin pg_basebackup \
        -h pg-primary \
        -D "$PGDATA_DIR" \
        -U admin \
        -Fp -Xs -P -R

    chmod 700 "$PGDATA_DIR"
fi

exec docker-entrypoint.sh postgres
