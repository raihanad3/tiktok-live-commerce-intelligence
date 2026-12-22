#!/bin/bash
set -e

if [ ! -s "$PGDATA/PG_VERSION" ]; then
    echo "[PG-SLAVE] Menunggu pg-master siap untuk pg_basebackup..."
    until pg_isready -h pg-master -p 5432 -U "${POSTGRES_USER:-tikpulse_admin}"; do
        sleep 2
    done
    sleep 2

    echo "[PG-SLAVE] Melakukan initial basebackup dari pg-master..."
    rm -rf "$PGDATA"/*
    PGPASSWORD=replicator_pass pg_basebackup \
        -h pg-master \
        -p 5432 \
        -U replicator \
        -D "$PGDATA" \
        -Fp -Xs -P -R
    chmod 0700 "$PGDATA"
    chown -R postgres:postgres "$PGDATA"
fi

echo "[PG-SLAVE] Menjalankan PostgreSQL sebagai Hot Standby..."
exec docker-entrypoint.sh postgres -c hot_standby=on

