#!/bin/bash
set -e

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    DO \$\$
    BEGIN
        IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'replicator') THEN
            CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD 'replicator_pass';
        END IF;
    END
    \$\$;

    -- Tabel Terpartisi (Hash Sharding 4 Partisi) untuk Event Live Commerce TikPulse
    CREATE TABLE IF NOT EXISTS tikpulse_events_partitioned (
        event_id VARCHAR(100) NOT NULL,
        store_id INT NOT NULL,
        streamer VARCHAR(100) NOT NULL,
        ml_intent VARCHAR(50) NOT NULL,
        comment_text TEXT,
        created_at TIMESTAMPTZ DEFAULT NOW(),
        PRIMARY KEY (event_id, store_id)
    ) PARTITION BY HASH (store_id);

    CREATE TABLE IF NOT EXISTS tikpulse_events_p0 PARTITION OF tikpulse_events_partitioned FOR VALUES WITH (MODULUS 4, REMAINDER 0);
    CREATE TABLE IF NOT EXISTS tikpulse_events_p1 PARTITION OF tikpulse_events_partitioned FOR VALUES WITH (MODULUS 4, REMAINDER 1);
    CREATE TABLE IF NOT EXISTS tikpulse_events_p2 PARTITION OF tikpulse_events_partitioned FOR VALUES WITH (MODULUS 4, REMAINDER 2);
    CREATE TABLE IF NOT EXISTS tikpulse_events_p3 PARTITION OF tikpulse_events_partitioned FOR VALUES WITH (MODULUS 4, REMAINDER 3);
EOSQL

# Izinkan koneksi replikasi & client dari jaringan internal Docker
echo "host replication replicator 0.0.0.0/0 trust" >> "$PGDATA/pg_hba.conf"
echo "host all all 0.0.0.0/0 trust" >> "$PGDATA/pg_hba.conf"
pg_ctl -D "$PGDATA" reload

