"""
TikPulse - Automated Verification:
  1. PostgreSQL Table Partitioning (4 Hash Partitions)
  2. Master-Slave Streaming Replication
  3. HAProxy Read/Write Routing (Port 5433 Write -> Master, Port 5434 Read -> Slave)
  4. Auto Failover (Stop Master -> Slave Auto-Promoted -> HAProxy Routes Writes to New Master)
"""

import time
import uuid
import subprocess
import psycopg2

DB_NAME = "tikpulse"
DB_USER = "tikpulse_admin"
DB_PASS = "tikpulse_secure_password_2026"


def connect_pg(port: int):
    return psycopg2.connect(
        host="127.0.0.1",
        port=port,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASS,
        connect_timeout=5,
    )


def run_demo():
    print("=" * 65)
    print(" TikPulse HA Test: Replication, Partitioning, HAProxy, Failover")
    print("=" * 65)

    # 1. Cek Routing Read/Write & Partitioning
    ev_id = f"ha_evt_{uuid.uuid4().hex[:8]}"
    with connect_pg(5433) as w_conn:
        with w_conn.cursor() as cur:
            cur.execute("SELECT pg_is_in_recovery();")
            w_rec = cur.fetchone()[0]
            print(f"[1. WRITE ROUTING :5433] pg_is_in_recovery = {w_rec} (False = Master)")
            assert w_rec is False, "Write port 5433 harus menuju Master!"

            # Insert ke 4 store_id berbeda agar tersebar ke 4 partisi hash
            for sid in (10, 11, 12, 13):
                cur.execute(
                    """
                    INSERT INTO tikpulse_events_partitioned (event_id, store_id, streamer, ml_intent, comment_text)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT DO NOTHING;
                    """,
                    (f"{ev_id}_{sid}", sid, "@aerostreet", "INTENT_BUY", f"Mau co etalase {sid}"),
                )
        w_conn.commit()

    # Tunggu sebentar agar WAL streaming sampai ke Slave
    time.sleep(1.0)

    # 2. Verifikasi Read Routing via HAProxy :5434 (Hot Standby Slave) & Replikasi Data
    with connect_pg(5434) as r_conn:
        with r_conn.cursor() as cur:
            cur.execute("SELECT pg_is_in_recovery();")
            r_rec = cur.fetchone()[0]
            print(f"[2. READ ROUTING  :5434] pg_is_in_recovery = {r_rec} (True = Slave Standby)")
            assert r_rec is True, "Read port 5434 harus menuju Slave!"

            cur.execute(
                "SELECT tableoid::regclass::text, store_id, comment_text FROM tikpulse_events_partitioned WHERE event_id LIKE %s ORDER BY store_id;",
                (f"{ev_id}_%",),
            )
            rows = cur.fetchall()
            print(f"[3. REPLICATION + PARTITIONING] Terbaca {len(rows)} baris di Slave:")
            for part_name, sid, txt in rows:
                print(f"    -> Partisi: {part_name} | store_id={sid} | {txt}")
            assert len(rows) == 4, "Semua 4 baris terpartisi harus tereplikasi ke Slave!"

    # 3. Uji Auto Failover (Simulasi Master mati)
    print("\n[4. SIMULASI FAILOVER] Mematikan container tikpulse_pg_master...")
    subprocess.run(["docker", "stop", "tikpulse_pg_master"], check=True)

    promoted = False
    for attempt in range(15):
        time.sleep(2.0)
        try:
            with connect_pg(5433) as f_conn:
                with f_conn.cursor() as cur:
                    cur.execute("SELECT pg_is_in_recovery();")
                    is_rec = cur.fetchone()[0]
                    if is_rec is False:
                        failover_id = f"failover_{uuid.uuid4().hex[:8]}"
                        cur.execute(
                            """
                            INSERT INTO tikpulse_events_partitioned (event_id, store_id, streamer, ml_intent, comment_text)
                            VALUES (%s, %s, %s, %s, %s);
                            """,
                            (failover_id, 99, "@aerostreet", "INTENT_BUY", "Write sukses setelah auto failover!"),
                        )
                        f_conn.commit()
                        print(f"[5. AUTO FAILOVER SUKSES] Setelah ~{(attempt + 1) * 2}s, HAProxy :5433 kini write ke Slave yang sudah dipromosikan (pg_is_in_recovery={is_rec})!")
                        promoted = True
                        break
        except Exception:
            pass

    assert promoted, "Auto failover gagal mempromosikan pg-slave dalam 30 detik!"
    print("=" * 65)
    print(" SEMUA UJI REPLICATION, PARTITIONING, HAPROXY, & FAILOVER LULUS!")
    print("=" * 65)


if __name__ == "__main__":
    run_demo()
