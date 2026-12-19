"""
TikPulse - Menampilkan Ringkasan Medallion Lakehouse (Bronze, Silver Parquet, & Gold Marts)
Digunakan oleh run_all.bat saat demonstrasi end-to-end.
"""

import os
import sys
import glob
import pandas as pd

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src")))
from pipeline.silver_to_gold import get_db_connection, SILVER_DIR


def main():
    parquet_files = glob.glob(os.path.join(SILVER_DIR, "**", "*.parquet"), recursive=True)
    total_silver_rows = 0
    for f in parquet_files:
        try:
            total_silver_rows += len(pd.read_parquet(f))
        except Exception:
            pass

    print("\n============================================================")
    print("RINGKASAN MEDALLION STORAGE & GOLD ANALYTICAL MARTS")
    print("============================================================")
    print(f"Silver Parquet Files : {len(parquet_files)} file sesi/panen")
    print(f"Total Baris Silver   : {total_silver_rows} events tervalidasi")

    conn, db_type = get_db_connection()
    cur = conn.cursor()
    print(f"Active Serving DB    : {db_type}")

    try:
        cur.execute("SELECT COUNT(*) FROM mart_live_summary;")
        cnt_sess = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM mart_product_demand;")
        cnt_prod = cur.fetchone()[0]
        cur.execute("""
            SELECT niche, total_comments, intent_buy_rate_pct, golden_hour_wib, top_keywords
            FROM mart_niche_benchmark
            ORDER BY total_comments DESC;
        """)
        niche_rows = cur.fetchall()
        print(f"Gold Sessions Mart   : {cnt_sess} sesi | Product Demand rows: {cnt_prod}")
        print("\n[Gold Mart: mart_niche_benchmark (Hasil Batch Harvester)]")
        for r in niche_rows:
            print(f" -> Niche: {str(r[0]):10s} | Komentar: {r[1]:3d} | Intent Beli: {r[2]:5.1f}% | Jam Emas: {r[3]} | Topik: {r[4]}")
    except Exception as e:
        print(f"[INFO] Ringkasan Gold Mart belum lengkap: {e}")
    finally:
        conn.close()
    print("============================================================\n")


if __name__ == "__main__":
    main()
