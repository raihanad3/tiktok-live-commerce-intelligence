"""
TikPulse - Menampilkan Bukti Data Hasil Panen TikTok Batch Harvester
Menunjukkan rincian dataset nyata (Bronze JSONL + CSV terlabel), distribusi label,
asal toko, dan contoh komentar asli yang berhasil dipanen dari TikTok Live.
"""

import os
import json
import pandas as pd

BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
BRONZE_META = os.path.join(BASE_DIR, "data", "bronze", "harvest", "metadata_latest.json")
HARVEST_CSV = os.path.join(BASE_DIR, "data", "batch", "harvested_labeled_comments.csv")


def main():
    print("\n============================================================")
    print("BUKTI DATA NYATA: TIKTOK LIVE BATCH HARVESTER")
    print("============================================================")

    if os.path.exists(BRONZE_META):
        with open(BRONZE_META, "r", encoding="utf-8") as f:
            meta = json.load(f)
        print(f"Batch Bronze Terakhir : {meta.get('bronze_file')} (ID: {meta.get('batch_id')})")
        print(f"Checksum MD5          : {meta.get('checksum')}")
        print(f"Room Live Tertangkap  : {', '.join(meta.get('live_rooms', [])) or '-'}")
        print(f"Raw Events Panen Baru : {meta.get('total_raw_events', 0)} events")
    else:
        print("[INFO] Belum ada file metadata Bronze harvest.")

    if not os.path.exists(HARVEST_CSV):
        print("[INFO] File harvested_labeled_comments.csv belum tersedia.")
        return

    df = pd.read_csv(HARVEST_CSV)
    print(f"\nTotal Korpus Terlabel : {len(df)} komentar unik TikTok")

    if "label" in df.columns:
        print("Distribusi Label ML   :", df["label"].value_counts().to_dict())

    if "streamer" in df.columns:
        top_stores = df["streamer"].value_counts().head(6).to_dict()
        print("Asal Toko Teratas     :", top_stores)

    if "source" in df.columns:
        print("Rincian Sumber Data   :", df["source"].value_counts().to_dict())

    print("\n[Contoh 10 Komentar Asli Penonton TikTok Live yang Dipanen]")
    print("-" * 76)
    # Prioritaskan komentar langsung dari panen live terbaru jika ada
    if "source" in df.columns and (df["source"] == "tiktok_live_harvest").any():
        sample_df = df[df["source"] == "tiktok_live_harvest"].tail(10)
        if len(sample_df) < 10:
            rest = df[df["source"] != "tiktok_live_harvest"].tail(10 - len(sample_df))
            sample_df = pd.concat([rest, sample_df], ignore_index=True)
    else:
        sample_df = df.tail(10)

    for idx, (_, row) in enumerate(sample_df.iterrows(), start=1):
        streamer = str(row.get("streamer", "-"))[:20]
        label = str(row.get("label", "-"))[:10]
        text = str(row.get("text", "")).replace("\n", " ").strip()[:65]
        print(f"{idx:2d}. [{label:10s}] ({streamer:20s}) -> {text}")
    print("============================================================\n")


if __name__ == "__main__":
    main()
