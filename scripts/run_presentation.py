"""
TikPulse - Fast Single-Process Presentation Runner
Menjalankan seluruh Bagian 1-5 dalam satu proses Python (1x import) agar
demonstrasi presentasi selesai dalam ~15-20 detik tanpa jeda cold-start berulang.
"""

import os
import sys
import json
import asyncio
import argparse

ROOT_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(ROOT_DIR, "src"))
sys.path.insert(0, os.path.join(ROOT_DIR, "scripts"))

import show_scheduler_status
import show_harvest_data
import compare_ml_before_after
import show_gold_summary
from ingestion.tiktok_batch_harvester import run_batch_harvest
from ml.train_intent_model import train_and_evaluate


def maybe_pause(step_mode: bool):
    if step_mode:
        input("\nTekan ENTER untuk lanjut ke bagian berikutnya...")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--step", action="store_true", help="Jeda setiap bagian untuk presentasi")
    parser.add_argument("--duration", type=int, default=4, help="Durasi panen live (detik)")
    args = parser.parse_args()

    print("============================================================================")
    print("[BAGIAN 1/6] KONSEP PENJADWALAN BATCH (12:30 WIB & 19:30 WIB)")
    print("============================================================================")
    print("PENJELASAN:")
    print("  * Berbeda dengan Streaming yang memantau 1 toko terus-menerus secara")
    print("    real-time, jalur Batch dijadwalkan pada pukul 12:30 WIB dan 19:30 WIB.")
    print("  * Alasan pemilihan jam: 12:30 WIB adalah jam istirahat siang dan 19:30 WIB")
    print("    adalah prime-time malam saat interaksi penonton TikTok Live paling tinggi.")
    print("  * Sistem juga mendukung interval berkala & Windows Task Scheduler.\n")
    show_scheduler_status.main()
    maybe_pause(args.step)

    print("\n============================================================================")
    print(f"[BAGIAN 2/6] MULTI-ROOM TIKTOK LIVE BATCH HARVESTER (PANEN {args.duration} DETIK)")
    print("============================================================================")
    print("PENJELASAN:")
    print("  * Harvester menyambung ke beberapa live toko yang sedang berjalan secara")
    print("    PARALEL (asyncio) untuk memanen komentar asli penonton Indonesia.")
    print("  * Dilengkapi Graceful Save (try/finally): jika dihentikan di tengah jalan")
    print("    dengan CTRL+C, komentar yang sudah tertangkap tetap tersimpan ke disk.\n")
    res = asyncio.run(run_batch_harvest(niche_filter="skincare", duration_sec=args.duration))
    print("\n[HARVEST SUMMARY]")
    print(json.dumps(res, indent=2, ensure_ascii=False))
    maybe_pause(args.step)

    print("\n============================================================================")
    print("[BAGIAN 3/6] BUKTI DATA RIIL & PELABELAN WEAK SUPERVISION")
    print("============================================================================")
    print("PENJELASAN:")
    print("  * Data mentah disimpan ke Bronze JSONL (lengkap dengan MD5 Checksum),")
    print("    lalu dibersihkan ke Silver Parquet dan diberi label awal otomatis")
    print("    (INTENT_BUY, QUESTION, COMPLAINT, CASUAL) lewat pola slang Indonesia.")
    print("  * Selanjutnya dilakukan deduplikasi untuk mencegah data leakage.")
    show_harvest_data.main()
    maybe_pause(args.step)

    print("============================================================================")
    print("[BAGIAN 4/6] PEMBUKTIAN AKURASI ML: SEBELUM vs SESUDAH HARVESTER")
    print("============================================================================")
    print("PENJELASAN:")
    print("  * Offline Batch Training -> Online Streaming Prediction.")
    print("  * Uji apple-to-apple pada test set komentar TikTok nyata membuktikan")
    print("    pelatihan dari data Harvester mendongkrak akurasi model memahami slang")
    print("    (seperti: eta, spill, co, bb, tb) dibanding baseline 32 kalimat saja.")
    compare_ml_before_after.main()
    train_and_evaluate()
    maybe_pause(args.step)

    print("\n============================================================================")
    print("[BAGIAN 5/6] MEDALLION GOLD MART: RADAR NICHE & BENCHMARK HOST")
    print("============================================================================")
    print("PENJELASAN:")
    print("  * Selain melatih ML, data Harvester diolah menjadi Gold Mart")
    print("    (mart_niche_benchmark) agar Host tahu: rata-rata Niat Beli kompetitor,")
    print("    Jam Emas industri (WIB), serta topik paling ramai di pasar.")
    show_gold_summary.main()
    maybe_pause(args.step)


if __name__ == "__main__":
    main()
