@echo off
setlocal EnableDelayedExpansion
chcp 65001 >nul
cd /d "%~dp0"
title TikPulse - Demo Data Batch Harvester ^& Perbandingan Akurasi ML

echo ============================================================================
echo   TIKPULSE: DEMO KHUSUS DATA HARVESTER ^& PERBANDINGAN AKURASI ML
echo   Fokus: Bukti Panen Data Nyata TikTok Live -^> Evaluasi Sebelum vs Sesudah
echo ============================================================================
echo.

echo [1/4] Menjalankan Multi-Room TikTok Live Batch Harvester (10 detik)...
echo       (Menyambung paralel ke room TikTok yang sedang live untuk panen chat asli)
python src\ingestion\tiktok_batch_harvester.py --niche skincare --duration 10
echo.

echo [2/4] Menampilkan Bukti Dataset Hasil Panen TikTok Batch Harvester...
python scripts\show_harvest_data.py
echo.

echo [3/4] Perbandingan Akurasi ML: SEBELUM vs SESUDAH Pakai Harvester...
python scripts\compare_ml_before_after.py
echo.

echo [4/4] Melatih Ulang Model Produksi dengan Dataset Terbaru + Update Benchmark...
python src\ml\train_intent_model.py
python src\pipeline\silver_to_gold.py
echo.

echo ============================================================================
echo   SELESAI! Data Harvest ^& Perbandingan Akurasi ML berhasil ditampilkan.
echo ============================================================================
if not "%~1"=="--no-pause" pause
