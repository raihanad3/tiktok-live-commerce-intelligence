@echo off
setlocal EnableDelayedExpansion
chcp 65001 >nul
cd /d "%~dp0"
title TikPulse - End-to-End Data Platform Demo

echo ============================================================================
echo   TIKPULSE: REAL-TIME LIVE COMMERCE INTELLIGENCE PLATFORM (RUN ALL)
echo   Arsitektur: Medallion (Bronze -^> Silver -^> Gold) + Batch Harvester + ML
echo ============================================================================
echo.

python --version >nul 2>&1
if errorlevel 1 (
    echo [ERROR] Python tidak ditemukan di PATH. Pastikan Python sudah terinstal.
    pause
    exit /b 1
)

echo [STEP 1/7] Batch Ingestion Katalog Produk (F-02: MD5 Checksum ^& Idempotent)...
python src\ingestion\batch_loader.py
echo.

echo [STEP 2/7] Menjalankan Multi-Room TikTok Live Batch Harvester (10 detik)...
echo            (Menyambung ke room TikTok Live aktif untuk panen data nyata)
python src\ingestion\tiktok_batch_harvester.py --niche skincare --duration 10
echo.

echo [STEP 3/7] Menjalankan End-to-End Medallion Demo Pipeline (Bronze -^> Silver -^> Gold)...
python scripts\run_demo_pipeline.py
echo.

echo [STEP 4/7] Pelatihan Ulang Model ML ^& Perbandingan Akurasi (Sebelum vs Sesudah Harvester)...
python src\ml\train_intent_model.py
python scripts\compare_ml_before_after.py
echo.

echo [STEP 5/7] Agregasi ^& Ringkasan Gold Analytical Marts (PostgreSQL / SQLite ACID)...
python src\pipeline\silver_to_gold.py
python scripts\show_gold_summary.py
echo.

echo [STEP 6/7] Menjalankan Automated Unit Tests ^& Security Audit (F-16, F-18)...
pytest tests -v
if errorlevel 1 (
    echo [WARN] Terdapat unit test yang gagal. Periksa log di atas.
)
echo.

if "%~1"=="--no-server" (
    echo [INFO] Flag --no-server aktif. Selesai tanpa menyalakan web server.
    goto :EOF
)

echo [STEP 7/7] Menyalakan TikPulse Live Host Cockpit Dashboard ^& REST API...
echo  -^> Dashboard UI : http://127.0.0.1:8000/
echo  -^> Swagger API  : http://127.0.0.1:8000/docs
echo  -^> Tekan CTRL+C di jendela ini kapan saja untuk menghentikan server.
echo.

REM Bersihkan port 8000 jika masih terpakai oleh proses sebelumnya
for /f "tokens=5" %%a in ('netstat -aon 2^>nul ^| findstr ":8000 " ^| findstr "LISTENING"') do (
    taskkill /F /PID %%a >nul 2>&1
)

REM Buka browser otomatis setelah 4 detik agar Uvicorn siap terlebih dahulu
start "" cmd /c "timeout /t 4 >nul && start http://127.0.0.1:8000/ && start http://127.0.0.1:8000/docs"

python -u -m uvicorn src.serving.app:app --host 127.0.0.1 --port 8000
pause
