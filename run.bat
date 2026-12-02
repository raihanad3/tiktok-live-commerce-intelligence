@echo off
setlocal EnableDelayedExpansion
chcp 65001 >nul
cd /d "%~dp0"
title TikPulse - Presentasi ^& Demo Sistem (Batch Harvester + Streaming + ML)

set "STEP_PAUSE=0"
set "NO_SERVER=0"
for %%A in (%*) do (
    if "%%A"=="--step" set "STEP_PAUSE=1"
    if "%%A"=="--no-server" set "NO_SERVER=1"
)

echo ============================================================================
echo   TIKPULSE: REAL-TIME LIVE COMMERCE INTELLIGENCE PLATFORM
echo   Mode Presentasi Terpandu (Penjelasan Konsep + Bukti Eksekusi Nyata)
echo ============================================================================
echo.

echo ============================================================================
echo [BAGIAN 1/7] KONSEP PENJADWALAN BATCH (12:30 WIB ^& 19:30 WIB)
echo ============================================================================
echo PENJELASAN:
echo   * Berbeda dengan Streaming yang memantau 1 toko terus-menerus secara
echo     real-time, jalur Batch dijadwalkan pada pukul 12:30 WIB dan 19:30 WIB.
echo   * Alasan pemilihan jam: 12:30 WIB adalah jam istirahat siang dan 19:30 WIB
echo     adalah prime-time malam saat interaksi penonton TikTok Live paling tinggi.
echo   * Sistem juga mendukung interval berkala ^& Windows Task Scheduler.
echo.
python scripts\show_scheduler_status.py
echo.
if "%STEP_PAUSE%"=="1" pause

echo ============================================================================
echo [BAGIAN 2/7] MULTI-ROOM TIKTOK LIVE BATCH HARVESTER (PANEN PARALEL)
echo ============================================================================
echo PENJELASAN:
echo   * Harvester menyambung ke beberapa live toko yang sedang berjalan secara
echo     PARALEL (asyncio) untuk memanen komentar asli penonton Indonesia.
echo   * Dilengkapi Graceful Save (try/finally): jika dihentikan di tengah jalan
echo     dengan CTRL+C, komentar yang sudah tertangkap tetap tersimpan ke disk.
echo.
python src\ingestion\tiktok_batch_harvester.py --niche skincare --duration 10
echo.
if "%STEP_PAUSE%"=="1" pause

echo ============================================================================
echo [BAGIAN 3/7] BUKTI DATA RIIL ^& PELABELAN WEAK SUPERVISION
echo ============================================================================
echo PENJELASAN:
echo   * Data mentah disimpan ke Bronze JSONL (lengkap dengan MD5 Checksum),
echo     lalu dibersihkan ke Silver Parquet dan diberi label awal otomatis
echo     (INTENT_BUY, QUESTION, COMPLAINT, CASUAL) lewat pola slang Indonesia.
echo   * Selanjutnya dilakukan deduplikasi untuk mencegah data leakage.
echo.
python scripts\show_harvest_data.py
echo.
if "%STEP_PAUSE%"=="1" pause

echo ============================================================================
echo [BAGIAN 4/7] PEMBUKTIAN AKURASI ML: SEBELUM vs SESUDAH HARVESTER
echo ============================================================================
echo PENJELASAN:
echo   * Offline Batch Training -^> Online Streaming Prediction.
echo   * Uji apple-to-apple pada test set komentar TikTok nyata membuktikan
echo     pelatihan dari data Harvester mendongkrak akurasi model memahami slang
echo     (seperti: eta, spill, co, bb, tb) dibanding baseline 32 kalimat saja.
echo.
python scripts\compare_ml_before_after.py
python src\ml\train_intent_model.py
echo.
if "%STEP_PAUSE%"=="1" pause

echo ============================================================================
echo [BAGIAN 5/7] MEDALLION GOLD MART: RADAR NICHE ^& BENCHMARK HOST
echo ============================================================================
echo PENJELASAN:
echo   * Selain melatih ML, data Harvester diolah menjadi Gold Mart
echo     (mart_niche_benchmark) agar Host tahu: rata-rata Niat Beli kompetitor,
echo     Jam Emas industri (WIB), serta topik paling ramai di pasar.
echo.
python src\pipeline\silver_to_gold.py
python scripts\show_gold_summary.py
echo.
if "%STEP_PAUSE%"=="1" pause

echo ============================================================================
echo [BAGIAN 6/7] VERIFIKASI OTOMATIS ^& AUDIT KEAMANAN RBAC (PYTEST)
echo ============================================================================
echo PENJELASAN:
echo   * Memverifikasi integritas API, Role-Based Access Control (Viewer vs Admin),
echo     validasi ML, dan Quality Gate pipeline tanpa ada error regresi.
echo.
pytest tests -v
echo.
if "%STEP_PAUSE%"=="1" pause

if "%NO_SERVER%"=="1" (
    echo ============================================================================
    echo [SELESAI] Presentasi ^& verifikasi pipeline selesai - mode --no-server.
    echo ============================================================================
    goto :EOF
)

echo ============================================================================
echo [BAGIAN 7/7] MENJALANKAN LIVE HOST COCKPIT DASHBOARD ^& REST API
echo ============================================================================
echo PENJELASAN:
echo   * Menyalakan FastAPI Server + Live Streaming Engine (port 8000).
echo   * Di browser, kartu "Radar Niche ^& Batch ML" akan menampilkan hasil
echo     Batch Harvester serta jadwal otomatis berikutnya secara langsung.
echo   * Dashboard UI : http://127.0.0.1:8000/
echo   * Swagger API  : http://127.0.0.1:8000/docs
echo   * Tekan CTRL+C kapan saja untuk menghentikan server.
echo ============================================================================
echo.

for /f "tokens=5" %%a in ('netstat -aon 2^>nul ^| findstr ":8000 " ^| findstr "LISTENING"') do (
    taskkill /F /PID %%a >nul 2>&1
)

start "" cmd /c "timeout /t 4 >nul && start http://127.0.0.1:8000/ && start http://127.0.0.1:8000/docs"
python -u -m uvicorn src.serving.app:app --host 127.0.0.1 --port 8000
pause
