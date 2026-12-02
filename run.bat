@echo off
setlocal EnableDelayedExpansion
chcp 65001 >nul
cd /d "%~dp0"
title TikPulse - Presentasi ^& Demo Sistem (Batch Harvester + Streaming + ML)

set "STEP_FLAG="
set "NO_SERVER=0"
set "RUN_TESTS=0"
for %%A in (%*) do (
    if "%%A"=="--step" set "STEP_FLAG=--step"
    if "%%A"=="--no-server" set "NO_SERVER=1"
    if "%%A"=="--test" set "RUN_TESTS=1"
)

echo ============================================================================
echo   TIKPULSE: REAL-TIME LIVE COMMERCE INTELLIGENCE PLATFORM
echo   Mode Presentasi Terpandu (Penjelasan Konsep + Bukti Eksekusi Nyata)
echo ============================================================================
echo   Memuat modul sistem... (hanya 1x startup cepat)
echo.

python -u scripts\run_presentation.py %STEP_FLAG% --duration 4

if not "%RUN_TESTS%"=="1" goto :skip_tests
echo ============================================================================
echo [EKSTRA] VERIFIKASI OTOMATIS ^& AUDIT KEAMANAN RBAC - PYTEST
echo ============================================================================
pytest tests -v
echo.
if defined STEP_FLAG pause
:skip_tests

if not "%NO_SERVER%"=="1" goto :start_server
echo ============================================================================
echo [SELESAI] Presentasi ^& verifikasi pipeline selesai - mode --no-server.
echo ============================================================================
goto :EOF

:start_server
echo ============================================================================
echo [BAGIAN 6/6] MENJALANKAN LIVE HOST COCKPIT DASHBOARD ^& REST API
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

start "" cmd /c "timeout /t 2 >nul && start http://127.0.0.1:8000/ && start http://127.0.0.1:8000/docs"
python -u -m uvicorn src.serving.app:app --host 127.0.0.1 --port 8000
pause
