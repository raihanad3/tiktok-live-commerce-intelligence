@echo off
chcp 65001 >nul
setlocal
set "ROOT_DIR=%~dp0.."
for %%I in ("%ROOT_DIR%") do set "ROOT_DIR=%%~fI"

echo ============================================================================
echo   TIKPULSE - PENDAFTARAN WINDOWS TASK SCHEDULER OTOMATIS (F-02)
echo   Menjadwalkan Batch Harvester ^& Retraining ML setiap hari jam 12:30 ^& 19:30
echo ============================================================================
echo.

set "CMD_RUN=\"%ROOT_DIR%\run_harvest_demo.bat\" --no-pause"

schtasks /Create /TN "TikPulse_Batch_Siang" /TR "%CMD_RUN%" /SC DAILY /ST 12:30 /F
schtasks /Create /TN "TikPulse_Batch_Malam" /TR "%CMD_RUN%" /SC DAILY /ST 19:30 /F

echo.
echo [SELESAI] Jadwal Windows Task Scheduler berhasil didaftarkan!
echo  - TikPulse_Batch_Siang : Setiap hari pukul 12:30 WIB
echo  - TikPulse_Batch_Malam : Setiap hari pukul 19:30 WIB
echo.
echo Untuk menghapus jadwal nanti, jalankan:
echo   schtasks /Delete /TN "TikPulse_Batch_Siang" /F
echo   schtasks /Delete /TN "TikPulse_Batch_Malam" /F
pause
