# Runbook: Core Service Recovery (`CoreServiceDown`)

- **Alert Expression:** `up == 0` (`for: 15s`)
- **Severity:** Disaster
- **Gejala:** Salah satu target scrape Prometheus (`redpanda`, `tikpulse_api`, atau `prometheus`) tidak merespons.
- **Langkah Penanganan:**
  1. Cek status container dengan `docker compose ps`.
  2. Jalankan ulang service yang mati: `docker compose up -d <service>`.
  3. Jika `tikpulse_api` berhenti, nyalakan ulang Uvicorn (`uvicorn src.serving.app:app --host 0.0.0.0 --port 8000`).
  4. Untuk verifikasi integritas backup & restore Gold DB, jalankan `python scripts/backup_restore_test.py`.
