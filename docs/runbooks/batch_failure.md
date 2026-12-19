# Runbook: Batch Ingestion Job Failure (`BatchIngestionJobFailed`)

- **Alert Expression:** `tikpulse_batch_job_last_status == 0` (`for: 1m`)
- **Severity:** Critical
- **Gejala:** Endpoint `/metrics` melaporkan status batch gagal (`0`) karena error parsing CSV, koneksi jaringan TikTokLive terputus, atau kegagalan retraining ML.
- **Langkah Penanganan:**
  1. Periksa status scheduler melalui `GET /api/v1/batch/schedule` atau jalankan `python scripts/show_scheduler_status.py`.
  2. Cek log worker `app.py` untuk traceback pada `execute_scheduled_batch_job`.
  3. Verifikasi file `data/batch/catalog_products.csv` dan `data/batch/harvested_labeled_comments.csv` tidak korup.
  4. Jalankan ulang secara manual via `python src/ingestion/batch_loader.py` atau `POST /api/v1/batch/harvest/run` dengan peran `admin`.
