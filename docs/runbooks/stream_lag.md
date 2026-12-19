# Runbook: Stream Consumer High Lag (`StreamConsumerHighLag`)

- **Alert Expression:** `tikpulse_stream_consumer_lag_messages > 100` (`for: 30s`)
- **Severity:** Warning
- **Gejala:** Buffer event sebelum flush ke Silver Parquet melebihi 100 pesan atau consumer Redpanda tertinggal.
- **Langkah Penanganan:**
  1. Cek jumlah pesan tertunda pada Redpanda via `docker exec tikpulse_redpanda rpk group describe tikpulse_silver_group`.
  2. Pastikan disk I/O lokal/MinIO dan database SQLite/PostgreSQL tidak mengalami lock (`WAL` aktif di SQLite).
  3. Jika trafik mega-live sangat tinggi, jalankan consumer paralel tambahan dalam `tikpulse_silver_group` (maksimal 3 sesuai jumlah partisi).
