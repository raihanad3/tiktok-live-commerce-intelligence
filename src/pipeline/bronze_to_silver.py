"""
TikPulse - Medallion Bronze to Silver Processor (F-03, F-05, F-06, F-08, F-12)
Fungsi:
  1. Membaca stream event dari Redpanda (Raw Bronze)
  2. Deduplikasi berbasis event_id unik
  3. Quality Gate (Not-null, Range check, DLQ routing)
  4. Penggabungan dengan Data Batch Katalog Produk (Etalase Extraction)
  5. Machine Learning Online Inference (Intent Prediction)
  6. Penyimpanan ke Silver Layer (Parquet format)
"""

import os
import re
import json
import time
import joblib
import sqlite3
from collections import OrderedDict
import pandas as pd
from datetime import datetime, timezone
from kafka import KafkaConsumer, KafkaProducer
import sys
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from common.store_catalog import get_store_catalog

# Konfigurasi Broker & File
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_RAW = os.getenv("REDPANDA_TOPIC_RAW", "tiktok.events.raw")
TOPIC_DLQ = os.getenv("REDPANDA_TOPIC_DLQ", "tiktok.events.dlq")
CATALOG_PATH = os.path.join(os.path.dirname(__file__), "..", "..", "data", "batch", "catalog_products.csv")
MODEL_PATH = os.path.join(os.path.dirname(__file__), "..", "ml", "model_intent.joblib")
SILVER_OUTPUT_DIR = os.path.join(os.path.dirname(__file__), "..", "..", "data", "silver")
DLQ_OUTPUT_FILE = os.path.join(os.path.dirname(__file__), "..", "..", "data", "dlq", "dlq_events.jsonl")
DEFAULT_DEDUP_DB_PATH = os.path.join(SILVER_OUTPUT_DIR, "_dedup_state.db")

# Pastikan folder silver & dlq ada
os.makedirs(SILVER_OUTPUT_DIR, exist_ok=True)
os.makedirs(os.path.dirname(DLQ_OUTPUT_FILE), exist_ok=True)


class BoundedDedupStore:
    """Penyimpanan event_id terdeduplikasi: bounded LRU di RAM + opsional SQLite persisten."""

    def __init__(self, max_memory_items: int = 50000, db_path: str = None):
        self.max_memory_items = max_memory_items
        self._seen = OrderedDict()
        self.db_path = db_path
        if self.db_path:
            os.makedirs(os.path.dirname(self.db_path), exist_ok=True)
            with sqlite3.connect(self.db_path, timeout=10.0) as conn:
                conn.execute("PRAGMA journal_mode=WAL;")
                conn.execute(
                    "CREATE TABLE IF NOT EXISTS seen_events (event_id TEXT PRIMARY KEY, seen_at REAL)"
                )

    def seen_or_add(self, event_id: str) -> bool:
        """Mengembalikan True jika event_id sudah pernah terlihat; jika belum, catat dan kembalikan False."""
        if event_id in self._seen:
            self._seen.move_to_end(event_id)
            return True

        if self.db_path:
            with sqlite3.connect(self.db_path, timeout=10.0) as conn:
                cur = conn.execute(
                    "INSERT OR IGNORE INTO seen_events (event_id, seen_at) VALUES (?, ?)",
                    (event_id, time.time()),
                )
                if cur.rowcount == 0:
                    self._remember_in_ram(event_id)
                    return True

        self._remember_in_ram(event_id)
        return False

    def _remember_in_ram(self, event_id: str) -> None:
        self._seen[event_id] = True
        if len(self._seen) > self.max_memory_items:
            self._seen.popitem(last=False)


class BronzeToSilverProcessor:
    def __init__(self, dedup_db_path: str = None, dlq_file_path: str = DLQ_OUTPUT_FILE):
        self.dedup_store = BoundedDedupStore(db_path=dedup_db_path)
        self.dlq_file_path = dlq_file_path
        self._model_mtime = None
        self.model = self._load_ml_model()
        self.catalog_df = self._load_catalog()
        self.quality_report = {"passed": 0, "failed_quarantine": 0, "duplicates_skipped": 0}

    def _load_ml_model(self):
        """Memuat model inferensi ML serta mencatat mtime untuk hot-reload."""
        if os.path.exists(MODEL_PATH):
            try:
                self._model_mtime = os.path.getmtime(MODEL_PATH)
                print(f"[PROCESSOR] Memuat model ML dari {MODEL_PATH}")
                return joblib.load(MODEL_PATH)
            except Exception as e:
                print(f"[WARN] Gagal memuat model: {e}")
        return None

    def _maybe_reload_model(self):
        """Muat ulang model otomatis jika file model_intent.joblib di disk diperbarui."""
        if os.path.exists(MODEL_PATH):
            try:
                mtime = os.path.getmtime(MODEL_PATH)
                if self._model_mtime is None or mtime > self._model_mtime:
                    self.model = joblib.load(MODEL_PATH)
                    self._model_mtime = mtime
            except Exception as e:
                print(f"[WARN] Gagal hot-reload model: {e}")

    def _load_catalog(self):
        """Memuat katalog batch untuk pengayaan etalase."""
        if os.path.exists(CATALOG_PATH):
            return pd.read_csv(CATALOG_PATH)
        return pd.DataFrame()

    def extract_etalase_number(self, text: str, catalog_df: pd.DataFrame = None):
        """Ekstraksi nomor etalase dari komentar menggunakan regex presisi dan keyword matching."""
        if not text:
            return None

        # Pola 1: 'no 1', 'nomor 2', 'etalase 3', 'eta 4', 'etls 4', 'spill 5', '#6', 'co no 10'
        # Hindari salah tangkap kuantitas/harga setelah 'co'/'no' seperti 'co 2 pcs' atau 'co 100k'
        match = re.search(
            r'\b(?:(?:co\s+)?(?:no|nomor|etalase|etls|eta)|spill)\s*([0-9]{1,2})(?!\s*(?:pcs|buah|biji|pack|lusin|k|rb|ribu|jt|juta|%|cm|kg|gr|ml)\b)|#\s*([0-9]{1,2})\b',
            text,
            re.IGNORECASE,
        )
        if match:
            val = match.group(1) or match.group(2)
            if val:
                return int(val)

        # Pola 2: Cocokkan kata kunci produk dari katalog (pilih keyword paling spesifik)
        target_df = catalog_df if catalog_df is not None and not catalog_df.empty else self.catalog_df
        if not target_df.empty:
            text_lower = text.lower()
            best_match = None
            max_kw_len = 0
            for _, row in target_df.iterrows():
                keywords = str(row.get("keywords", "")).split(",")
                for kw in keywords:
                    kw_clean = kw.strip().lower()
                    if kw_clean and len(kw_clean) >= 3 and kw_clean in text_lower:
                        if len(kw_clean) > max_kw_len:
                            max_kw_len = len(kw_clean)
                            best_match = int(row["etalase_no"])
            if best_match:
                return best_match
        return None

    @staticmethod
    def extract_product_subject(text: str) -> str:
        """Mengekstrak kemungkinan subjek/nama produk dari komentar live jika belum ada di katalog resmi."""
        if not text:
            return ""
        # Hapus kata-kata percakapan umum live stream menggunakan \b (word boundaries) agar kata dasar tetap utuh
        cleaned = re.sub(
            r'\b(?:kak|kakak|ka|min|mimin|host|tolong|dong|spill|etalase|etls|eta|nomor|no|checkout|co|ready|ga|gak|ngga|nggak|ada|yg|yang|warna|size|ukuran|bisa|cod|promo|diskon|murah|banget|nih|ya|gas|skrg|sekarang|order|beli|cek|in|ke|dari|untuk|buat|mau|saya|sy|sdh|udh|udah|aku|ku|plis|please|\#|[0-9]+)\b',
            ' ',
            text,
            flags=re.IGNORECASE
        )
        cleaned = re.sub(r'[\?\!\#\*\@\(\)\[\]\.\,\:\;]', ' ', cleaned)
        cleaned = re.sub(r'\s+', ' ', cleaned).strip()
        words = cleaned.split()
        if words:
            sub = " ".join(words[:4]).strip()
            if len(sub) >= 2:
                return sub.title()
        return ""

    def validate_quality_gate(self, event: dict) -> tuple[bool, str]:
        """
        Quality Gate (F-08):
        - event_id wajib ada dan tidak kosong
        - event_type valid (jika disertakan)
        - comment_text tidak boleh kosong & tidak melebihi batas wajar
        - nilai gift (diamond_count / repeat_count) tidak boleh negatif
        """
        event_id = event.get("event_id")
        if not event_id or str(event_id).strip() == "":
            return False, "EMPTY_EVENT_ID"

        event_type = event.get("event_type")
        if event_type and event_type not in {"comment", "gift", "room_stats", "oec_shopping"}:
            return False, f"INVALID_EVENT_TYPE:{event_type}"

        data = event.get("data", {})
        if not isinstance(data, dict):
            return False, "INVALID_DATA_PAYLOAD"

        if event_type == "comment":
            comment = data.get("comment_text")
            if not comment or str(comment).strip() == "":
                return False, "EMPTY_COMMENT_TEXT"
            if len(str(comment)) > 1000:
                return False, "COMMENT_TOO_LONG"

        if event_type == "gift":
            try:
                diamond = float(data.get("diamond_count", 0))
                repeat = int(data.get("repeat_count", 1))
                if diamond < 0 or repeat < 1:
                    return False, "NEGATIVE_GIFT_VALUE"
            except (TypeError, ValueError):
                return False, "INVALID_GIFT_NUMERIC"

        return True, "PASSED"

    def _record_dlq(self, raw_event: dict, reason: str, producer: KafkaProducer = None) -> None:
        dlq_entry = {
            "event": raw_event,
            "quarantine_reason": reason,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        if producer:
            producer.send(TOPIC_DLQ, value=dlq_entry)
        elif self.dlq_file_path:
            try:
                os.makedirs(os.path.dirname(self.dlq_file_path), exist_ok=True)
                with open(self.dlq_file_path, "a", encoding="utf-8") as f:
                    f.write(json.dumps(dlq_entry, ensure_ascii=False) + "\n")
            except Exception:
                pass

    def process_single_event(self, raw_event: dict, producer: KafkaProducer = None) -> dict:
        """Memproses 1 event mentah dari Bronze ke Silver."""
        event_id = str(raw_event.get("event_id") or "").strip()

        # 1. Quality Gate (F-08) sebelum mencatat seen_event_id agar event tanpa event_id tetap ke DLQ
        is_valid, reason = self.validate_quality_gate(raw_event)
        if not is_valid:
            self.quality_report["failed_quarantine"] += 1
            print(f"[DLQ] Event {event_id or '<EMPTY>'} ditolak karena {reason}. Diteruskan ke DLQ.")
            self._record_dlq(raw_event, reason, producer)
            return None

        # 2. Deduplikasi (F-05)
        if self.dedup_store.seen_or_add(event_id):
            self.quality_report["duplicates_skipped"] += 1
            return None

        self.quality_report["passed"] += 1
        data = raw_event.get("data", {})
        event_type = raw_event.get("event_type")

        # 3. Pengayaan & Ekstraksi Data
        extracted_etalase = None
        ml_intent = "UNKNOWN"
        ml_score = 0.0

        streamer = raw_event.get("streamer") or "@tokobaju"
        store_cat = get_store_catalog(streamer)

        if event_type == "comment":
            comment_text = data.get("comment_text", "")
            extracted_etalase = self.extract_etalase_number(comment_text, store_cat)

            # 4. ML Inference (F-12) dengan auto hot-reload bila file model berubah
            self._maybe_reload_model()
            if self.model:
                try:
                    pred = self.model.predict([comment_text])[0]
                    proba = self.model.predict_proba([comment_text]).max() if hasattr(self.model, "predict_proba") else 0.85
                    ml_intent = pred
                    ml_score = round(float(proba), 4)
                except Exception:
                    ml_intent = "INFERENCE_ERROR"

        # Konversi Gift Koin ke Rupiah
        gift_val_idr = 0
        if event_type == "gift":
            diamond = data.get("diamond_count", 0)
            repeat = data.get("repeat_count", 1)
            gift_val_idr = diamond * repeat * 250  # 1 koin ~ Rp 250

        # Ambil detail produk dari katalog toko yang sesuai (tanpa mengarang harga palsu jika tidak ada di katalog)
        product_name = None
        price_idr = None
        if extracted_etalase and not store_cat.empty:
            matched = store_cat[store_cat["etalase_no"] == extracted_etalase]
            if not matched.empty:
                product_name = str(matched.iloc[0]["product_name"])
                price_idr = int(matched.iloc[0]["price_idr"])
            else:
                subj = self.extract_product_subject(data.get("comment_text", "")) if event_type == "comment" else ""
                product_name = f"Etalase #{extracted_etalase} - {subj}" if subj else f"Etalase #{extracted_etalase}"
                price_idr = None

        silver_record = {
            "event_id": event_id,
            "session_id": raw_event.get("session_id"),
            "streamer": raw_event.get("streamer"),
            "event_type": event_type,
            "event_time": raw_event.get("event_time"),
            "processing_time": datetime.now(timezone.utc).isoformat(),
            "user_id": data.get("user_id"),
            "nickname": data.get("nickname"),
            "comment_text": data.get("comment_text"),
            "extracted_etalase": extracted_etalase,
            "matched_product_name": product_name,
            "matched_price_idr": price_idr,
            "ml_intent": ml_intent,
            "ml_confidence_score": ml_score,
            "gift_name": data.get("gift_name"),
            "gift_value_idr": gift_val_idr
        }

        return silver_record

def run_consumer():
    """Menjalankan stream consumer berkelanjutan dengan manual offset commit (anti data-loss)."""
    processor = BronzeToSilverProcessor(dedup_db_path=DEFAULT_DEDUP_DB_PATH)
    
    try:
        consumer = KafkaConsumer(
            TOPIC_RAW,
            bootstrap_servers=KAFKA_BOOTSTRAP.split(","),
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            group_id="tikpulse_silver_group"
        )
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP.split(","),
            value_serializer=lambda v: json.dumps(v).encode("utf-8")
        )
        print(f"[CONSUMER] Berhasil mendengarkan Redpanda Topic: {TOPIC_RAW}")
    except Exception as e:
        print(f"[CONSUMER ERROR] Gagal terhubung ke broker: {e}")
        return

    buffer = []
    last_flush = time.time()

    for message in consumer:
        raw = message.value
        silver_record = processor.process_single_event(raw, producer)
        if silver_record:
            buffer.append(silver_record)
            print(f"[SILVER] Event: {silver_record['event_type']} | Intent: {silver_record['ml_intent']} | Etalase: {silver_record['extracted_etalase']}")

        # Simpan ke Parquet terpartisi (year/month/day/hour) setiap 20 records atau setiap 10 detik, lalu commit offset
        if len(buffer) >= 20 or (time.time() - last_flush > 10 and buffer):
            df_silver = pd.DataFrame(buffer)
            now_utc = datetime.now(timezone.utc)
            part_dir = os.path.join(
                SILVER_OUTPUT_DIR,
                f"year={now_utc.strftime('%Y')}",
                f"month={now_utc.strftime('%m')}",
                f"day={now_utc.strftime('%d')}",
                f"hour={now_utc.strftime('%H')}",
            )
            os.makedirs(part_dir, exist_ok=True)
            timestamp_str = now_utc.strftime("%Y%m%d_%H%M%S_%f")
            parquet_path = os.path.join(part_dir, f"silver_events_{timestamp_str}.parquet")
            df_silver.to_parquet(parquet_path, engine="pyarrow", index=False)
            consumer.commit()
            print(f" -> [PARQUET SAVED & COMMITTED] {len(buffer)} baris disimpan ke: {parquet_path}")
            buffer.clear()
            last_flush = time.time()

if __name__ == "__main__":
    run_consumer()
