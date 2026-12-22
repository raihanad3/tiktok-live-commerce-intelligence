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
import threading
from collections import OrderedDict
import pandas as pd
from datetime import datetime, timezone
from kafka import KafkaConsumer, KafkaProducer
import sys
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from common.store_catalog import get_store_catalog, get_catalog_cache_version

_ETALASE_PATTERN = re.compile(
    r'\b(?:(?:co\s+)?(?:no|nomor|etalase|etls|eta)|spill)\s*([0-9]{1,2})(?!\s*(?:pcs|buah|biji|pack|lusin|k|rb|ribu|jt|juta|%|cm|kg|gr|ml)\b)|#\s*([0-9]{1,2})\b',
    re.IGNORECASE,
)
_PRODUCT_SUBJECT_CLEAN_RE = re.compile(
    r'\b(?:kak|kakak|ka|min|mimin|host|tolong|dong|spill|etalase|etls|eta|nomor|no|checkout|co|ready|ga|gak|ngga|nggak|ada|yg|yang|warna|size|ukuran|bisa|cod|promo|diskon|murah|banget|nih|ya|gas|skrg|sekarang|order|beli|cek|in|ke|dari|untuk|buat|mau|saya|sy|sdh|udh|udah|aku|ku|plis|please|\#|[0-9]+)\b',
    re.IGNORECASE,
)
_PRODUCT_SUBJECT_PUNCT_RE = re.compile(r'[\?\!\#\*\@\(\)\[\]\.\,\:\;]')
_MULTI_SPACE_RE = re.compile(r'\s+')

# Pre-compiled Hybrid Context Guard regexes (mencegah false CASUAL / false COMPLAINT pada chat singkat)
_COMPLAINT_SIGNAL_RE = re.compile(
    r'\b(?:kecewa|robek|sobek|rusak|cacat|retur|refund|komplain|penipu|bohong|lama\s+banget|belum\s+dikirim|'
    r'(?:ga|gak|ngga|nggak|tidak)\s+(?:balas|dibalas|dikirim|sesuai)|salah\s+(?:kirim|warna|ukuran)|'
    r'beda\s+(?:warna|ukuran|model)|pecah|bocor|bolong|patah|penyok|noda|bau|palsu|nyesel|'
    r'jelek\s+banget|lelet|kotor|luntur|reject|riject|macet|putus|lepas|nyasar|nyangkut|'
    r'pudar|kadaluarsa|expired|molor|dirugikan)\b',
    re.IGNORECASE,
)
_BUY_SIGNAL_RE = re.compile(
    r'\b(?:checkout|check\s+out|co|beli|buy|order|pesan|ambil|keep|bungkus|fix|'
    r'mau\s+(?:co|beli|ambil|order|pesan)|(?:niat|berniat)\s+beli|'
    r'(?:udah|udh|sdh)\s+co|bisa\s+cod|cod|keranjang\s+kuning|link\s+beli|langsung\s+beli)\b',
    re.IGNORECASE,
)
_QUESTION_SIGNAL_RE = re.compile(
    r'(\?'
    r'|\b(?:apa|apakah|gimana|bagaimana|berapa|dimana|di\s+mana|kapan|siapa|muat|ukuran|size|'
    r'upsize|downsize|true\s+to\s+size|insole|outsole|lp|ld|bb|tb|lingkar|bahan|nerawang|melar|'
    r'ready|tersedia|stok|stock|cocok|aman|halal|ori|original|asli|tahan|rekomendasi|rekomen|'
    r'gaada|gada|gakada|tidak\s+ada|warna|shade|varian|ongkir|kirim\s+dari|tebel|tipis|resleting|spill|sepil)\b'
    r'|\b(?:ngga|nggak|ga|gak|gk|tidak|belum|blm|ada|bisa|muat|masuk|ready|upsize|downsize)\s+'
    r'(?:ka|kaa|kak|kakak|ks|kk|min|mimin|bang|bng|bg|sis|bro|gan|host)\b'
    r'|\b(?:ada|bisa|muat|masuk|ready|tahan|melar|nerawang|original|ori|upsize|downsize)\s+'
    r'(?:g|ga|gak|gk|ngga|nggak|tidak)\b)',
    re.IGNORECASE,
)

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
    """Penyimpanan event_id terdeduplikasi: bounded LRU di RAM + opsional SQLite WAL persisten."""

    def __init__(self, max_memory_items: int = 50000, db_path: str = None):
        self.max_memory_items = max_memory_items
        self._seen = OrderedDict()
        self.db_path = db_path
        self._lock = threading.Lock()
        self._conn = None
        if self.db_path:
            os.makedirs(os.path.dirname(self.db_path), exist_ok=True)
            self._conn = sqlite3.connect(self.db_path, timeout=10.0, check_same_thread=False)
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA synchronous=NORMAL;")
            self._conn.execute("PRAGMA busy_timeout=5000;")
            self._conn.execute("PRAGMA temp_store=MEMORY;")
            self._conn.execute(
                "CREATE TABLE IF NOT EXISTS seen_events (event_id TEXT PRIMARY KEY, seen_at REAL)"
            )
            self._conn.commit()

    def seen_or_add(self, event_id: str) -> bool:
        """Mengembalikan True jika event_id sudah pernah terlihat; jika belum, catat dan kembalikan False."""
        with self._lock:
            if event_id in self._seen:
                self._seen.move_to_end(event_id)
                return True

            if self._conn is not None:
                cur = self._conn.execute(
                    "INSERT OR IGNORE INTO seen_events (event_id, seen_at) VALUES (?, ?)",
                    (event_id, time.time()),
                )
                self._conn.commit()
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
        self._last_model_check_ts = 0.0
        self.model = self._load_ml_model()
        self.catalog_df = self._load_catalog()
        self._default_catalog_index = self._build_catalog_index(self.catalog_df)
        self._catalog_index_cache: dict[tuple[str, int], tuple[dict[int, dict], list[tuple[str, int]]]] = {}
        self.quality_report = {"passed": 0, "failed_quarantine": 0, "duplicates_skipped": 0}

    @staticmethod
    def _optimize_model_for_online_inference(model):
        """Matikan thread-pool parallelism (n_jobs=-1 -> 1) untuk inferensi 1-baris agar bebas overhead OS."""
        if model is None:
            return None
        try:
            clf = model.named_steps.get("clf") if hasattr(model, "named_steps") else model
            if clf is not None and hasattr(clf, "n_jobs"):
                clf.n_jobs = 1
        except Exception:
            pass
        return model

    def _load_ml_model(self):
        """Memuat model inferensi ML serta mencatat mtime untuk hot-reload."""
        if os.path.exists(MODEL_PATH):
            try:
                self._model_mtime = os.path.getmtime(MODEL_PATH)
                self._last_model_check_ts = time.monotonic()
                print(f"[PROCESSOR] Memuat model ML dari {MODEL_PATH}")
                return self._optimize_model_for_online_inference(joblib.load(MODEL_PATH))
            except Exception as e:
                print(f"[WARN] Gagal memuat model: {e}")
        return None

    def _maybe_reload_model(self):
        """Muat ulang model otomatis jika file model_intent.joblib berubah (dicek maks tiap 5 detik)."""
        now_m = time.monotonic()
        if (now_m - self._last_model_check_ts) < 5.0:
            return
        self._last_model_check_ts = now_m
        if os.path.exists(MODEL_PATH):
            try:
                mtime = os.path.getmtime(MODEL_PATH)
                if self._model_mtime is None or mtime > self._model_mtime:
                    self.model = self._optimize_model_for_online_inference(joblib.load(MODEL_PATH))
                    self._model_mtime = mtime
            except Exception as e:
                print(f"[WARN] Gagal hot-reload model: {e}")

    def _load_catalog(self):
        """Memuat katalog batch untuk pengayaan etalase."""
        if os.path.exists(CATALOG_PATH):
            return pd.read_csv(CATALOG_PATH)
        return pd.DataFrame()

    @staticmethod
    def _build_catalog_index(catalog_df: pd.DataFrame) -> tuple[dict[int, dict], list[tuple[str, int]]]:
        """Mengindeks katalog menjadi dict etalase_no O(1) dan daftar keyword terurut panjang-turun."""
        by_etalase: dict[int, dict] = {}
        kw_pairs: list[tuple[str, int]] = []
        if catalog_df is None or catalog_df.empty:
            return by_etalase, kw_pairs
        for row in catalog_df.to_dict(orient="records"):
            try:
                et = int(row["etalase_no"])
            except (KeyError, TypeError, ValueError):
                continue
            pname = str(row.get("product_name", f"Etalase #{et}"))
            price = int(row.get("price_idr", 0) or 0)
            by_etalase[et] = {"etalase_no": et, "product_name": pname, "price_idr": price}
            for kw in str(row.get("keywords", "")).split(","):
                kw_clean = kw.strip().lower()
                if len(kw_clean) >= 3:
                    kw_pairs.append((kw_clean, et))
        kw_pairs.sort(key=lambda item: len(item[0]), reverse=True)
        return by_etalase, kw_pairs

    def _get_cached_store_index(self, streamer: str) -> tuple[dict[int, dict], list[tuple[str, int]]]:
        cache_ver = get_catalog_cache_version()
        key = ((streamer or "").lower().strip(), cache_ver)
        cached = self._catalog_index_cache.get(key)
        if cached is not None:
            return cached
        stale = [k for k in self._catalog_index_cache if k[0] == key[0]]
        for sk in stale:
            self._catalog_index_cache.pop(sk, None)
        idx = self._build_catalog_index(get_store_catalog(streamer))
        self._catalog_index_cache[key] = idx
        return idx

    def extract_etalase_number(self, text: str, catalog_df: pd.DataFrame = None, keyword_index=None):
        """Ekstraksi nomor etalase dari komentar menggunakan regex terkompilasi dan keyword terindeks."""
        if not text:
            return None

        # Pola 1: 'no 1', 'nomor 2', 'etalase 3', 'eta 4', 'etls 4', 'spill 5', '#6', 'co no 10'
        match = _ETALASE_PATTERN.search(text)
        if match:
            val = match.group(1) or match.group(2)
            if val:
                return int(val)

        # Pola 2: Cocokkan kata kunci produk dari indeks yang sudah diurutkan terpanjang-dulu
        if keyword_index is not None:
            kw_list = keyword_index
        elif catalog_df is not None:
            _, kw_list = self._build_catalog_index(catalog_df)
        else:
            _, kw_list = self._default_catalog_index

        if kw_list:
            text_lower = text.lower()
            for kw_clean, et_no in kw_list:
                if kw_clean in text_lower:
                    return et_no
        return None

    @staticmethod
    def extract_product_subject(text: str) -> str:
        """Mengekstrak kemungkinan subjek/nama produk dari komentar live jika belum ada di katalog resmi."""
        if not text:
            return ""
        cleaned = _PRODUCT_SUBJECT_CLEAN_RE.sub(' ', text)
        cleaned = _PRODUCT_SUBJECT_PUNCT_RE.sub(' ', cleaned)
        cleaned = _MULTI_SPACE_RE.sub(' ', cleaned).strip()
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

    def classify_comment_intent_with_tags(self, comment_text: str) -> tuple[str, float, list[str]]:
        """Dual-Layer Hybrid Classifier: 1 primary intent + maks 2 tags (tags[0] == primary)."""
        text = (comment_text or "").strip()
        if not text:
            return "CASUAL", 0.0, ["CASUAL"]

        proba_map: dict[str, float] = {}
        ml_top = "CASUAL"
        ml_score = 0.0
        second_score = 0.0

        self._maybe_reload_model()
        if self.model:
            try:
                if hasattr(self.model, "predict_proba") and hasattr(self.model, "classes_"):
                    probs = self.model.predict_proba([text])[0]
                    for cls_name, p in zip(self.model.classes_, probs):
                        proba_map[str(cls_name)] = float(p)
                    sorted_probs = sorted(proba_map.items(), key=lambda kv: kv[1], reverse=True)
                    ml_top, ml_score = sorted_probs[0]
                    second_score = sorted_probs[1][1] if len(sorted_probs) > 1 else 0.0
                else:
                    ml_top = str(self.model.predict([text])[0])
                    ml_score = 0.85
                    proba_map[ml_top] = ml_score
            except Exception:
                return "INFERENCE_ERROR", 0.0, ["CASUAL"]

        has_comp = bool(_COMPLAINT_SIGNAL_RE.search(text))
        has_buy = bool(_BUY_SIGNAL_RE.search(text))
        has_q = bool(_QUESTION_SIGNAL_RE.search(text))

        if has_comp:
            primary, conf = "COMPLAINT", round(max(proba_map.get("COMPLAINT", 0.0), 0.88), 4)
        elif has_buy:
            primary, conf = "INTENT_BUY", round(max(proba_map.get("INTENT_BUY", 0.0), 0.85), 4)
        elif has_q:
            if ml_top == "INTENT_BUY" and ml_score >= 0.78:
                primary, conf = "INTENT_BUY", round(ml_score, 4)
            else:
                primary, conf = "QUESTION", round(max(proba_map.get("QUESTION", 0.0), 0.82), 4)
        elif ml_top == "COMPLAINT":
            comp_prob = proba_map.get("COMPLAINT", 0.0)
            if comp_prob >= 0.65 and (comp_prob - second_score) >= 0.15:
                primary, conf = "COMPLAINT", round(comp_prob, 4)
            else:
                primary, conf = "CASUAL", round(ml_score, 4)
        elif ml_score < 0.45:
            primary, conf = "CASUAL", round(ml_score, 4)
        else:
            primary, conf = ml_top, round(ml_score, 4)

        tags = [primary]
        if primary == "COMPLAINT":
            if has_buy or proba_map.get("INTENT_BUY", 0.0) >= 0.40:
                tags.append("INTENT_BUY")
            elif has_q or proba_map.get("QUESTION", 0.0) >= 0.40:
                tags.append("QUESTION")
        elif primary == "INTENT_BUY":
            if has_q or proba_map.get("QUESTION", 0.0) >= 0.35:
                tags.append("QUESTION")
        elif primary == "QUESTION":
            if has_buy or proba_map.get("INTENT_BUY", 0.0) >= 0.35:
                tags.append("INTENT_BUY")

        return primary, conf, tags[:2]

    def classify_comment_intent(self, comment_text: str) -> tuple[str, float]:
        """Hybrid Context Guard + ML single-pass inference (mengembalikan primary_intent, score)."""
        primary, conf, _ = self.classify_comment_intent_with_tags(comment_text)
        return primary, conf

    def process_single_event(self, raw_event: dict, producer: KafkaProducer = None) -> dict:
        """Memproses 1 event mentah dari Bronze ke Silver dengan latensi rendah."""
        t0 = time.perf_counter()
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

        # 3. Pengayaan & Ekstraksi Data (O(1) dict + keyword index tercache)
        extracted_etalase = None
        ml_intent = "UNKNOWN"
        ml_score = 0.0
        intent_tags = ["CASUAL"]

        streamer = raw_event.get("streamer") or "@tokobaju"
        by_etalase, kw_list = self._get_cached_store_index(streamer)

        if event_type == "comment":
            comment_text = data.get("comment_text", "")
            extracted_etalase = self.extract_etalase_number(comment_text, keyword_index=kw_list)

            # 4. ML Inference + Hybrid Context Guard (Dual-Layer: 1 primary + maks 2 tags)
            ml_intent, ml_score, intent_tags = self.classify_comment_intent_with_tags(comment_text)

        # Konversi Gift Koin ke Rupiah
        gift_val_idr = 0
        if event_type == "gift":
            diamond = data.get("diamond_count", 0)
            repeat = data.get("repeat_count", 1)
            gift_val_idr = diamond * repeat * 250  # 1 koin ~ Rp 250

        # Ambil detail produk dari katalog toko O(1) (tanpa mengarang harga palsu jika tidak ada di katalog)
        product_name = None
        price_idr = None
        if extracted_etalase is not None:
            matched = by_etalase.get(int(extracted_etalase))
            if matched:
                product_name = matched["product_name"]
                price_idr = matched["price_idr"]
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
            "intent_tags": intent_tags,
            "ml_confidence_score": ml_score,
            "gift_name": data.get("gift_name"),
            "gift_value_idr": gift_val_idr,
            "process_latency_ms": round((time.perf_counter() - t0) * 1000.0, 2),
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
