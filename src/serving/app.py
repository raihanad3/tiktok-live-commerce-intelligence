"""
TikPulse - Serving Layer REST API & Continuous Stream Engine (F-10, F-12, F-16)
Framework: FastAPI + PostgreSQL (dengan SQLite ACID Fallback) + Real-Time TikTokLive WebSocket Scraper
Fitur:
  - Scraping Real-Time Langsung dari TikTok Live Room (via TikTokLiveClient Webcast WebSocket)
  - Penanganan Status Akun Offline yang Akurat & Transparan ("Toko Sedang Tidak Live")
  - Opsi Simulasi Demo Terkontrol (hanya berjalan bila diaktifkan secara eksplisit)
  - Isolasi Penuh Data per Toko / Streamer (Session-Scoped Analytics)
  - Penyesuaian Otomatis Produk Sesuai Niche Toko (Sepatu, Baju, Hijab, Distro, Sport, Skincare, dll)
  - Live Comments Waterfall Stream (GET /api/v1/live/comments)
  - REST API Serving Marts & Role-Based Security
"""

import os
import sys
import json
import time
import uuid
import hashlib
import random
import re
import asyncio
import threading
from collections import deque
import joblib
import sqlite3
import pandas as pd
from fastapi import FastAPI, HTTPException, Header, Query, status
from fastapi.responses import FileResponse, PlainTextResponse, StreamingResponse
from pydantic import BaseModel, Field
from typing import Optional, List
from datetime import datetime, timezone, timedelta

# TikTokLive Scraper integration
try:
    from TikTokLive import TikTokLiveClient
    from TikTokLive.events import CommentEvent, GiftEvent, DisconnectEvent, LiveEndEvent, OecLiveShoppingEvent
    TIKTOK_LIVE_AVAILABLE = True
except ImportError:
    TIKTOK_LIVE_AVAILABLE = False

# Pastikan src ada di path
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from pipeline.bronze_to_silver import BronzeToSilverProcessor, SILVER_OUTPUT_DIR
from pipeline.silver_to_gold import aggregate_silver_to_gold, init_gold_tables, upsert_session_gold_snapshot
from common.store_catalog import get_store_catalog, get_store_comments, detect_store_niche, save_custom_store_catalog

app = FastAPI(
    title="TikPulse Live Commerce Serving API",
    description="REST API Serving Layer & Real-Time Stream Engine TikTok Live",
    version="1.0.0"
)

STATIC_HTML_PATH = os.path.join(os.path.dirname(__file__), "static", "index.html")

@app.get("/", include_in_schema=False)
@app.get("/dashboard", include_in_schema=False)
def serve_dashboard():
    """Menyajikan antarmuka visual Live Host Cockpit Web UI."""
    if os.path.exists(STATIC_HTML_PATH):
        return FileResponse(STATIC_HTML_PATH)
    return {"message": "TikPulse API is running. Visit /docs for Swagger UI."}

# Konfigurasi Database & Keamanan
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "tikpulse")
POSTGRES_USER = os.getenv("POSTGRES_USER", "tikpulse_admin")
POSTGRES_PASS = os.getenv("POSTGRES_PASSWORD", "")
ADMIN_API_KEY = os.getenv("TIKPULSE_ADMIN_API_KEY", "")
SQLITE_DB_PATH = os.path.join(os.path.dirname(__file__), "..", "..", "data", "gold", "tikpulse_gold.db")
MODEL_PATH = os.path.join(os.path.dirname(__file__), "..", "ml", "model_intent.joblib")

# Inisialisasi Processor & Model (gunakan bounded dedup store)
from pipeline.bronze_to_silver import DEFAULT_DEDUP_DB_PATH
processor = BronzeToSilverProcessor(dedup_db_path=DEFAULT_DEDUP_DB_PATH)
ml_model = processor.model

# Global State untuk Continuous Streaming & Live Scraping
active_streamer = "@tokobajumurah"
active_session_id = f"sess_{int(time.time())}_tokobajumurah"
active_niche = detect_store_niche(active_streamer)
is_streaming_active = True
is_simulation_enabled = False       # Default False: Tidak membuat komentar palsu
stream_mode = "OFFLINE"             # "REALTIME_TIKTOK_LIVE" | "OFFLINE" | "SIMULATION_FALLBACK"
is_real_live_connected = False
tiktok_client_instance = None
recent_comments_buffer: deque = deque(maxlen=200)
_pending_silver_events = []
_last_silver_flush = time.time()
_boot_utc = datetime.now(timezone.utc)
_api_requests_total = 0

# State in-memory O(1) untuk hot-path tanpa I/O disk/DB di event loop WebSocket
_state_lock = threading.Lock()
_session_summary = {
    "total_comments": 0,
    "total_gift_revenue_idr": 0,
    "purchase_intent_count": 0,
    "question_count": 0,
    "complaint_count": 0,
    "last_latency_ms": 0.0,
}
_session_product_demand: dict[int, dict] = {}
_session_top_gifters: dict[str, dict] = {}
_gift_streak_tracker: dict[str, int] = {}
_sse_subscribers: set[asyncio.Queue] = set()
_main_event_loop: Optional[asyncio.AbstractEventLoop] = None
_flush_trigger_event: Optional[asyncio.Event] = None

IS_POSTGRES_AVAILABLE = None
_POSTGRES_LAST_CHECK = 0.0


def _open_sqlite_dict_conn():
    conn = sqlite3.connect(SQLITE_DB_PATH, timeout=10.0)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA busy_timeout=5000;")
    conn.execute("PRAGMA temp_store=MEMORY;")
    conn.row_factory = sqlite3.Row
    return conn


def _reset_in_memory_session_state() -> None:
    """Membersihkan seluruh buffer & agregat O(1) sesi aktif saat reset/ganti toko."""
    with _state_lock:
        recent_comments_buffer.clear()
        _session_summary["total_comments"] = 0
        _session_summary["total_gift_revenue_idr"] = 0
        _session_summary["purchase_intent_count"] = 0
        _session_summary["question_count"] = 0
        _session_summary["complaint_count"] = 0
        _session_summary["last_latency_ms"] = 0.0
        _session_product_demand.clear()
        _session_top_gifters.clear()
        _gift_streak_tracker.clear()


def _compute_gift_delta(group_id: str, repeat_count: int, repeat_end: bool = False) -> int:
    """Delta-tracking combo gift agar 1-tap Mawar & combo masuk di detik ke-0 tanpa double-count."""
    rep = max(int(repeat_count or 1), 1)
    if not group_id:
        return rep
    with _state_lock:
        prev = _gift_streak_tracker.get(group_id, 0)
        delta = rep - prev
        if delta > 0:
            _gift_streak_tracker[group_id] = rep
        if repeat_end:
            _gift_streak_tracker.pop(group_id, None)
        elif len(_gift_streak_tracker) > 2000:
            oldest_key = next(iter(_gift_streak_tracker))
            _gift_streak_tracker.pop(oldest_key, None)
    return delta if delta > 0 else 0


def _build_live_summary_dict() -> dict:
    with _state_lock:
        s = dict(_session_summary)
    return {
        "session_id": active_session_id,
        "streamer": active_streamer,
        "stream_mode": stream_mode,
        "is_real_live": is_real_live_connected,
        "is_simulation_enabled": is_simulation_enabled,
        "niche": active_niche,
        "total_comments": s["total_comments"],
        "total_gift_revenue_idr": s["total_gift_revenue_idr"],
        "purchase_intent_count": s["purchase_intent_count"],
        "question_count": s["question_count"],
        "complaint_count": s["complaint_count"],
        "last_latency_ms": s["last_latency_ms"],
    }


def _build_sse_payload(new_event: Optional[dict] = None) -> dict:
    with _state_lock:
        latest_comments = list(recent_comments_buffer)[:15]
    return {
        "streamer": active_streamer,
        "session_id": active_session_id,
        "stream_mode": stream_mode,
        "is_real_live": is_real_live_connected,
        "is_simulation_enabled": is_simulation_enabled,
        "niche": active_niche,
        "event": new_event,
        "comments": latest_comments,
        "summary": _build_live_summary_dict(),
    }


def _push_to_sse_queues(message: str) -> None:
    stale = []
    for q in list(_sse_subscribers):
        try:
            q.put_nowait(message)
        except asyncio.QueueFull:
            try:
                q.get_nowait()
                q.put_nowait(message)
            except Exception:
                stale.append(q)
        except Exception:
            stale.append(q)
    for q in stale:
        _sse_subscribers.discard(q)


def _broadcast_sse_update(new_event: Optional[dict] = None) -> None:
    if not _sse_subscribers:
        return
    message = f"event: live_update\ndata: {json.dumps(_build_sse_payload(new_event), default=str)}\n\n"
    if _main_event_loop is not None and _main_event_loop.is_running():
        try:
            running_loop = asyncio.get_running_loop()
        except RuntimeError:
            running_loop = None
        if running_loop is _main_event_loop:
            _push_to_sse_queues(message)
        else:
            _main_event_loop.call_soon_threadsafe(_push_to_sse_queues, message)
    else:
        _push_to_sse_queues(message)


async def _safe_disconnect_tiktok_client(client) -> None:
    """Memutus koneksi TikTokLiveClient dengan aman tanpa macet atau memicu CancelledError/RuntimeError."""
    if not client:
        return
    try:
        if hasattr(client, "remove_all_listeners"):
            client.remove_all_listeners()
    except (Exception, asyncio.CancelledError):
        pass
    try:
        await asyncio.wait_for(client.disconnect(close_client=False), timeout=2.0)
    except (Exception, asyncio.CancelledError):
        pass
    try:
        task = getattr(client, "_event_loop_task", None)
        if task is not None and not task.done():
            task.cancel()
            try:
                await asyncio.wait_for(task, timeout=1.0)
            except (Exception, asyncio.CancelledError):
                pass
    except (Exception, asyncio.CancelledError):
        pass
    try:
        web = getattr(client, "web", None)
        if web is not None and hasattr(web, "close"):
            res = web.close()
            if asyncio.iscoroutine(res):
                await asyncio.wait_for(res, timeout=1.0)
    except (Exception, asyncio.CancelledError):
        pass


class DatabaseContext:
    def __init__(self):
        self.conn = None
        self.db_type = "SQLITE"

    def __enter__(self):
        global IS_POSTGRES_AVAILABLE, _POSTGRES_LAST_CHECK
        now = time.time()
        should_try_pg = (
            bool(POSTGRES_PASS)
            and ((IS_POSTGRES_AVAILABLE is None) or IS_POSTGRES_AVAILABLE or (now - _POSTGRES_LAST_CHECK >= 30.0))
        )
        if should_try_pg:
            _POSTGRES_LAST_CHECK = now
            try:
                import psycopg2
                from psycopg2.extras import RealDictCursor
                self.conn = psycopg2.connect(
                    host=POSTGRES_HOST,
                    port=POSTGRES_PORT,
                    dbname=POSTGRES_DB,
                    user=POSTGRES_USER,
                    password=POSTGRES_PASS,
                    cursor_factory=RealDictCursor,
                    connect_timeout=1
                )
                self.db_type = "POSTGRES"
                IS_POSTGRES_AVAILABLE = True
            except Exception:
                IS_POSTGRES_AVAILABLE = False
                self.conn = _open_sqlite_dict_conn()
                self.db_type = "SQLITE"
        else:
            self.conn = _open_sqlite_dict_conn()
            self.db_type = "SQLITE"
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self.conn:
            self.conn.close()

    def execute_query(self, query: str, params: tuple = ()):
        cur = self.conn.cursor()
        if self.db_type == "SQLITE":
            query = query.replace("%s", "?")
        cur.execute(query, params)
        return cur

def verify_access(
    x_user_role: Optional[str] = Header(None, alias="X-User-Role"),
    role_header: Optional[str] = Header(None, alias="role"),
    required_role: str = "viewer",
    x_api_key: Optional[str] = None,
):
    global _api_requests_total
    _api_requests_total += 1
    role = x_user_role or role_header or "viewer"
    if not role:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Header peran wajib disertakan.")
    if required_role == "admin":
        if role.lower() != "admin":
            raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Akses ditolak: Hanya peran 'admin' yang diizinkan.")
        if ADMIN_API_KEY and x_api_key != ADMIN_API_KEY:
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="API Key admin tidak valid.")
    return role.lower()

SAMPLE_BUYERS = ["Anisa_Style", "Kevin_Sneaker", "Citra_Dewi", "Rian_Fashion", "Bambang_Keren", "Siti_Bandung", "Dedi_Distro", "Maya_Kurnia", "Fajar_Surabaya", "Jessica_99"]

last_aggregate_time = 0


def _write_silver_parquet_batch(batch: list, streamer: str, session_id: str) -> None:
    """Menulis batch Silver Parquet terpartisi secara atomic di thread terpisah."""
    if not batch:
        return
    now_t = time.time()
    clean_name = re.sub(r"[^a-zA-Z0-9._-]", "_", streamer.replace("@", "")).strip(".") or "unknown"
    now_utc = datetime.now(timezone.utc)
    part_dir = os.path.join(
        SILVER_OUTPUT_DIR,
        f"year={now_utc.strftime('%Y')}",
        f"month={now_utc.strftime('%m')}",
        f"day={now_utc.strftime('%d')}",
        f"hour={now_utc.strftime('%H')}",
    )
    os.makedirs(part_dir, exist_ok=True)
    parquet_filename = f"silver_{clean_name}_{session_id}_{int(now_t * 1000)}.parquet"
    parquet_path = os.path.join(part_dir, parquet_filename)
    pd.DataFrame(batch).to_parquet(parquet_path, engine="pyarrow", index=False)


def _flush_silver_and_gold_sync(force: bool = False) -> None:
    """Drain micro-batch Silver + snapshot Gold aktif dan tulis ke disk/DB di luar event loop."""
    global _last_silver_flush
    now_t = time.time()
    with _state_lock:
        if not _pending_silver_events:
            return
        if not force and len(_pending_silver_events) < 50 and (now_t - _last_silver_flush) < 2.0:
            return
        batch = list(_pending_silver_events)
        _pending_silver_events.clear()
        _last_silver_flush = now_t
        sess_id = active_session_id
        streamer = active_streamer
        snapshot = {
            "session_id": sess_id,
            "streamer": streamer,
            "summary": dict(_session_summary),
            "product_demand": [dict(v) for v in _session_product_demand.values()],
            "top_gifters": [dict(v) for v in _session_top_gifters.values()],
            "new_predictions": [e for e in batch if e.get("event_type") == "comment"],
        }

    try:
        _write_silver_parquet_batch(batch, streamer, sess_id)
    except Exception as e:
        print(f"[SILVER FLUSH ERROR] {e}")

    try:
        upsert_session_gold_snapshot(snapshot)
    except Exception as e:
        print(f"[GOLD UPSERT ERROR] {e}")


def _flush_pending_silver_events(force: bool = False) -> None:
    """Alias kompatibilitas untuk mem-flush buffer Silver & Gold secara sinkron."""
    _flush_silver_and_gold_sync(force=force)


def _signal_background_flush() -> None:
    if _flush_trigger_event is not None and _main_event_loop is not None and _main_event_loop.is_running():
        try:
            running_loop = asyncio.get_running_loop()
        except RuntimeError:
            running_loop = None
        if running_loop is _main_event_loop:
            _flush_trigger_event.set()
        else:
            _main_event_loop.call_soon_threadsafe(_flush_trigger_event.set)


async def background_persistence_worker():
    """Menulis micro-batch Parquet & upsert Gold di thread terpisah agar WebSocket selalu instan."""
    while True:
        try:
            if _flush_trigger_event is not None:
                try:
                    await asyncio.wait_for(_flush_trigger_event.wait(), timeout=2.0)
                except asyncio.TimeoutError:
                    pass
                _flush_trigger_event.clear()
            else:
                await asyncio.sleep(2.0)

            if _pending_silver_events:
                await asyncio.to_thread(_flush_silver_and_gold_sync, True)
        except Exception as e:
            print(f"[BG FLUSH WORKER ERROR] {e}")
            await asyncio.sleep(1.0)


def ingest_and_process_event(raw_event: dict):
    """Hot-path O(1) murni di RAM (< 5 ms): 0 disk I/O & 0 DB query di event loop WebSocket."""
    try:
        processed = processor.process_single_event(raw_event)
        if not processed:
            return None

        ev_type = processed.get("event_type")
        intent = processed.get("ml_intent")
        et = processed.get("extracted_etalase")
        ev_time = processed.get("event_time")
        need_flush = False

        with _state_lock:
            recent_comments_buffer.appendleft(processed)
            _session_summary["last_latency_ms"] = float(processed.get("process_latency_ms") or 0.0)

            if ev_type == "comment":
                _session_summary["total_comments"] += 1
                if intent == "INTENT_BUY":
                    _session_summary["purchase_intent_count"] += 1
                elif intent == "QUESTION":
                    _session_summary["question_count"] += 1
                elif intent == "COMPLAINT":
                    _session_summary["complaint_count"] += 1

                if et is not None:
                    et_int = int(et)
                    item = _session_product_demand.get(et_int)
                    if item is None:
                        item = {
                            "etalase_no": et_int,
                            "product_name": processed.get("matched_product_name") or f"Etalase #{et_int}",
                            "price_idr": int(processed.get("matched_price_idr") or 0),
                            "request_count": 0,
                            "high_intent_count": 0,
                            "last_requested_at": ev_time,
                        }
                        _session_product_demand[et_int] = item
                    else:
                        if processed.get("matched_product_name"):
                            item["product_name"] = processed["matched_product_name"]
                        if processed.get("matched_price_idr"):
                            item["price_idr"] = int(processed["matched_price_idr"])
                    item["request_count"] += 1
                    if intent == "INTENT_BUY":
                        item["high_intent_count"] += 1
                    item["last_requested_at"] = ev_time

            elif ev_type == "gift":
                gval = int(processed.get("gift_value_idr") or 0)
                _session_summary["total_gift_revenue_idr"] += gval
                uid = str(processed.get("user_id") or processed.get("nickname") or "unknown")
                nick = str(processed.get("nickname") or "Sultan_Live")
                g_entry = _session_top_gifters.get(uid)
                if g_entry is None:
                    g_entry = {
                        "user_id": uid,
                        "nickname": nick,
                        "total_gift_idr": 0,
                        "gift_count": 0,
                        "last_gift_at": ev_time,
                    }
                    _session_top_gifters[uid] = g_entry
                g_entry["nickname"] = nick
                g_entry["total_gift_idr"] += gval
                g_entry["gift_count"] += 1
                g_entry["last_gift_at"] = ev_time

            _pending_silver_events.append(processed)
            need_flush = len(_pending_silver_events) >= 50

        if need_flush:
            _signal_background_flush()

        _broadcast_sse_update(processed)
        return processed
    except Exception as e:
        print(f"[INGEST ERROR] {e}")
    return None

async def try_connect_tiktok_live(username: str) -> bool:
    """Mencoba menghubungkan TikTokLiveClient ke room live streaming TikTok yang sedang berlangsung."""
    global tiktok_client_instance, is_real_live_connected, stream_mode
    if not TIKTOK_LIVE_AVAILABLE:
        print("[TIKTOK LIVE] Library TikTokLive tidak terpasang.")
        return False

    clean_user = username.lstrip("@").strip()
    if not clean_user:
        return False

    try:
        client = TikTokLiveClient(unique_id=clean_user)

        @client.on(CommentEvent)
        async def on_live_comment(event: CommentEvent):
            if not is_streaming_active:
                return
            try:
                comm_text = ""
                if hasattr(event, "comment") and event.comment:
                    comm_text = str(event.comment)
                elif hasattr(event, "content") and event.content:
                    comm_text = str(event.content)

                user_nick = "Pengguna_TikTok"
                user_id = f"u_{random.randint(1000, 9999)}"
                if hasattr(event, "user") and event.user:
                    user_nick = getattr(event.user, "nickname", None) or getattr(event.user, "unique_id", "TikTok_User")
                    user_id = str(getattr(event.user, "id", None) or getattr(event.user, "user_id", user_id))

                common = getattr(event, "common", None)
                msg_id = getattr(common, "msg_id", None) or getattr(event, "id", None)
                if msg_id:
                    ev_id = f"tt_{msg_id}"
                else:
                    ev_id = "evt_" + hashlib.sha256(f"{active_session_id}|comment|{user_id}|{comm_text}".encode("utf-8")).hexdigest()[:12]
                ev_time_ms = getattr(event, "create_time", None)
                ev_time_iso = (
                    datetime.fromtimestamp(ev_time_ms / 1000.0, tz=timezone.utc).isoformat()
                    if isinstance(ev_time_ms, (int, float)) and ev_time_ms > 0
                    else datetime.now(timezone.utc).isoformat()
                )
                raw = {
                    "event_id": ev_id,
                    "session_id": active_session_id,
                    "streamer": active_streamer,
                    "event_type": "comment",
                    "event_time": ev_time_iso,
                    "data": {
                        "user_id": user_id,
                        "nickname": user_nick,
                        "comment_text": comm_text
                    }
                }
                ingest_and_process_event(raw)
            except Exception as e:
                print(f"[TIKTOK COMMENT INGEST ERROR] {e}")

        @client.on(GiftEvent)
        async def on_live_gift(event: GiftEvent):
            if not is_streaming_active:
                return
            try:
                gift_name = "Gift"
                diamonds = 1
                if hasattr(event, "gift") and event.gift:
                    gift_name = getattr(event.gift, "name", "Gift")
                    diamonds = getattr(event.gift, "diamond_count", 1)

                user_nick = "Sultan_TikTok"
                user_id = f"u_{random.randint(1000, 9999)}"
                if hasattr(event, "user") and event.user:
                    user_nick = getattr(event.user, "nickname", None) or getattr(event.user, "unique_id", "Sultan_Live")
                    user_id = str(getattr(event.user, "id", None) or getattr(event.user, "user_id", user_id))

                rep_cnt = int(getattr(event, "repeat_count", 1) or 1)
                is_streaking = bool(getattr(event, "streaking", False))
                group_id = str(getattr(event, "group_id", "") or f"{user_id}:{gift_name}")
                delta = _compute_gift_delta(group_id, rep_cnt, repeat_end=not is_streaking)
                if delta <= 0:
                    return

                common = getattr(event, "common", None)
                msg_id = getattr(common, "msg_id", None) or getattr(event, "id", None)
                if msg_id:
                    ev_id = f"ttg_{msg_id}_{rep_cnt}"
                else:
                    ev_id = "evt_" + hashlib.sha256(f"{active_session_id}|gift|{group_id}|{rep_cnt}".encode("utf-8")).hexdigest()[:12]
                raw = {
                    "event_id": ev_id,
                    "session_id": active_session_id,
                    "streamer": active_streamer,
                    "event_type": "gift",
                    "event_time": datetime.now(timezone.utc).isoformat(),
                    "data": {
                        "user_id": user_id,
                        "nickname": user_nick,
                        "gift_name": gift_name,
                        "diamond_count": diamonds,
                        "repeat_count": delta
                    }
                }
                ingest_and_process_event(raw)
            except Exception as e:
                print(f"[TIKTOK GIFT INGEST ERROR] {e}")

        try:
            from TikTokLive.events import OecLiveShoppingEvent

            @client.on(OecLiveShoppingEvent)
            async def on_oec_shopping(event: OecLiveShoppingEvent):
                """Mendeteksi saat host menyematkan (pin/pop) produk etalase secara live di TikTok."""
                if not is_streaming_active:
                    return
                try:
                    product_no = getattr(event, "live_product_number", None)
                    pop = getattr(event, "pop_product", None)
                    title = getattr(pop, "title", None) if pop else None
                    price_val = getattr(pop, "price", None) if pop else None

                    if title:
                        numeric_price = 0
                        if price_val:
                            digits = re.sub(r"[^\d]", "", str(price_val))
                            if digits:
                                numeric_price = int(digits)

                        prod_num = int(product_no) if product_no else 1
                        print(f"[TIKTOK SHOPPING PIN] Terdeteksi etalase #{prod_num}: {title} (Rp {numeric_price:,})")

                        existing_df = get_store_catalog(active_streamer, niche_override=active_niche)
                        existing_items = existing_df.to_dict(orient="records") if not existing_df.empty else []

                        found = False
                        for p in existing_items:
                            if p.get("etalase_no") == prod_num:
                                p["product_name"] = title
                                if numeric_price > 0:
                                    p["price_idr"] = numeric_price
                                found = True
                                break
                        if not found:
                            existing_items.append({
                                "etalase_no": prod_num,
                                "product_name": title,
                                "price_idr": numeric_price or 99000,
                                "stock": 50
                            })
                            existing_items.sort(key=lambda x: x.get("etalase_no", 999))

                        save_custom_store_catalog(active_streamer, existing_items)

                        with DatabaseContext() as db:
                            db.execute_query(
                                """
                                UPDATE mart_product_demand
                                SET product_name = %s, price_idr = %s
                                WHERE session_id = %s AND etalase_no = %s;
                                """,
                                (title, numeric_price or 99000, active_session_id, prod_num)
                            )
                            if hasattr(db.conn, "commit"):
                                db.conn.commit()
                except Exception as err:
                    print(f"[TIKTOK SHOPPING INGEST ERROR] {err}")
        except Exception as oec_err:
            pass

        @client.on(DisconnectEvent)
        async def on_disconnect(event: DisconnectEvent):
            global is_real_live_connected, stream_mode
            print(f"[TIKTOK LIVE] Terputus dari live @{clean_user}. Status beralih ke OFFLINE.")
            is_real_live_connected = False
            stream_mode = "OFFLINE"

        @client.on(LiveEndEvent)
        async def on_live_end(event: LiveEndEvent):
            global is_real_live_connected, stream_mode
            print(f"[TIKTOK LIVE] Siaran live @{clean_user} telah usai.")
            is_real_live_connected = False
            stream_mode = "OFFLINE"

        # Cek apakah akun sedang live dengan timeout 4.0 detik
        is_live = await asyncio.wait_for(client.is_live(), timeout=4.0)
        if not is_live:
            print(f"[TIKTOK CHECK] Akun @{clean_user} saat ini tidak sedang siaran live.")
            return False

        # Mulai koneksi WebSocket tanpa double live-check (pangkas latensi connect)
        try:
            await client.start(fetch_live_check=False)
        except TypeError:
            await client.start()
        tiktok_client_instance = client
        is_real_live_connected = True
        stream_mode = "REALTIME_TIKTOK_LIVE"
        print(f"[TIKTOK LIVE] Berhasil tersambung ke WebSocket live stream @{clean_user}!")
        return True

    except Exception as e:
        print(f"[TIKTOK LIVE ATTEMPT] Tidak dapat terhubung ke @{clean_user}: {e}")
        is_real_live_connected = False
        stream_mode = "OFFLINE"
        return False

async def continuous_stream_worker():
    """Worker background yang HANYA memancarkan data jika mode simulasi demo diaktifkan secara eksplisit."""
    global is_streaming_active, active_streamer, active_session_id, is_real_live_connected, is_simulation_enabled

    while True:
        # HANYA generate komentar jika mode simulasi demo diaktifkan dan TIDAK live asli
        if is_streaming_active and is_simulation_enabled and not is_real_live_connected:
            try:
                now_iso = datetime.now(timezone.utc).isoformat()
                evt_id = f"evt_{uuid.uuid4().hex[:10]}"

                is_gift = random.random() < 0.15
                if is_gift:
                    gift_name, diamond = random.choice([("Rose", 25), ("Paus", 2150), ("Cap", 99), ("Doughnut", 30)])
                    user = random.choice(SAMPLE_BUYERS)
                    raw_event = {
                        "event_id": evt_id,
                        "session_id": active_session_id,
                        "streamer": active_streamer,
                        "event_type": "gift",
                        "event_time": now_iso,
                        "data": {
                            "user_id": f"u_{random.randint(1000, 9999)}",
                            "nickname": user,
                            "gift_name": gift_name,
                            "diamond_count": diamond,
                            "repeat_count": 1
                        }
                    }
                else:
                    comments_pool = get_store_comments(active_streamer, niche_override=active_niche)
                    comm = random.choice(comments_pool)
                    user = random.choice(SAMPLE_BUYERS)
                    raw_event = {
                        "event_id": evt_id,
                        "session_id": active_session_id,
                        "streamer": active_streamer,
                        "event_type": "comment",
                        "event_time": now_iso,
                        "data": {
                            "user_id": f"u_{random.randint(1000, 9999)}",
                            "nickname": user,
                            "comment_text": comm
                        }
                    }

                ingest_and_process_event(raw_event)

            except Exception as e:
                print(f"[STREAM WORKER ERROR] {e}")

        await asyncio.sleep(random.uniform(2.0, 3.5))


def _load_last_harvest_meta():
    meta_path = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "data", "bronze", "harvest", "metadata_latest.json"))
    if os.path.exists(meta_path):
        try:
            with open(meta_path, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return {}


_init_meta = _load_last_harvest_meta()
batch_scheduler_state = {
    "enabled": os.getenv("BATCH_SCHEDULE_ENABLED", "true").lower() == "true",
    "schedule_wib": [t.strip() for t in os.getenv("BATCH_HARVEST_HOURS_WIB", "12:30,19:30").split(",") if t.strip()],
    "interval_minutes": int(os.getenv("BATCH_INTERVAL_MINUTES", "240")),
    "duration_sec": int(os.getenv("BATCH_HARVEST_DURATION_SEC", "15")),
    "last_run_at": _init_meta.get("harvest_time"),
    "last_run_status": "READY",
    "last_harvest_events": int(_init_meta.get("total_raw_events", 0)),
    "last_triggered_minute": "",
}


def get_batch_scheduler_info() -> dict:
    """Menghitung jadwal eksekusi Batch Harvester berikutnya dalam waktu WIB (UTC+7)."""
    now_utc = datetime.now(timezone.utc)
    now_wib = now_utc + timedelta(hours=7)
    candidates = []

    if batch_scheduler_state["enabled"]:
        for hhmm in batch_scheduler_state.get("schedule_wib", []):
            try:
                hh, mm = map(int, hhmm.split(":"))
                cand = now_wib.replace(hour=hh, minute=mm, second=0, microsecond=0)
                if cand <= now_wib:
                    cand += timedelta(days=1)
                candidates.append(cand)
            except Exception:
                pass

        interval_m = batch_scheduler_state.get("interval_minutes", 0)
        if interval_m > 0:
            last_str = batch_scheduler_state.get("last_run_at")
            if last_str:
                try:
                    last_dt = datetime.fromisoformat(last_str.replace("Z", "+00:00"))
                    if last_dt.tzinfo is None:
                        last_dt = last_dt.replace(tzinfo=timezone.utc)
                    cand_int = (last_dt + timedelta(hours=7)) + timedelta(minutes=interval_m)
                    if cand_int > now_wib:
                        candidates.append(cand_int)
                    else:
                        candidates.append(now_wib + timedelta(minutes=1))
                except Exception:
                    candidates.append(now_wib + timedelta(minutes=interval_m))
            else:
                candidates.append(now_wib + timedelta(minutes=interval_m))

    next_run_wib = "Nonaktif"
    if candidates:
        earliest = min(candidates)
        prefix = "Hari ini" if earliest.date() == now_wib.date() else "Besok"
        next_run_wib = f"{prefix} {earliest.strftime('%H:%M')} WIB"

    return {
        "enabled": batch_scheduler_state["enabled"],
        "schedule_wib": batch_scheduler_state["schedule_wib"],
        "interval_minutes": batch_scheduler_state["interval_minutes"],
        "duration_sec": batch_scheduler_state["duration_sec"],
        "last_run_at": batch_scheduler_state["last_run_at"],
        "last_run_status": batch_scheduler_state["last_run_status"],
        "last_harvest_events": batch_scheduler_state["last_harvest_events"],
        "next_run_wib": next_run_wib,
    }


async def execute_scheduled_batch_job(trigger_reason: str = "scheduled", usernames: list = None, niche: str = None, duration_sec: int = None, retrain_ml: bool = True):
    """Menjalankan Batch Harvester + Retraining ML secara aman tanpa tumpang tindih."""
    global ml_model
    if batch_scheduler_state["last_run_status"] == "RUNNING":
        return {"status": "ALREADY_RUNNING"}

    batch_scheduler_state["last_run_status"] = "RUNNING"
    dur = duration_sec or batch_scheduler_state["duration_sec"]
    print(f"[BATCH SCHEDULER] Memulai job terjadwal ({trigger_reason}, durasi {dur}s)...")

    try:
        from ingestion.tiktok_batch_harvester import run_batch_harvest
        harvest_res = await run_batch_harvest(usernames=usernames, niche_filter=niche, duration_sec=dur)
        retrained = False
        if retrain_ml:
            try:
                from ml.train_intent_model import train_and_evaluate
                # Jalankan training CPU-bound di thread terpisah agar event loop FastAPI tidak freeze
                new_model = await asyncio.to_thread(train_and_evaluate)
                ml_model = new_model
                processor.model = new_model
                retrained = True
            except Exception as ml_err:
                print(f"[BATCH SCHEDULER ML WARN] {ml_err}")

        batch_scheduler_state["last_run_at"] = datetime.now(timezone.utc).isoformat()
        batch_scheduler_state["last_run_status"] = "SUCCESS"
        batch_scheduler_state["last_harvest_events"] = int(harvest_res.get("total_raw_events", 0))
        print(f"[BATCH SCHEDULER] Selesai! Raw events: {batch_scheduler_state['last_harvest_events']} | ML Retrained: {retrained}")
        return {"status": "SUCCESS", "harvest_result": harvest_res, "ml_model_retrained": retrained}
    except Exception as e:
        batch_scheduler_state["last_run_status"] = f"ERROR: {str(e)[:80]}"
        print(f"[BATCH SCHEDULER ERROR] {e}")
        return {"status": "ERROR", "detail": str(e)}


async def scheduled_batch_worker():
    """Worker latar belakang yang mengeksekusi Batch Harvester sesuai jadwal WIB & interval (F-02)."""
    while True:
        await asyncio.sleep(30)
        if not batch_scheduler_state["enabled"]:
            continue
        if batch_scheduler_state["last_run_status"] == "RUNNING":
            continue

        now_utc = datetime.now(timezone.utc)
        now_wib = now_utc + timedelta(hours=7)
        hhmm_now = now_wib.strftime("%H:%M")

        should_run = False
        reason = ""

        # 1. Cek jadwal jam WIB tetap (misal 12:30, 19:30 WIB)
        if hhmm_now in batch_scheduler_state["schedule_wib"] and batch_scheduler_state["last_triggered_minute"] != hhmm_now:
            batch_scheduler_state["last_triggered_minute"] = hhmm_now
            should_run = True
            reason = f"wall_clock_{hhmm_now}_WIB"

        # 2. Cek jadwal interval berkala (misal tiap 240 menit / 4 jam; gunakan _boot_utc jika belum pernah run)
        interval_m = batch_scheduler_state.get("interval_minutes", 0)
        if not should_run and interval_m > 0:
            last_str = batch_scheduler_state.get("last_run_at")
            ref_dt = _boot_utc
            if last_str:
                try:
                    parsed = datetime.fromisoformat(last_str.replace("Z", "+00:00"))
                    ref_dt = parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
                except Exception:
                    ref_dt = _boot_utc
            if (now_utc - ref_dt).total_seconds() >= interval_m * 60:
                should_run = True
                reason = f"interval_{interval_m}m"

        if should_run:
            asyncio.create_task(execute_scheduled_batch_job(trigger_reason=reason))


@app.on_event("startup")
async def startup_event():
    global _main_event_loop, _flush_trigger_event
    _main_event_loop = asyncio.get_running_loop()
    _flush_trigger_event = asyncio.Event()

    # Pastikan skema tabel Gold sudah siap
    try:
        with DatabaseContext() as db:
            init_gold_tables(db.conn, db.db_type)
    except Exception as e:
        print(f"[STARTUP WARN] Inisialisasi Gold Tables: {e}")

    # Jalankan stream worker + background Parquet/Gold flusher + batch scheduler
    asyncio.create_task(background_persistence_worker())
    asyncio.create_task(continuous_stream_worker())
    asyncio.create_task(scheduled_batch_worker())

@app.on_event("shutdown")
async def shutdown_event():
    global tiktok_client_instance
    if _pending_silver_events:
        try:
            await asyncio.to_thread(_flush_silver_and_gold_sync, True)
        except Exception:
            pass
    if tiktok_client_instance:
        old_client = tiktok_client_instance
        tiktok_client_instance = None
        await _safe_disconnect_tiktok_client(old_client)

# ========================================================
# REST API ENDPOINTS
# ========================================================

@app.post("/api/v1/admin/reset-session", tags=["Admin"])
def admin_reset_session(
    role: Optional[str] = Header("viewer", alias="role"),
    x_user_role: Optional[str] = Header(None, alias="X-User-Role"),
    x_api_key: Optional[str] = Header(None, alias="X-API-Key"),
):
    """Endpoint khusus peran Admin untuk mereset sesi live streaming (F-16)."""
    verify_access(x_user_role, role, "admin", x_api_key)
    _reset_in_memory_session_state()
    _broadcast_sse_update()
    return {"status": "SUCCESS", "message": "Sesi streaming berhasil direset oleh Admin."}

class SwitchSessionRequest(BaseModel):
    username: str
    niche_override: Optional[str] = None

@app.post("/api/v1/session/switch", tags=["Session"])
async def switch_session(req: SwitchSessionRequest, role: str = Header("viewer")):
    """Beralih ke akun TikTok Live lain. Jika akun sedang live, otomatis menyerap komentar asli secara real-time. Jika offline, sistem menampilkan status Toko Sedang Tidak Live tanpa data palsu."""
    global active_streamer, active_session_id, active_niche
    global tiktok_client_instance, is_real_live_connected, stream_mode, is_simulation_enabled
    verify_access(role, "viewer")

    clean_user = req.username.strip()
    if not clean_user.startswith("@"):
        clean_user = f"@{clean_user}"

    # Flush sisa event sesi sebelumnya di thread terpisah sebelum reset
    if _pending_silver_events:
        await asyncio.to_thread(_flush_silver_and_gold_sync, True)

    # Disconnect koneksi TikTok Live sebelumnya dengan aman & cepat
    if tiktok_client_instance:
        old_client = tiktok_client_instance
        tiktok_client_instance = None
        await _safe_disconnect_tiktok_client(old_client)
    is_real_live_connected = False
    is_simulation_enabled = False  # Reset simulasi saat ganti toko

    active_streamer = clean_user
    active_session_id = f"sess_{int(time.time())}_{clean_user.replace('@', '')}"
    _reset_in_memory_session_state()

    # Cek apakah user menggunakan manual niche override
    niche_override_used = False
    from common.store_catalog import STORE_NICHES, normalize_niche_key
    norm_override = normalize_niche_key(req.niche_override)
    if norm_override and norm_override in STORE_NICHES:
        active_niche = norm_override
        niche_override_used = True
    else:
        active_niche = detect_store_niche(active_streamer)

    # Coba hubungkan langsung ke siaran live TikTok asli
    connected_real = await try_connect_tiktok_live(clean_user)

    if connected_real:
        stream_mode = "REALTIME_TIKTOK_LIVE"
        msg = f"🟢 Berhasil terhubung LANGSUNG ke siaran TikTok Live {active_streamer}! Komentar dan saweran mengalir 100% Real-Time dari penonton asli."
    else:
        stream_mode = "OFFLINE"
        msg = f"🔴 Toko {active_streamer} sedang tidak Live di TikTok. Menunggu siaran langsung dimulai."

    return {
        "status": "SUCCESS" if connected_real else "OFFLINE",
        "streamer": active_streamer,
        "session_id": active_session_id,
        "stream_mode": stream_mode,
        "is_real_live": connected_real,
        "niche": active_niche,
        "niche_override_used": niche_override_used,
        "new_events_processed": len(recent_comments_buffer),
        "message": msg
    }

@app.post("/api/v1/stream/simulation-toggle", tags=["Session"])
def toggle_simulation(role: str = Header("viewer")):
    """Mengaktifkan / Menonaktifkan simulasi demo interaktif (khusus keperluan presentasi saat toko offline)."""
    global is_simulation_enabled, stream_mode
    verify_access(role, "viewer")
    is_simulation_enabled = not is_simulation_enabled
    if is_simulation_enabled and not is_real_live_connected:
        stream_mode = "SIMULATION_FALLBACK"
    elif not is_real_live_connected:
        stream_mode = "OFFLINE"
    return {
        "is_simulation_enabled": is_simulation_enabled,
        "stream_mode": stream_mode,
        "status": "SIMULATION_ENABLED" if is_simulation_enabled else "SIMULATION_DISABLED"
    }

@app.post("/api/v1/stream/toggle", tags=["Session"])
def toggle_stream(role: str = Header("viewer")):
    """Menyalakan / Menjeda aliran streaming."""
    global is_streaming_active
    verify_access(role, "viewer")
    is_streaming_active = not is_streaming_active
    return {
        "is_streaming_active": is_streaming_active,
        "status": "STREAMING_RESUMED" if is_streaming_active else "STREAMING_PAUSED"
    }

@app.get("/api/v1/live/comments", tags=["Stream"])
def get_live_comments(role: str = Header("viewer")):
    """Mengambil aliran komentar live terbaru khusus toko aktif."""
    verify_access(role, "viewer")
    with _state_lock:
        latest_comments = list(recent_comments_buffer)[:20]
        total_buf = len(recent_comments_buffer)
    return {
        "streamer": active_streamer,
        "session_id": active_session_id,
        "stream_mode": stream_mode,
        "is_real_live": is_real_live_connected,
        "is_streaming": is_streaming_active,
        "is_simulation_enabled": is_simulation_enabled,
        "total_buffered": total_buf,
        "comments": latest_comments
    }

@app.get("/api/v1/niches/available", tags=["System"])
def get_available_niches(role: str = Header("viewer")):
    """Mengambil daftar niche yang tersedia untuk manual override."""
    verify_access(role, "viewer")
    from common.store_catalog import STORE_NICHES
    niches_info = []
    for key, data in STORE_NICHES.items():
        niches_info.append({
            "key": key,
            "category": data["category"],
            "keywords": data["keywords"][:5],
            "total_products": len(data["products"]),
            "total_comments": len(data.get("comments", []))
        })
    return {
        "total_niches": len(niches_info),
        "niches": niches_info,
        "note": "Gunakan 'key' sebagai parameter niche_override saat switch session"
    }

@app.get("/api/v1/health", tags=["System"])
def health_check():
    return {
        "status": "HEALTHY",
        "service": "tikpulse-serving-api",
        "streamer": active_streamer,
        "session_id": active_session_id,
        "active_niche": active_niche,
        "stream_mode": stream_mode,
        "is_real_live": is_real_live_connected,
        "is_simulation_enabled": is_simulation_enabled,
        "is_streaming_active": is_streaming_active,
        "timestamp": datetime.now(timezone.utc).isoformat()
    }

@app.get("/api/v1/live/summary", tags=["Analytics Marts"])
def get_live_summary(role: str = Header("viewer")):
    """Mengambil ringkasan metrik live KHUSUS sesi toko yang sedang aktif (O(1) in-memory saat live)."""
    verify_access(role, "viewer")
    try:
        mem_summary = _build_live_summary_dict()
        if mem_summary["total_comments"] > 0 or mem_summary["total_gift_revenue_idr"] > 0 or len(recent_comments_buffer) > 0:
            return {
                "data": mem_summary,
                "stream_mode": stream_mode,
                "is_real_live": is_real_live_connected,
                "is_simulation_enabled": is_simulation_enabled,
                "is_streaming": is_streaming_active,
                "freshness": "REAL_TIME" if is_real_live_connected else "STANDBY",
                "retrieved_at": datetime.now(timezone.utc).isoformat()
            }

        with DatabaseContext() as db:
            cur = db.execute_query(
                "SELECT * FROM mart_live_summary WHERE session_id = %s ORDER BY last_updated DESC LIMIT 1;",
                (active_session_id,)
            )
            row = cur.fetchone()
            if not row:
                return {
                    "data": mem_summary,
                    "stream_mode": stream_mode,
                    "is_real_live": is_real_live_connected,
                    "is_simulation_enabled": is_simulation_enabled,
                    "message": "Toko sedang tidak live." if not is_real_live_connected else "Siaran live aktif."
                }
            res_dict = dict(row)
            res_dict["niche"] = active_niche
            res_dict["stream_mode"] = stream_mode
            res_dict["is_real_live"] = is_real_live_connected
            res_dict["is_simulation_enabled"] = is_simulation_enabled
            return {
                "data": res_dict,
                "stream_mode": stream_mode,
                "is_real_live": is_real_live_connected,
                "is_simulation_enabled": is_simulation_enabled,
                "is_streaming": is_streaming_active,
                "freshness": "REAL_TIME" if is_real_live_connected else "STANDBY",
                "retrieved_at": datetime.now(timezone.utc).isoformat()
            }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Database query error: {str(e)}")

@app.get("/api/v1/products/demand", tags=["Analytics Marts"])
def get_product_demand(
    limit: int = Query(5, ge=1, le=50),
    role: str = Header("viewer")
):
    """Mengambil leaderboard permintaan produk KHUSUS sesi toko yang sedang aktif."""
    verify_access(role, "viewer")
    try:
        # 1. Ambil katalog resmi/kustom toko aktif
        cat_df = get_store_catalog(active_streamer, niche_override=active_niche)
        cat_map = {}
        if not cat_df.empty:
            for _, r in cat_df.iterrows():
                cat_map[int(r["etalase_no"])] = {
                    "product_name": str(r["product_name"]),
                    "price_idr": int(r["price_idr"])
                }

        # 2. Gunakan state in-memory O(1) bila aktif; fallback DB jika kosong
        demand_rows_map = {}
        with _state_lock:
            if _session_product_demand:
                for et_key, val in _session_product_demand.items():
                    d = dict(val)
                    if et_key in cat_map:
                        d["product_name"] = cat_map[et_key]["product_name"]
                        d["price_idr"] = cat_map[et_key]["price_idr"]
                    demand_rows_map[et_key] = d

        if not demand_rows_map:
            with DatabaseContext() as db:
                cur = db.execute_query("""
                    SELECT etalase_no, product_name, price_idr, request_count, high_intent_count, last_requested_at
                    FROM mart_product_demand
                    WHERE session_id = %s
                    ORDER BY request_count DESC, high_intent_count DESC;
                """, (active_session_id,))
                for r in cur.fetchall():
                    d = dict(r)
                    et = int(d["etalase_no"])
                    if et in cat_map:
                        d["product_name"] = cat_map[et]["product_name"]
                        d["price_idr"] = cat_map[et]["price_idr"]
                    demand_rows_map[et] = d

        # 4. Urutkan berdasarkan etalase paling banyak diminta
        sorted_demand = sorted(demand_rows_map.values(), key=lambda x: (x["request_count"], x["high_intent_count"]), reverse=True)

        # 5. Lengkapi hingga 'limit' item (default 5) menggunakan katalog toko aktif
        existing_etalases = {r["etalase_no"] for r in sorted_demand}
        final_leaderboard = list(sorted_demand[:limit])
        if len(final_leaderboard) < limit and not cat_df.empty:
            for _, r in cat_df.iterrows():
                et = int(r["etalase_no"])
                if et not in existing_etalases:
                    final_leaderboard.append({
                        "etalase_no": et,
                        "product_name": str(r["product_name"]),
                        "price_idr": int(r["price_idr"]),
                        "request_count": 0,
                        "high_intent_count": 0,
                        "last_requested_at": None
                    })
                    if len(final_leaderboard) >= limit:
                        break

        return {
            "total_products": len(final_leaderboard),
            "streamer": active_streamer,
            "session_id": active_session_id,
            "stream_mode": stream_mode,
            "is_real_live": is_real_live_connected,
            "niche": active_niche,
            "leaderboard": final_leaderboard,
            "query_time": datetime.now(timezone.utc).isoformat()
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Database query error: {str(e)}")

@app.get("/api/v1/gifters/leaderboard", tags=["Analytics Marts"])
def get_top_gifters(limit: int = Query(5, ge=1, le=20), role: str = Header("viewer")):
    """Mengambil leaderboard saweran Sultan KHUSUS sesi toko yang sedang aktif (O(1) in-memory)."""
    verify_access(role, "viewer")
    try:
        with _state_lock:
            if _session_top_gifters:
                rows = sorted(_session_top_gifters.values(), key=lambda x: x["total_gift_idr"], reverse=True)[:limit]
                rows = [dict(r) for r in rows]
                return {
                    "streamer": active_streamer,
                    "session_id": active_session_id,
                    "stream_mode": stream_mode,
                    "is_real_live": is_real_live_connected,
                    "top_sultans": rows
                }

        with DatabaseContext() as db:
            cur = db.execute_query("""
                SELECT nickname, total_gift_idr, gift_count, last_gift_at
                FROM mart_top_gifters
                WHERE session_id = %s
                ORDER BY total_gift_idr DESC
                LIMIT %s;
            """, (active_session_id, limit))
            rows = [dict(r) for r in cur.fetchall()]
            return {
                "streamer": active_streamer,
                "session_id": active_session_id,
                "stream_mode": stream_mode,
                "is_real_live": is_real_live_connected,
                "top_sultans": rows
            }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Database query error: {str(e)}")

class PredictionRequest(BaseModel):
    comment_text: str = Field(..., min_length=2, max_length=500)
    streamer_id: Optional[str] = Field(None)

class PredictionResponse(BaseModel):
    comment_text: str
    predicted_intent: str
    intent_tags: List[str] = Field(default_factory=list)
    confidence_score: float
    model_version: str
    predicted_at: str

@app.post("/api/v1/ml/predict", response_model=PredictionResponse, tags=["Machine Learning"])
def predict_comment_intent(req: PredictionRequest, role: str = Header("viewer")):
    verify_access(role, "viewer")
    if not processor.model and not ml_model:
        raise HTTPException(status_code=503, detail="Model ML belum tersedia di server.")

    if not req.comment_text.strip():
        raise HTTPException(status_code=400, detail="Teks komentar tidak boleh kosong.")

    try:
        intent, score, tags = processor.classify_comment_intent_with_tags(req.comment_text)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Gagal melakukan inferensi: {str(e)}")

    now_iso = datetime.now(timezone.utc).isoformat()
    return PredictionResponse(
        comment_text=req.comment_text,
        predicted_intent=intent,
        intent_tags=tags,
        confidence_score=round(float(score), 4),
        model_version="v2.1-dual-layer-wordchar",
        predicted_at=now_iso
    )

class CatalogProductItem(BaseModel):
    etalase_no: int
    product_name: str
    price_idr: int
    sku: Optional[str] = None
    category: Optional[str] = None
    stock: Optional[int] = 50

class UpdateCatalogRequest(BaseModel):
    streamer: Optional[str] = None
    products: List[CatalogProductItem]

@app.get("/api/v1/catalog", tags=["Store Catalog"])
def get_catalog_endpoint(streamer: Optional[str] = Query(None), niche_override: Optional[str] = Query(None), role: str = Header("viewer")):
    """Mengambil katalog produk resmi atau kustom toko aktif."""
    verify_access(role, "viewer")
    target_streamer = streamer or active_streamer
    target_niche = niche_override or (active_niche if target_streamer == active_streamer else detect_store_niche(target_streamer))
    df = get_store_catalog(target_streamer, niche_override=target_niche)
    products = df.to_dict(orient="records") if not df.empty else []
    return {
        "streamer": target_streamer,
        "niche": target_niche,
        "total_products": len(products),
        "products": products
    }

@app.post("/api/v1/catalog/update", tags=["Store Catalog"])
def update_catalog_endpoint(req: UpdateCatalogRequest, role: str = Header("viewer")):
    """Menyimpan pembaruan katalog produk toko dan memperbarui mart produk secara instan."""
    verify_access(role, "viewer")
    target_streamer = req.streamer or active_streamer
    items = [p.model_dump() if hasattr(p, "model_dump") else p.dict() for p in req.products]
    save_custom_store_catalog(target_streamer, items)

    # Sinkronisasi ke mart_product_demand di database
    try:
        with DatabaseContext() as db:
            for p in req.products:
                db.execute_query("""
                    UPDATE mart_product_demand
                    SET product_name = %s, price_idr = %s
                    WHERE session_id = %s AND etalase_no = %s;
                """, (p.product_name, p.price_idr, active_session_id, p.etalase_no))
            if hasattr(db.conn, "commit"):
                db.conn.commit()
    except Exception as e:
        print(f"[CATALOG SYNC ERROR] {e}")

    # Sinkronisasi buffer komentar & state demand langsung di memori
    with _state_lock:
        prod_map = {p.etalase_no: p for p in req.products}
        for c in recent_comments_buffer:
            et = c.get("extracted_etalase")
            if et in prod_map:
                c["matched_product_name"] = prod_map[et].product_name
                c["matched_price_idr"] = prod_map[et].price_idr
        for et, item in _session_product_demand.items():
            if et in prod_map:
                item["product_name"] = prod_map[et].product_name
                item["price_idr"] = prod_map[et].price_idr

    return {
        "status": "success",
        "message": f"Katalog untuk {target_streamer} berhasil diperbarui ({len(items)} produk).",
        "streamer": target_streamer,
        "total_updated": len(items)
    }


@app.get("/api/v1/benchmark/niche", tags=["Analytics Marts"])
def get_niche_benchmark(role: str = Header("viewer")):
    """
    Mengambil data Batch Competitor & Niche Benchmark (dari TikTok Batch Harvester)
    serta metadata training model ML terbaru untuk dibandingkan dengan sesi live saat ini.
    """
    verify_access(role, "viewer")
    target_niche = active_niche or detect_store_niche(active_streamer)

    niche_data = None
    try:
        with DatabaseContext() as db:
            cur = db.execute_query("""
                SELECT niche, total_comments, total_sessions, intent_buy_rate_pct,
                       question_rate_pct, complaint_rate_pct, golden_hour_wib,
                       top_keywords, top_complaints, last_updated
                FROM mart_niche_benchmark
                WHERE niche = %s
                LIMIT 1;
            """, (target_niche,))
            row = cur.fetchone()
            if row:
                niche_data = dict(row)
                for field in ("top_keywords", "top_complaints"):
                    try:
                        niche_data[field] = json.loads(niche_data.get(field) or "[]")
                    except Exception:
                        niche_data[field] = []
    except Exception as e:
        print(f"[NICHE BENCHMARK WARN] {e}")

    # Hitung intent rate sesi live saat ini
    live_buy_rate = 0.0
    try:
        with DatabaseContext() as db:
            cur = db.execute_query("""
                SELECT total_comments, purchase_intent_count
                FROM mart_live_summary
                WHERE session_id = %s
                LIMIT 1;
            """, (active_session_id,))
            srow = cur.fetchone()
            if srow and srow["total_comments"] > 0:
                live_buy_rate = round(srow["purchase_intent_count"] / srow["total_comments"] * 100.0, 1)
    except Exception:
        pass

    if live_buy_rate == 0.0 and recent_comments_buffer:
        comm_only = [c for c in recent_comments_buffer if c.get("event_type") == "comment"]
        if comm_only:
            buy_c = len([c for c in comm_only if c.get("ml_intent") == "INTENT_BUY"])
            live_buy_rate = round(buy_c / len(comm_only) * 100.0, 1)

    if not niche_data:
        niche_data = {
            "niche": target_niche,
            "total_comments": 0,
            "total_sessions": 0,
            "intent_buy_rate_pct": 0.0,
            "question_rate_pct": 0.0,
            "complaint_rate_pct": 0.0,
            "golden_hour_wib": "19:00 - 21:00 WIB",
            "top_keywords": [],
            "top_complaints": [],
            "last_updated": None,
        }

    delta_pct = round(live_buy_rate - float(niche_data.get("intent_buy_rate_pct", 0.0)), 1)

    # Baca metadata model ML Batch
    ml_meta_path = os.path.join(os.path.dirname(__file__), "..", "ml", "model_metadata.json")
    ml_stats = {
        "best_model": "exp_1_logistic_regression",
        "f1_score": 0.0,
        "total_training_samples": 0,
        "harvested_tiktok_samples": 0,
    }
    if os.path.exists(ml_meta_path):
        try:
            with open(ml_meta_path, "r", encoding="utf-8") as f:
                ml_stats = json.load(f)
        except Exception:
            pass

    return {
        "streamer": active_streamer,
        "niche": target_niche,
        "live_intent_buy_rate_pct": live_buy_rate,
        "live_vs_niche_delta_pct": delta_pct,
        "niche_benchmark": niche_data,
        "ml_model_stats": ml_stats,
        "batch_scheduler": get_batch_scheduler_info(),
        "retrieved_at": datetime.now(timezone.utc).isoformat(),
    }


class BatchHarvestRequest(BaseModel):
    usernames: Optional[List[str]] = None
    niche: Optional[str] = None
    duration_sec: int = Field(default=15, ge=5, le=120)
    retrain_ml: bool = True


class BatchScheduleUpdateRequest(BaseModel):
    enabled: Optional[bool] = None
    interval_minutes: Optional[int] = Field(default=None, ge=0, le=1440)
    schedule_wib: Optional[List[str]] = None
    duration_sec: Optional[int] = Field(default=None, ge=5, le=120)


@app.get("/api/v1/batch/schedule", tags=["Batch Pipeline"])
def get_batch_schedule(role: str = Header("viewer")):
    """Melihat konfigurasi dan jadwal eksekusi otomatis Batch Harvester (WIB & Interval)."""
    verify_access(role, "viewer")
    return get_batch_scheduler_info()


@app.post("/api/v1/batch/schedule", tags=["Batch Pipeline"])
def update_batch_schedule(
    req: BatchScheduleUpdateRequest,
    role: Optional[str] = Header("viewer", alias="role"),
    x_user_role: Optional[str] = Header(None, alias="X-User-Role"),
    x_api_key: Optional[str] = Header(None, alias="X-API-Key"),
):
    """Mengubah konfigurasi penjadwalan otomatis Batch Harvester (khusus Admin, F-02 & F-16)."""
    verify_access(x_user_role, role, "admin", x_api_key)

    if req.enabled is not None:
        batch_scheduler_state["enabled"] = req.enabled
    if req.interval_minutes is not None:
        batch_scheduler_state["interval_minutes"] = req.interval_minutes
    if req.schedule_wib is not None:
        valid_slots = [s.strip() for s in req.schedule_wib if re.match(r"^\d{2}:\d{2}$", s.strip())]
        batch_scheduler_state["schedule_wib"] = valid_slots
    if req.duration_sec is not None:
        batch_scheduler_state["duration_sec"] = req.duration_sec

    return {
        "status": "UPDATED",
        "batch_scheduler": get_batch_scheduler_info(),
    }


@app.post("/api/v1/batch/harvest/run", tags=["Batch Pipeline"])
async def trigger_batch_harvest(
    req: BatchHarvestRequest,
    role: Optional[str] = Header("viewer", alias="role"),
    x_user_role: Optional[str] = Header(None, alias="X-User-Role"),
    x_api_key: Optional[str] = Header(None, alias="X-API-Key"),
):
    """
    Memicu Multi-Room TikTok Live Batch Harvester dan melatih ulang model ML (khusus Admin, F-02 & F-11).
    """
    verify_access(x_user_role, role, "admin", x_api_key)

    return await execute_scheduled_batch_job(
        trigger_reason="manual_api",
        usernames=req.usernames,
        niche=req.niche,
        duration_sec=req.duration_sec,
        retrain_ml=req.retrain_ml,
    )


@app.get("/metrics", include_in_schema=False)
def prometheus_metrics():
    """Ekspos metrik Prometheus (F-14 & F-15) agar alert_rules.yml bekerja end-to-end."""
    last_status = batch_scheduler_state.get("last_run_status", "IDLE")
    batch_ok = 0 if str(last_status).startswith("ERROR") else 1
    lag_msgs = len(_pending_silver_events)
    qr = processor.quality_report
    lines = [
        "# HELP tikpulse_batch_job_last_status Status eksekusi batch terakhir (1=OK/IDLE, 0=ERROR)",
        "# TYPE tikpulse_batch_job_last_status gauge",
        f"tikpulse_batch_job_last_status {batch_ok}",
        "# HELP tikpulse_stream_consumer_lag_messages Jumlah event tertunda di buffer sebelum flush ke Silver",
        "# TYPE tikpulse_stream_consumer_lag_messages gauge",
        f"tikpulse_stream_consumer_lag_messages {lag_msgs}",
        "# HELP tikpulse_events_processed_total Total event lolos Quality Gate",
        "# TYPE tikpulse_events_processed_total counter",
        f"tikpulse_events_processed_total {qr.get('passed', 0)}",
        "# HELP tikpulse_dlq_events_total Total event ditolak ke DLQ",
        "# TYPE tikpulse_dlq_events_total counter",
        f"tikpulse_dlq_events_total {qr.get('failed_quarantine', 0)}",
        "# HELP tikpulse_duplicates_skipped_total Total event duplikat yang dibuang",
        "# TYPE tikpulse_duplicates_skipped_total counter",
        f"tikpulse_duplicates_skipped_total {qr.get('duplicates_skipped', 0)}",
        "# HELP tikpulse_api_requests_total Total panggilan API yang melewati verify_access",
        "# TYPE tikpulse_api_requests_total counter",
        f"tikpulse_api_requests_total {_api_requests_total}",
    ]
    return PlainTextResponse("\n".join(lines) + "\n", media_type="text/plain; version=0.0.4")


@app.get("/api/v1/live/stream", tags=["Live Streaming"])
async def live_comments_sse(
    role: Optional[str] = Header("viewer", alias="role"),
    x_user_role: Optional[str] = Header(None, alias="X-User-Role"),
    once: bool = Query(default=False, description="Kirim 1 snapshot lalu tutup (berguna untuk smoke test)"),
):
    """Server-Sent Events (SSE) true-push stream (< 5 ms) tanpa polling sleep(1.0)."""
    verify_access(x_user_role, role, "viewer")

    async def event_generator():
        initial_msg = f"event: live_update\ndata: {json.dumps(_build_sse_payload(), default=str)}\n\n"
        yield initial_msg
        if once:
            return

        q: asyncio.Queue = asyncio.Queue(maxsize=256)
        _sse_subscribers.add(q)
        try:
            while True:
                try:
                    msg = await asyncio.wait_for(q.get(), timeout=15.0)
                    yield msg
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
        finally:
            _sse_subscribers.discard(q)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


