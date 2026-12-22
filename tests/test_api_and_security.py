"""
Unit Tests for Serving API & Security Role Separation (F-16 & F-18 Requirements)
"""

import pytest
import os
import sys
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src")))

from serving.app import app

client = TestClient(app)

def test_api_health():
    """Menguji endpoint health check."""
    response = client.get("/api/v1/health")
    assert response.status_code == 200
    assert response.json()["status"] == "HEALTHY"

def test_security_admin_access_forbidden_for_viewer():
    """Menguji kontrol keamanan F-16: Viewer dilarang mengakses endpoint Admin (HTTP 403)."""
    response = client.post(
        "/api/v1/admin/reset-session",
        headers={"role": "viewer"}
    )
    assert response.status_code == 403
    assert "Akses ditolak" in response.json()["detail"]

def test_ml_inference_input_validation():
    """Menguji validasi payload inferensi: komentar kosong menghasilkan HTTP 422/400 (F-12)."""
    response = client.post(
        "/api/v1/ml/predict",
        json={"comment_text": " "},
        headers={"role": "viewer"}
    )
    # Jika gagal validasi pydantic atau business logic
    assert response.status_code in [400, 422]

def test_get_catalog_endpoint():
    """Menguji endpoint pengambilan katalog toko."""
    response = client.get("/api/v1/catalog?streamer=@aerostreet", headers={"role": "viewer"})
    assert response.status_code == 200
    data = response.json()
    assert "products" in data
    assert len(data["products"]) > 0
    assert any("Aerostreet" in p["product_name"] for p in data["products"])

def test_update_catalog_endpoint():
    """Menguji endpoint pembaruan katalog toko custom."""
    test_products = [
        {"etalase_no": 1, "product_name": "Sepatu Test Edition 1", "price_idr": 150000},
        {"etalase_no": 2, "product_name": "Kaos Test Edition 2", "price_idr": 75000}
    ]
    response = client.post(
        "/api/v1/catalog/update",
        json={"streamer": "@teststore", "products": test_products},
        headers={"role": "viewer"}
    )
    assert response.status_code == 200
    assert response.json()["status"] == "success"

    # Verifikasi langsung lewat GET
    get_res = client.get("/api/v1/catalog?streamer=@teststore", headers={"role": "viewer"})
    assert get_res.status_code == 200
    prods = get_res.json()["products"]
    assert len(prods) == 2
    assert prods[0]["product_name"] == "Sepatu Test Edition 1"

def test_get_available_niches_endpoint():
    """Menguji endpoint pengambilan daftar niche yang tersedia (F-10 / Hybrid Niche)."""
    response = client.get("/api/v1/niches/available", headers={"role": "viewer"})
    assert response.status_code == 200
    data = response.json()
    assert "niches" in data
    assert data["total_niches"] >= 7
    keys = [n["key"] for n in data["niches"]]
    assert "fashion" in keys
    assert "sports" in keys
    assert "skincare" in keys

def test_switch_session_with_niche_override():
    """Menguji beralih toko dengan manual niche override."""
    payload = {
        "username": "@ambiguous_shop_123",
        "niche_override": "kuliner"
    }
    response = client.post("/api/v1/session/switch", json=payload, headers={"role": "viewer"})
    assert response.status_code == 200
    data = response.json()
    assert data["niche"] == "culinary"
    assert data["niche_override_used"] is True

def test_hybrid_niche_detection_hash_consistency():
    """Menguji konsistensi hash-based smart random assignment untuk username ambigu."""
    from common.store_catalog import detect_store_niche
    niche_1 = detect_store_niche("@tokomisterix")
    niche_2 = detect_store_niche("@tokomisterix")
    assert niche_1 == niche_2
    assert niche_1 in ["fashion", "sports", "shoes", "skincare", "hijab", "gadgets", "culinary"]


def test_niche_benchmark_endpoint():
    """Menguji endpoint Batch Niche Benchmark, jadwal scheduler, dan metadata korpus ML."""
    response = client.get("/api/v1/benchmark/niche", headers={"role": "viewer"})
    assert response.status_code == 200
    data = response.json()
    assert "niche_benchmark" in data
    assert "ml_model_stats" in data
    assert "batch_scheduler" in data
    assert "next_run_wib" in data["batch_scheduler"]
    assert "golden_hour_wib" in data["niche_benchmark"]


def test_batch_schedule_get_and_admin_update():
    """Menguji endpoint jadwal Batch (Viewer bisa baca, hanya Admin yang bisa ubah)."""
    get_res = client.get("/api/v1/batch/schedule", headers={"role": "viewer"})
    assert get_res.status_code == 200
    assert "schedule_wib" in get_res.json()

    forbidden_res = client.post(
        "/api/v1/batch/schedule",
        json={"interval_minutes": 180},
        headers={"role": "viewer"}
    )
    assert forbidden_res.status_code == 403

    admin_res = client.post(
        "/api/v1/batch/schedule",
        json={"interval_minutes": 180, "schedule_wib": ["12:30", "19:30"]},
        headers={"role": "admin"}
    )
    assert admin_res.status_code == 200
    assert admin_res.json()["batch_scheduler"]["interval_minutes"] == 180


def test_batch_harvest_rbac_forbidden_for_viewer():
    """Menguji kontrol akses RBAC: viewer dilarang memicu batch harvester (HTTP 403)."""
    response = client.post(
        "/api/v1/batch/harvest/run",
        json={"duration_sec": 5},
        headers={"role": "viewer"}
    )
    assert response.status_code == 403


def test_auto_label_intent_harvester():
    """Menguji weak supervision auto-labeling pada TikTok Batch Harvester."""
    from ingestion.tiktok_batch_harvester import auto_label_intent
    assert auto_label_intent("kak spill no 5 mau checkout sekarang")[0] == "INTENT_BUY"
    assert auto_label_intent("ukuran M buat bb 60 muat ga kak?")[0] == "QUESTION"
    assert auto_label_intent("barang datang robek kecewa banget")[0] == "COMPLAINT"
    assert auto_label_intent("halo kak salam dari bandung")[0] == "CASUAL"


def test_prometheus_metrics_endpoint():
    """Menguji endpoint /metrics agar Prometheus dan alert_rules.yml bekerja."""
    response = client.get("/metrics")
    assert response.status_code == 200
    body = response.text
    assert "tikpulse_batch_job_last_status" in body
    assert "tikpulse_stream_consumer_lag_messages" in body


def test_sse_live_stream_endpoint():
    """Menguji endpoint SSE /api/v1/live/stream?once=true."""
    response = client.get("/api/v1/live/stream?once=true", headers={"role": "viewer"})
    assert response.status_code == 200
    assert "text/event-stream" in response.headers.get("content-type", "")
    assert "event: live_update" in response.text


def test_admin_api_key_enforcement_when_configured(monkeypatch):
    """Jika TIKPULSE_ADMIN_API_KEY diset, akses admin tanpa key valid ditolak (HTTP 401)."""
    import serving.app as app_mod
    monkeypatch.setattr(app_mod, "ADMIN_API_KEY", "secret-key-2026")
    res_bad = client.post("/api/v1/admin/reset-session", headers={"role": "admin", "X-API-Key": "wrong"})
    assert res_bad.status_code == 401
    res_ok = client.post("/api/v1/admin/reset-session", headers={"role": "admin", "X-API-Key": "secret-key-2026"})
    assert res_ok.status_code == 200


def test_gift_delta_tracking_instant_rose():
    """Gift 1-tap & combo masuk di detik ke-0 tanpa double-count saat streak selesai."""
    import serving.app as app_mod
    app_mod._reset_in_memory_session_state()
    assert app_mod._compute_gift_delta("grp_rose_1", 1, repeat_end=False) == 1
    assert app_mod._compute_gift_delta("grp_rose_1", 2, repeat_end=False) == 1
    assert app_mod._compute_gift_delta("grp_rose_1", 3, repeat_end=False) == 1
    assert app_mod._compute_gift_delta("grp_rose_1", 3, repeat_end=True) == 0


def test_high_volume_ingestion_low_latency():
    """Hot-path ingest_and_process_event harus non-blocking & cepat (< 15 ms/event)."""
    import time
    import serving.app as app_mod
    app_mod._reset_in_memory_session_state()
    app_mod._pending_silver_events.clear()
    n = 100
    t0 = time.perf_counter()
    for i in range(n):
        app_mod.ingest_and_process_event({
            "event_id": f"lat_test_{time.time_ns()}_{i}",
            "session_id": app_mod.active_session_id,
            "streamer": app_mod.active_streamer,
            "event_type": "comment",
            "event_time": "2026-12-21T04:00:00Z",
            "data": {"user_id": f"u_{i}", "nickname": f"User{i}", "comment_text": "Kak spill no 2 dong ready?"},
        })
    avg_ms = (time.perf_counter() - t0) * 1000.0 / n
    app_mod._pending_silver_events.clear()
    app_mod._reset_in_memory_session_state()
    assert avg_ms < 15.0, f"Hot-path terlalu lambat: {avg_ms:.2f} ms/event"


def test_safe_disconnect_handles_cancelled_error():
    """Memastikan _safe_disconnect_tiktok_client menelan asyncio.CancelledError tanpa HTTP 500."""
    import asyncio
    import serving.app as app_mod

    class _DummyClient:
        _event_loop_task = None
        def remove_all_listeners(self):
            pass
        async def disconnect(self, close_client=False):
            raise asyncio.CancelledError()

    asyncio.run(app_mod._safe_disconnect_tiktok_client(_DummyClient()))


def test_ml_predict_dual_layer_tags():
    """Endpoint /api/v1/ml/predict mengembalikan primary intent + maks 2 intent_tags."""
    res = client.post(
        "/api/v1/ml/predict",
        json={"comment_text": "Aku mau beli tapi harganya berapa kak?"},
        headers={"role": "viewer"},
    )
    assert res.status_code == 200
    data = res.json()
    assert data["predicted_intent"] == "INTENT_BUY"
    assert data["intent_tags"] == ["INTENT_BUY", "QUESTION"]




