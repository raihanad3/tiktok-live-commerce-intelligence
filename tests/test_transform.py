"""
Unit Tests for Bronze to Silver Transformation & Quality Gate (F-18 Requirement)
"""

import pytest
import os
import sys

# Tambahkan src ke path
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src")))

from pipeline.bronze_to_silver import BronzeToSilverProcessor

@pytest.fixture
def processor():
    return BronzeToSilverProcessor()

def test_extract_etalase_number_explicit(processor):
    """Menguji ekstraksi nomor etalase dengan pola kata kunci langsung."""
    assert processor.extract_etalase_number("Kak spill nomor 2 dong") == 2
    assert processor.extract_etalase_number("Etalase 5 ready kak?") == 5
    assert processor.extract_etalase_number("Mau co no 10 warna hitam") == 10
    assert processor.extract_etalase_number("Spill no 1 kak") == 1

def test_extract_etalase_number_fallback_none(processor):
    """Menguji jika komentar tidak mengandung nomor atau nama produk."""
    assert processor.extract_etalase_number("Halo kak semangat live nya") is None
    assert processor.extract_etalase_number("Follback dong kak") is None

def test_quality_gate_valid_comment(processor):
    """Menguji event yang sah harus lolos Quality Gate."""
    valid_event = {
        "event_id": "evt_test_123",
        "event_type": "comment",
        "data": {"comment_text": "Spill no 1 kak", "nickname": "Budi"}
    }
    is_valid, reason = processor.validate_quality_gate(valid_event)
    assert is_valid is True
    assert reason == "PASSED"

def test_quality_gate_empty_event_id(processor):
    """Menguji event tanpa event_id harus ditolak oleh Quality Gate."""
    invalid_event = {
        "event_id": "",
        "event_type": "comment",
        "data": {"comment_text": "Spill no 1 kak"}
    }
    is_valid, reason = processor.validate_quality_gate(invalid_event)
    assert is_valid is False
    assert reason == "EMPTY_EVENT_ID"

def test_quality_gate_empty_comment_text(processor):
    """Menguji komentar kosong harus ditolak ke DLQ."""
    invalid_event = {
        "event_id": "evt_test_456",
        "event_type": "comment",
        "data": {"comment_text": "   "}
    }
    is_valid, reason = processor.validate_quality_gate(invalid_event)
    assert is_valid is False
    assert reason == "EMPTY_COMMENT_TEXT"

def test_deduplication(processor):
    """Menguji penanganan event duplikat (F-05)."""
    event = {
        "event_id": "evt_dup_999",
        "event_type": "comment",
        "data": {"comment_text": "Komentar pertama"}
    }
    # Pertama kali diproses -> harus lolos
    first_res = processor.process_single_event(event)
    assert first_res is not None

    # Kedua kali dengan event_id yang sama -> harus diabaikan (None)
    second_res = processor.process_single_event(event)
    assert second_res is None
    assert processor.quality_report["duplicates_skipped"] == 1


def test_extract_etalase_avoids_quantity_or_price_false_positives(processor):
    """Pastikan angka kuantitas/harga setelah 'co'/'no' tidak salah dikira nomor etalase."""
    assert processor.extract_etalase_number("Mau co 2 pcs ya kak") is None
    assert processor.extract_etalase_number("co 100k dong min") is None
    assert processor.extract_etalase_number("co no 3 ya kak") == 3


def test_quality_gate_rejects_negative_gift_and_writes_local_dlq(tmp_path):
    """Event gift negatif ditolak Quality Gate dan disimpan ke file DLQ lokal."""
    dlq_file = tmp_path / "dlq.jsonl"
    proc = BronzeToSilverProcessor(dlq_file_path=str(dlq_file))
    bad_gift = {
        "event_id": "evt_bad_gift_1",
        "event_type": "gift",
        "data": {"diamond_count": -5, "repeat_count": 1},
    }
    res = proc.process_single_event(bad_gift)
    assert res is None
    assert proc.quality_report["failed_quarantine"] == 1
    assert dlq_file.exists()
    assert "NEGATIVE_GIFT_VALUE" in dlq_file.read_text(encoding="utf-8")


def test_persistent_dedup_survives_restart(tmp_path):
    """Deduplikasi persisten berbasis SQLite tetap menolak duplikat setelah restart worker."""
    db_file = tmp_path / "dedup.db"
    proc1 = BronzeToSilverProcessor(dedup_db_path=str(db_file))
    ev = {"event_id": "evt_persist_001", "event_type": "comment", "data": {"comment_text": "Halo"}}
    assert proc1.process_single_event(ev) is not None

    proc2 = BronzeToSilverProcessor(dedup_db_path=str(db_file))
    assert proc2.process_single_event(ev) is None
    assert proc2.quality_report["duplicates_skipped"] == 1


def test_unknown_etalase_does_not_fabricate_price(processor):
    """Etalase di luar katalog tidak boleh diberi harga karangan Rp 75.000."""
    ev = {
        "event_id": "evt_unknown_eta_99",
        "streamer": "@aerostreet",
        "event_type": "comment",
        "data": {"comment_text": "Spill no 99 kak"},
    }
    res = processor.process_single_event(ev)
    assert res is not None
    assert res["extracted_etalase"] == 99
    assert res["matched_price_idr"] is None


def test_intent_classification_real_live_cases(processor):
    """Regresi kasus live asli: 'mau beli' -> INTENT_BUY, 'upsize ngga kak' -> QUESTION."""
    cases = [
        ("Saya mau beli sepatu", "INTENT_BUY"),
        ("saya berniat beli sepatu doom", "INTENT_BUY"),
        ("viper upsize ngga kak", "QUESTION"),
        ("udah masuk ga ka", "QUESTION"),
        ("Halo kak salam dari Bandung", "CASUAL"),
        ("Barang datang robek jahitannya ga rapi", "COMPLAINT"),
        ("Kak kemarin bajuku dateng ada yang sobek", "COMPLAINT"),
    ]
    for text, expected in cases:
        intent, score = processor.classify_comment_intent(text)
        assert intent == expected, f"'{text}' -> {intent} (score={score}), expected {expected}"


def test_dual_layer_multi_tag_primary_first(processor):
    """Komentar campuran menghasilkan maks 2 tag dengan tags[0] == primary intent."""
    primary, _, tags = processor.classify_comment_intent_with_tags("Aku mau beli tapi harganya berapa kak?")
    assert primary == "INTENT_BUY"
    assert tags == ["INTENT_BUY", "QUESTION"]

