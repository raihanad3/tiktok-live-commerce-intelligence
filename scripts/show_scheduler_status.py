"""
TikPulse - Menampilkan Status Konfigurasi & Jadwal Batch Harvester Otomatis (Ringan & Cepat)
"""

import os
import json
from datetime import datetime, timezone, timedelta

META_PATH = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..", "data", "bronze", "harvest", "metadata_latest.json")
)


def main():
    enabled = os.getenv("BATCH_SCHEDULE_ENABLED", "true").lower() == "true"
    schedule_wib = [t.strip() for t in os.getenv("BATCH_HARVEST_HOURS_WIB", "12:30,19:30").split(",") if t.strip()]
    interval_minutes = int(os.getenv("BATCH_INTERVAL_MINUTES", "240"))
    duration_sec = int(os.getenv("BATCH_HARVEST_DURATION_SEC", "15"))

    meta = {}
    if os.path.exists(META_PATH):
        try:
            with open(META_PATH, "r", encoding="utf-8") as f:
                meta = json.load(f)
        except Exception:
            pass

    last_run_at = meta.get("harvest_time")
    last_events = int(meta.get("total_raw_events", 0))

    now_wib = datetime.now(timezone.utc) + timedelta(hours=7)
    candidates = []
    if enabled:
        for hhmm in schedule_wib:
            try:
                hh, mm = map(int, hhmm.split(":"))
                cand = now_wib.replace(hour=hh, minute=mm, second=0, microsecond=0)
                if cand <= now_wib:
                    cand += timedelta(days=1)
                candidates.append(cand)
            except Exception:
                pass
        if interval_minutes > 0 and last_run_at:
            try:
                last_dt = datetime.fromisoformat(last_run_at.replace("Z", "+00:00"))
                if last_dt.tzinfo is None:
                    last_dt = last_dt.replace(tzinfo=timezone.utc)
                cand_int = (last_dt + timedelta(hours=7)) + timedelta(minutes=interval_minutes)
                candidates.append(cand_int if cand_int > now_wib else now_wib + timedelta(minutes=1))
            except Exception:
                pass

    next_run_wib = "Nonaktif"
    if candidates:
        earliest = min(candidates)
        prefix = "Hari ini" if earliest.date() == now_wib.date() else "Besok"
        next_run_wib = f"{prefix} {earliest.strftime('%H:%M')} WIB"

    print("----------------------------------------------------------------------------")
    print("STATUS PENJADWALAN BATCH HARVESTER AKTIF (F-02 SCHEDULER)")
    print("----------------------------------------------------------------------------")
    print(f"Status Scheduler   : {'AKTIF (Otomatis di Server)' if enabled else 'NONAKTIF'}")
    print(f"Jadwal Harian WIB  : {', '.join(schedule_wib)} WIB")
    print(f"Interval Berkala   : Setiap {interval_minutes} menit")
    print(f"Durasi Panen/Run   : {duration_sec} detik paralel lintas room")
    print(f"Panen Terakhir     : {last_run_at or '-'} ({last_events} events)")
    print(f"Jadwal Berikutnya  : {next_run_wib}")
    print("----------------------------------------------------------------------------")


if __name__ == "__main__":
    main()
