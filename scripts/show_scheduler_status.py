"""
TikPulse - Menampilkan Status Konfigurasi & Jadwal Batch Harvester Otomatis
"""

import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src")))
from serving.app import get_batch_scheduler_info


def main():
    info = get_batch_scheduler_info()
    print("----------------------------------------------------------------------------")
    print("STATUS PENJADWALAN BATCH HARVESTER AKTIF (F-02 SCHEDULER)")
    print("----------------------------------------------------------------------------")
    print(f"Status Scheduler   : {'AKTIF (Otomatis di Server)' if info.get('enabled') else 'NONAKTIF'}")
    print(f"Jadwal Harian WIB  : {', '.join(info.get('schedule_wib', []))} WIB")
    print(f"Interval Berkala   : Setiap {info.get('interval_minutes')} menit")
    print(f"Durasi Panen/Run   : {info.get('duration_sec')} detik paralel lintas room")
    print(f"Panen Terakhir     : {info.get('last_run_at') or '-'} ({info.get('last_harvest_events', 0)} events)")
    print(f"Jadwal Berikutnya  : {info.get('next_run_wib')}")
    print("----------------------------------------------------------------------------")


if __name__ == "__main__":
    main()
