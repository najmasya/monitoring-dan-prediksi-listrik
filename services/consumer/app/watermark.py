from __future__ import annotations

import datetime
import logging

from .contract import normalize_iso8601

logger = logging.getLogger("watermark_tracker")

class WatermarkTracker:

    def __init__(self, allowed_lateness_minutes: int = 180) -> None:
        self.allowed_lateness_minutes = allowed_lateness_minutes
        self.highest_event_time: datetime.datetime | None = None
        self.total_checked = 0
        self.late_events_detected = 0

    def parse_event_time(self, event_time_str: str) -> datetime.datetime:

        clean_iso = normalize_iso8601(event_time_str).replace("Z", "+00:00")
        return datetime.datetime.fromisoformat(clean_iso)

    def check_lateness(self, event_time_str: str) -> tuple[bool, float]:

        self.total_checked += 1
        try:
            event_dt = self.parse_event_time(event_time_str)
        except Exception as exc:
            logger.warning("Gagal parse event_time untuk watermark: %s", exc)
            return False, 0.0

        if self.highest_event_time is None:
            self.highest_event_time = event_dt
            return False, 0.0

        if event_dt > self.highest_event_time:
            self.highest_event_time = event_dt
            return False, 0.0

        lateness_sec = (self.highest_event_time - event_dt).total_seconds()
        lateness_minutes = lateness_sec / 60.0

        if lateness_minutes > self.allowed_lateness_minutes:
            self.late_events_detected += 1
            logger.warning(
                "Event terlambat melebihi toleransi: %.1f menit (limit: %d menit)",
                lateness_minutes,
                self.allowed_lateness_minutes,
            )
            return True, lateness_minutes

        return False, lateness_minutes

    @property
    def current_watermark_iso(self) -> str | None:
        if self.highest_event_time is None:
            return None
        return self.highest_event_time.isoformat().replace("+00:00", "Z")

    def stats(self) -> dict[str, Any]:
        return {
            "allowed_lateness_minutes": self.allowed_lateness_minutes,
            "current_watermark": self.current_watermark_iso,
            "total_checked": self.total_checked,
            "late_events_detected": self.late_events_detected,
        }
