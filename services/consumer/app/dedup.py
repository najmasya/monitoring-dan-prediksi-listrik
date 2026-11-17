from __future__ import annotations

from collections import OrderedDict
import logging
from typing import Any

logger = logging.getLogger("dedup_filter")

class DeduplicationFilter:

    def __init__(self, capacity: int = 10000) -> None:
        self.capacity = capacity
        self._cache: OrderedDict[str, float] = OrderedDict()
        self.total_checked = 0
        self.duplicates_detected = 0

    def is_duplicate(self, event_id: str) -> bool:

        self.total_checked += 1
        if event_id in self._cache:
            self._cache.move_to_end(event_id)
            self.duplicates_detected += 1
            logger.info("Event duplikat terdeteksi dan diabaikan: %s", event_id)
            return True

        self._cache[event_id] = 1.0
        if len(self._cache) > self.capacity:
            self._cache.popitem(last=False)
        return False

    def clear(self) -> None:

        self._cache.clear()
        self.total_checked = 0
        self.duplicates_detected = 0

    def __len__(self) -> int:
        return len(self._cache)

    def stats(self) -> dict[str, int]:
        return {
            "capacity": self.capacity,
            "current_size": len(self._cache),
            "total_checked": self.total_checked,
            "duplicates_detected": self.duplicates_detected,
        }
