from __future__ import annotations

import argparse
import datetime
import logging
import sys
import time
from typing import Any

from .config import Settings, get_settings
from .main import run_batch_ingestion

logger = logging.getLogger("batch_scheduler")

class BatchSchedulerDaemon:

    def __init__(
        self,
        interval_seconds: float = 3600.0,
        dataset: str = "all",
        settings: Settings | None = None,
    ) -> None:
        self.interval_seconds = interval_seconds
        self.dataset = dataset
        self.settings = settings or get_settings()
        self.is_running = False
        self.iterations_completed = 0

    def run_once(self) -> dict[str, Any]:

        now_utc = datetime.datetime.now(datetime.timezone.utc)
        batch_tag = f"sched_{now_utc.strftime('%Y%m%dT%H%M%S')}"
        logger.info("Scheduler memicu batch ingestion: %s", batch_tag)

        res = run_batch_ingestion(
            dataset=self.dataset,
            batch_id=batch_tag,
            settings=self.settings,
        )
        self.iterations_completed += 1
        return res

    def start(self, max_iterations: int | None = None) -> int:

        self.is_running = True
        logger.info(
            "Batch Scheduler aktif (interval: %.1f detik, max_iterations: %s)...",
            self.interval_seconds,
            max_iterations,
        )

        try:
            while self.is_running:
                try:
                    res = self.run_once()
                    logger.info("Iterasi scheduler #%d selesai: %s", self.iterations_completed, res["status"])
                except Exception as exc:
                    logger.error("Error pada siklus scheduler: %s", exc)

                if max_iterations is not None and self.iterations_completed >= max_iterations:
                    logger.info("Mencapai batas iterasi max_iterations=%d. Selesai.", max_iterations)
                    break

                time.sleep(self.interval_seconds)

        except KeyboardInterrupt:
            logger.info("Scheduler dihentikan oleh user.")
        finally:
            self.is_running = False

        return self.iterations_completed

def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description="Standalone Batch Scheduler Daemon (Laptop 1)")
    parser.add_argument("--interval-minutes", type=float, default=60.0, help="Interval penjadwalan dalam menit")
    parser.add_argument("--dataset", default="all", choices=["all", "demand", "fuel_generation"])
    parser.add_argument("--max-iterations", type=int, default=None, help="Batas iterasi (opsional)")
    args = parser.parse_args()

    daemon = BatchSchedulerDaemon(
        interval_seconds=args.interval_minutes * 60.0,
        dataset=args.dataset,
    )
    daemon.start(max_iterations=args.max_iterations)

if __name__ == "__main__":
    main()
