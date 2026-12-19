from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path
import sys
import time
from typing import Any, Callable

from .config import Settings, get_settings
from .contract import (
    build_demand_event,
    build_fuel_generation_event,
    build_generation_event,
)
from .replay import read_replay_records, resolve_data_file

logger = logging.getLogger("stream_producer")
HEARTBEAT_PATH = Path("/tmp/healthy")

def default_delivery_report(err: Any, msg: Any) -> None:

    if err is not None:
        logger.error("Gagal mengirim pesan ke Kafka: %s", err)
    else:
        logger.debug(
            "Pesan terkirim ke topic %s [%s] @ offset %s",
            msg.topic(),
            msg.partition(),
            msg.offset(),
        )

class StreamProducer:
    def __init__(
        self,
        settings: Settings | None = None,
        producer_client: Any | None = None,
        delivery_callback: Callable[[Any, Any], None] | None = None,
    ) -> None:
        self.settings = settings or get_settings()
        self.delivery_callback = delivery_callback or default_delivery_report

        if producer_client is not None:
            self.producer = producer_client
        else:
            from confluent_kafka import Producer

            producer_conf = {
                "bootstrap.servers": self.settings.bootstrap_servers,
                "acks": "all",
                "enable.idempotence": True,
                "retries": 5,
                "retry.backoff.ms": 300,
                "client.id": "stream-producer-node-a",
            }
            logger.info("Menginisialisasi Kafka Producer ke %s...", self.settings.bootstrap_servers)
            self.producer = Producer(producer_conf)

    def publish_record(self, record: dict[str, Any]) -> dict[str, Any]:

        zone = record.get("zone", self.settings.maps_zone)
        dt = record["datetime"]
        load = record.get("total_load_mw")
        mix = record.get("fuel_mix", {})
        storage = record.get("storage")
        flows = record.get("flows")
        source = record.get("source", "electricity_maps_replay")
        stream_type = record.get("stream_type", "live_telemetry" if "live" in source else "replay")

        try:
            demand_evt = build_demand_event(
                zone=zone,
                event_time=dt,
                total_load_mw=load,
                source=source,
                stream_type=stream_type,
            )
        except Exception as exc:
            logger.warning("Event demand memiliki format invalid (%s): %s", dt, exc)
            demand_evt = {
                "event_id": f"corrupt:demand:{zone}:{int(time.time() * 1000)}",
                "event_time": str(dt),
                "payload_version": "1.0.0",
                "source": source,
                "partition_key": str(zone),
                "data": {"datetime": str(dt), "zone": str(zone), "total_load_mw": load},
            }

        try:
            gen_evt = build_generation_event(
                zone=zone,
                event_time=dt,
                fuel_values=mix,
                source=source,
                stream_type=stream_type,
            )
        except Exception as exc:
            logger.warning("Event generation memiliki format invalid (%s): %s", dt, exc)
            gen_evt = {
                "event_id": f"corrupt:generation:{zone}:{int(time.time() * 1000)}",
                "event_time": str(dt),
                "payload_version": "1.0.0",
                "source": source,
                "partition_key": str(zone),
                "data": {"datetime": str(dt), "zone": str(zone)},
            }

        try:
            fuel_evt = build_fuel_generation_event(
                zone=zone,
                event_time=dt,
                production_values=mix,
                storage_values=storage,
                flow_values=flows,
                source=source,
                stream_type=stream_type,
            )
        except Exception as exc:
            logger.warning("Event fuel_generation memiliki format invalid (%s): %s", dt, exc)
            fuel_evt = {
                "event_id": f"corrupt:fuel:{zone}:{int(time.time() * 1000)}",
                "event_time": str(dt),
                "payload_version": "1.0.0",
                "source": source,
                "partition_key": str(zone),
                "data": {"datetime": str(dt), "zone": str(zone)},
            }

        partition_key = str(zone).encode("utf-8")

        events_to_send = [
            (self.settings.topic_demand, demand_evt),
            (self.settings.topic_generation, gen_evt),
            (self.settings.topic_fuel_generation, fuel_evt),
        ]

        produced_ids: list[str] = []
        for topic_name, evt in events_to_send:
            payload_bytes = json.dumps(evt).encode("utf-8")
            self.producer.produce(
                topic=topic_name,
                key=partition_key,
                value=payload_bytes,
                on_delivery=self.delivery_callback,
            )
            produced_ids.append(evt["event_id"])

        self.producer.poll(0)

        return {
            "datetime": dt,
            "zone": zone,
            "produced_event_ids": produced_ids,
        }

    def run_stream(
        self,
        max_records: int | None = None,
        interval_seconds: float | None = None,
        file_override: str | None = None,
        touch_heartbeat: bool = True,
        start_date: str | None = None,
    ) -> int:

        interval = (
            interval_seconds
            if interval_seconds is not None
            else self.settings.replay_interval_seconds
        )
        effective_start = start_date if start_date is not None else self.settings.replay_start_date

        data_file = file_override or self.settings.maps_batch_file or self.settings.maps_replay_file
        try:
            records_gen = read_replay_records(data_file)
        except FileNotFoundError:
            fallback = self.settings.maps_replay_file
            logger.warning("File '%s' tidak ditemukan, beralih ke fallback '%s'", data_file, fallback)
            records_gen = read_replay_records(fallback)

        sent_count = 0
        logger.info(
            "Memulai streaming bertahap (interval: %.2fs, max_records: %s)...",
            interval,
            max_records,
        )

        try:
            for record in records_gen:
                dt = str(record.get("datetime") or "")
                if effective_start and dt and dt < effective_start:
                    continue
                res = self.publish_record(record)
                sent_count += 1

                if touch_heartbeat:
                    try:
                        HEARTBEAT_PATH.touch()
                    except Exception:
                        pass

                if sent_count % 10 == 0 or sent_count == 1:
                    logger.info(
                        "[%d] Dikirim record timestamp=%s (%d events: %s)",
                        sent_count,
                        res["datetime"],
                        len(res["produced_event_ids"]),
                        res["produced_event_ids"],
                    )

                if max_records is not None and sent_count >= max_records:
                    logger.info("Mencapai batas pengiriman max_records=%d. Selesai.", max_records)
                    break

                if interval > 0:
                    time.sleep(interval)

        finally:
            logger.info("Mem-flush producer buffer ke Kafka...")
            try:
                self.producer.flush(timeout=10.0)
            except Exception as e:
                logger.warning("Flush producer selesai/timeout: %s", e)

        logger.info("Streaming selesai. Total record dikirim: %d", sent_count)
        return sent_count

    def fetch_live_record(self, zone: str | None = None) -> dict[str, Any]:

        import requests

        target_zone = zone or self.settings.maps_zone
        base_url = self.settings.maps_base_url.rstrip("/")
        url = f"{base_url}/power-breakdown/latest"
        headers: dict[str, str] = {}
        if self.settings.maps_api_key and self.settings.maps_api_key != "change-me":
            headers["auth-token"] = self.settings.maps_api_key

        logger.info("Menghubungi Electricity Maps Live API: %s (zone=%s)...", url, target_zone)
        resp = requests.get(url, params={"zone": target_zone}, headers=headers, timeout=10)
        resp.raise_for_status()
        raw = resp.json()

        dt = raw.get("datetime") or raw.get("updatedAt")
        load = raw.get("powerConsumptionTotal")
        if not dt:
            raise ValueError("Respons Electricity Maps tidak memiliki datetime/updatedAt.")
        if load is None:
            raise ValueError("Respons Electricity Maps tidak memiliki powerConsumptionTotal.")
        mix = raw.get("powerProductionBreakdown") or raw.get("powerConsumptionBreakdown") or {}
        storage = raw.get("powerStorageBreakdown") or {}
        flows = raw.get("powerImportBreakdown") or {}

        return {
            "zone": raw.get("zone", target_zone),
            "datetime": dt,
            "total_load_mw": load,
            "fuel_mix": mix,
            "storage": storage,
            "flows": flows,
            "source": "electricity_maps_live_api",
            "stream_type": "live_telemetry",
        }

    def run_live_stream(
        self,
        poll_interval_seconds: float = 60.0,
        max_polls: int | None = None,
        touch_heartbeat: bool = True,
    ) -> int:

        logger.info(
            "Memulai LIVE Streaming Producer dari API (interval polling: %.1fs, max_polls: %s)...",
            poll_interval_seconds,
            max_polls,
        )
        polls_count = 0
        published_count = 0
        last_seen_dt: str | None = None

        try:
            while True:
                polls_count += 1
                try:
                    record = self.fetch_live_record()
                    dt = record.get("datetime")

                    if dt and dt == last_seen_dt:
                        logger.info(
                            "[Poll #%d] Data API belum diperbarui (%s). Menunggu siklus berikutnya...",
                            polls_count,
                            dt,
                        )
                    else:
                        res = self.publish_record(record)
                        last_seen_dt = dt
                        published_count += 1
                        logger.info(
                            "[LIVE API Poll #%d] Event live berhasil dipublikasikan: timestamp=%s (%d events: %s)",
                            polls_count,
                            res["datetime"],
                            len(res["produced_event_ids"]),
                            res["produced_event_ids"],
                        )
                except Exception as exc:
                    logger.error("[Poll #%d] Gagal menarik data dari Live API: %s", polls_count, exc)

                if touch_heartbeat:
                    try:
                        HEARTBEAT_PATH.touch()
                    except Exception:
                        pass

                if max_polls is not None and polls_count >= max_polls:
                    logger.info("Mencapai batas polling max_polls=%d. Selesai.", max_polls)
                    break

                try:
                    self.producer.flush(timeout=5.0)
                except Exception:
                    pass

                time.sleep(poll_interval_seconds)
        finally:
            logger.info("Mem-flush producer buffer ke Kafka...")
            try:
                self.producer.flush(timeout=10.0)
            except Exception as e:
                logger.warning("Flush producer selesai/timeout: %s", e)
            logger.info("Menutup live streaming. Total event dipublikasikan: %d", published_count)

        return published_count

def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="[%(asctime)s] %(levelname)s [%(name)s]: %(message)s",
    )
    parser = argparse.ArgumentParser(description="Streaming Producer Electricity Maps (Laptop 1 - Node A)")
    parser.add_argument("--mode", type=str, choices=["replay", "live"], default=None, help="Mode streaming: 'replay' (default) atau 'live' (langsung dari API)")
    parser.add_argument("--limit", type=int, default=None, help="Batas jumlah record yang dikirim atau poll count (opsional)")
    parser.add_argument("--interval", type=float, default=None, help="Interval antar pengiriman / polling (detik)")
    parser.add_argument("--file", type=str, default=None, help="Path override dataset replay (JSON / CSV)")
    parser.add_argument("--bootstrap", type=str, default=None, help="Kafka bootstrap servers override")

    args = parser.parse_args()

    settings = get_settings()
    if args.bootstrap:
        object.__setattr__(settings, "bootstrap_servers", args.bootstrap)

    active_mode = args.mode or settings.ingestion_mode or "replay"
    producer = StreamProducer(settings=settings)

    if active_mode == "live":
        poll_interval = args.interval if args.interval is not None else 60.0
        producer.run_live_stream(
            poll_interval_seconds=poll_interval,
            max_polls=args.limit,
        )
    else:
        producer.run_stream(
            max_records=args.limit,
            interval_seconds=args.interval,
            file_override=args.file,
        )

if __name__ == "__main__":
    main()
