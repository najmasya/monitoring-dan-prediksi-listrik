"""Replay data Gold (dari replica) sebagai event streaming ke Redpanda."""
import json
import logging
import os
import time

from confluent_kafka import Producer
from prometheus_client import Counter

from dabd_common.db import get_connection
from dabd_common.log import setup_logging
from dabd_common.metrics import start_metrics_server

SENT = Counter("dabd_producer_events_total", "Event terkirim ke Redpanda")
log = logging.getLogger("producer")


def main() -> None:
    setup_logging("stream-producer")
    start_metrics_server()
    topic = os.environ["KAFKA_TOPIC_RAW"]
    delay = 1.0 / float(os.getenv("REPLAY_RATE_EPS", "5"))
    producer = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"], "enable.idempotence": True})
    offset = 0
    while True:
        with get_connection("replica") as conn:
            rows = conn.execute(
                """SELECT period, respondent, type, value_mwh FROM gold.electricity_demand
                   ORDER BY period, respondent, type OFFSET %s LIMIT 500""", (offset,)
            ).fetchall()
        if not rows:
            log.info("tidak ada data baru, menunggu...")
            time.sleep(30)
            continue
        for period, respondent, typ, value in rows:
            event = {
                "event_id": f"{period.isoformat()}|{respondent}|{typ}",
                "period": period.isoformat(), "respondent": respondent, "type": typ,
                "value_mwh": float(value) if value is not None else None,
            }
            producer.produce(topic, key=respondent, value=json.dumps(event))
            producer.poll(0)
            SENT.inc()
            time.sleep(delay)
        producer.flush()
        offset += len(rows)


if __name__ == "__main__":
    main()
