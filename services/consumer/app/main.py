"""Consumer: deduplikasi (PK event_id) + Dead Letter Queue."""
import json
import logging
import os

from confluent_kafka import Consumer, Producer
from prometheus_client import Counter

from dabd_common.db import get_connection
from dabd_common.log import setup_logging
from dabd_common.metrics import start_metrics_server

OK = Counter("dabd_consumer_ok_total", "Event baru tersimpan")
DUP = Counter("dabd_consumer_duplicate_total", "Event duplikat diabaikan")
DLQ = Counter("dabd_consumer_dlq_total", "Pesan dikirim ke DLQ")
log = logging.getLogger("consumer")
REQUIRED = ("event_id", "period", "respondent", "type")


def main() -> None:
    setup_logging("consumer")
    start_metrics_server()
    bootstrap = os.environ["KAFKA_BOOTSTRAP"]
    topic, dlq_topic = os.environ["KAFKA_TOPIC_RAW"], os.environ["KAFKA_TOPIC_DLQ"]
    consumer = Consumer({
        "bootstrap.servers": bootstrap, "group.id": os.getenv("KAFKA_GROUP_ID", "dabd-consumer"),
        "auto.offset.reset": "earliest", "enable.auto.commit": False,
    })
    dlq_producer = Producer({"bootstrap.servers": bootstrap})
    consumer.subscribe([topic])
    conn = get_connection("primary")
    conn.autocommit = True
    # TODO: tambahkan reconnect bila koneksi DB putus

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            log.error("kafka error: %s", msg.error())
            continue
        try:
            ev = json.loads(msg.value())
            missing = [k for k in REQUIRED if k not in ev]
            if missing:
                raise ValueError(f"field hilang: {missing}")
            cur = conn.execute(
                """INSERT INTO stream.events (event_id, period, respondent, type, value_mwh)
                   VALUES (%s, %s, %s, %s, %s) ON CONFLICT (event_id) DO NOTHING""",
                (ev["event_id"], ev["period"], ev["respondent"], ev["type"], ev.get("value_mwh")),
            )
            (DUP if cur.rowcount == 0 else OK).inc()
        except Exception as exc:  # noqa: BLE001
            log.warning("kirim ke DLQ: %s", exc)
            raw = msg.value().decode("utf-8", "replace")
            dlq_producer.produce(dlq_topic, value=msg.value())
            dlq_producer.poll(0)
            conn.execute(
                "INSERT INTO stream.dead_letter (topic, payload, error) VALUES (%s, to_jsonb(%s::text), %s)",
                (msg.topic(), raw, str(exc)),
            )
            DLQ.inc()
        consumer.commit(msg)


if __name__ == "__main__":
    main()
