from __future__ import annotations

import argparse
import logging
import os
import sys

from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

logging.basicConfig(level=logging.INFO, format="[%(asctime)s] %(levelname)s: %(message)s")
logger = logging.getLogger("init_topics")

TOPIC_CONFIGS: dict[str, dict[str, int]] = {
    "demand": {"partitions": 3, "replication_factor": 1},
    "generation": {"partitions": 3, "replication_factor": 1},
    "fuel_generation": {"partitions": 3, "replication_factor": 1},
    "weather": {"partitions": 3, "replication_factor": 1},
    "dlq": {"partitions": 1, "replication_factor": 1},
}

def create_topics(
    bootstrap_servers: str,
    topic_configs: dict[str, dict[str, int]] | None = None,
    timeout_sec: float = 15.0,
) -> bool:
    configs = topic_configs or TOPIC_CONFIGS
    logger.info("Menghubungi Kafka broker di %s...", bootstrap_servers)
    admin_client = AdminClient({"bootstrap.servers": bootstrap_servers})

    try:
        cluster_metadata = admin_client.list_topics(timeout=timeout_sec)
    except KafkaException as exc:
        logger.error("Gagal terhubung ke broker %s: %s", bootstrap_servers, exc)
        return False

    existing_topics = set(cluster_metadata.topics.keys())
    logger.info("Topic yang sudah ada di broker: %s", sorted(list(existing_topics)))

    new_topics = [
        NewTopic(
            topic=t,
            num_partitions=cfg["partitions"],
            replication_factor=cfg["replication_factor"],
        )
        for t, cfg in configs.items()
        if t not in existing_topics
    ]

    if not new_topics:
        logger.info("Semua topic streaming (%s) sudah tersedia di broker.", list(configs.keys()))
        return True

    logger.info(
        "Mendaftarkan %d topic baru: %s...",
        len(new_topics),
        [f"{nt.topic} (p={nt.num_partitions})" for nt in new_topics],
    )

    futures = admin_client.create_topics(new_topics, request_timeout=timeout_sec)
    all_succeeded = True

    for topic_name, future in futures.items():
        try:
            future.result()
            logger.info("Topic '%s' BERHASIL dibuat.", topic_name)
        except Exception as exc:
            err_msg = str(exc).lower()
            if "topic_already_exists" in err_msg or "already exists" in err_msg:
                logger.info("Topic '%s' sudah ada (idempotent).", topic_name)
            else:
                logger.error("Gagal membuat topic '%s': %s", topic_name, exc)
                all_succeeded = False

    return all_succeeded

def list_cluster_topics(bootstrap_servers: str, timeout_sec: float = 10.0) -> dict[str, int]:
    admin_client = AdminClient({"bootstrap.servers": bootstrap_servers})
    meta = admin_client.list_topics(timeout=timeout_sec)
    return {name: len(t.partitions) for name, t in meta.topics.items()}

def main() -> None:
    parser = argparse.ArgumentParser(description="Inisialisasi Idempotent Kafka Topics (Laptop 1)")
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS") or os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
        help="Kafka bootstrap server (host:port)",
    )
    parser.add_argument("--list", action="store_true", help="Tampilkan daftar topic aktif")
    args = parser.parse_args()

    if args.list:
        try:
            topics = list_cluster_topics(args.bootstrap_servers)
            print("\n=== DAFTAR TOPIC DI BROKER ===")
            for name, p_count in sorted(topics.items()):
                print(f" - {name:<25} : {p_count} partisi")
        except Exception as e:
            print(f"Error list topics: {e}")
            sys.exit(1)
        sys.exit(0)

    success = create_topics(args.bootstrap_servers)
    sys.exit(0 if success else 1)

if __name__ == "__main__":
    main()
