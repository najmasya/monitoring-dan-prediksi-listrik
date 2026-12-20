"""Unit tests untuk infra/scripts/init_topics.py (Topic Management & Idempotensi)."""
from __future__ import annotations

from unittest.mock import MagicMock, patch

from infra.scripts.init_topics import TOPIC_CONFIGS, create_topics, list_cluster_topics


def test_topic_specification_definitions() -> None:
    """Memastikan topic resmi terdefinisi dengan partisi yang tepat (data=3, dlq=1)."""
    assert "demand" in TOPIC_CONFIGS
    assert "generation" in TOPIC_CONFIGS
    assert "fuel_generation" in TOPIC_CONFIGS
    assert "weather" in TOPIC_CONFIGS
    assert "dlq" in TOPIC_CONFIGS

    # Data topics harus memiliki 3 partisi
    assert TOPIC_CONFIGS["demand"]["partitions"] == 3
    assert TOPIC_CONFIGS["generation"]["partitions"] == 3
    assert TOPIC_CONFIGS["fuel_generation"]["partitions"] == 3
    assert TOPIC_CONFIGS["weather"]["partitions"] == 3

    # DLQ cukup 1 partisi untuk mempertahankan urutan kronologis error
    assert TOPIC_CONFIGS["dlq"]["partitions"] == 1


def test_create_topics_idempotent() -> None:
    """Menguji pemanggilan AdminClient untuk membuat topic baru dan idempotensi jika sudah ada."""
    with patch("infra.scripts.init_topics.AdminClient") as mock_admin_cls:
        mock_admin = MagicMock()
        mock_admin_cls.return_value = mock_admin

        # Skenario 1: Belum ada topic sama sekali di broker
        mock_metadata = MagicMock()
        mock_metadata.topics = {}
        mock_admin.list_topics.return_value = mock_metadata

        mock_futures = {
            "demand": MagicMock(),
            "generation": MagicMock(),
            "fuel_generation": MagicMock(),
            "weather": MagicMock(),
            "dlq": MagicMock(),
        }
        for f in mock_futures.values():
            f.result.return_value = None
        mock_admin.create_topics.return_value = mock_futures

        ok = create_topics("localhost:9092")
        assert ok is True
        assert mock_admin.create_topics.called

        # Ambil argument new_topics yang dikirim ke create_topics
        new_topics_arg = mock_admin.create_topics.call_args[0][0]
        assert len(new_topics_arg) == 5
        topic_names = {nt.topic for nt in new_topics_arg}
        assert topic_names == {"demand", "generation", "fuel_generation", "weather", "dlq"}

        # Skenario 2: Semua topic sudah ada di broker (Idempotent: tidak boleh crash dan tidak memanggil create_topics)
        mock_admin.create_topics.reset_mock()
        mock_metadata.topics = {
            "demand": MagicMock(),
            "generation": MagicMock(),
            "fuel_generation": MagicMock(),
            "weather": MagicMock(),
            "dlq": MagicMock(),
        }
        ok_existing = create_topics("localhost:9092")
        assert ok_existing is True
        assert not mock_admin.create_topics.called


def test_list_cluster_topics() -> None:
    """Menguji fungsi pembacaan daftar topic aktif dan partisinya."""
    with patch("infra.scripts.init_topics.AdminClient") as mock_admin_cls:
        mock_admin = MagicMock()
        mock_admin_cls.return_value = mock_admin

        mock_metadata = MagicMock()
        topic_a = MagicMock()
        topic_a.partitions = {0: MagicMock(), 1: MagicMock(), 2: MagicMock()}
        topic_dlq = MagicMock()
        topic_dlq.partitions = {0: MagicMock()}

        mock_metadata.topics = {"demand": topic_a, "dlq": topic_dlq}
        mock_admin.list_topics.return_value = mock_metadata

        result = list_cluster_topics("localhost:9092")
        assert result == {"demand": 3, "dlq": 1}
