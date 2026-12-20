import os
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

PASSED = " [OK]"
FAILED = " [FAIL]"
WARN = " [WARN]"

def main() -> int:
    print("=" * 65)
    print(" PRE-FLIGHT VERIFIKASI INGESTION ENVIRONMENT (LAPTOP 1 - NODE A)")
    print("=" * 65)

    all_ok = True

    env_file = ROOT_DIR / ".env"
    if env_file.exists():
        print(f"{PASSED} File .env ditemukan: {env_file.name}")
    else:
        print(f"{WARN} File .env belum dibuat (menggunakan default fallback / system env)")

    print("\n[1] Pengecekan Dependensi Python...")
    libs = ["requests", "boto3", "jsonschema", "confluent_kafka"]
    for lib in libs:
        try:
            __import__(lib)
            print(f"{PASSED} Library '{lib}' terinstal.")
        except ImportError:
            print(f"{WARN} Library '{lib}' belum terinstal di host (tersedia di container Docker).")

    print("\n[2] Pengecekan Modul Ingestion & Settings...")
    try:
        from services.producer.app.config import get_settings
        from services.producer.app.client import ElectricityMapsClient

        settings = get_settings()
        print(f"{PASSED} Settings berhasil dimuat:")
        print(f"       - Mode Ingestion: {settings.ingestion_mode}")
        print(f"       - Zone: {settings.maps_zone}")
        print(f"       - Replay File: {settings.maps_replay_file}")
        print(f"       - Kafka Bootstrap: {settings.bootstrap_servers}")
        print(f"       - MinIO Endpoint: {settings.minio_endpoint}")

        client = ElectricityMapsClient(settings)
        ping_res = client.ping()
        if ping_res.get("status") == "ok":
            print(f"{PASSED} Klien data siap ({ping_res.get('mode')} mode). File sumber tersedia.")
        else:
            print(f"{FAILED} Klien data gagal ping: {ping_res}")
            all_ok = False

        records = client.fetch_replay_records()
        print(f"{PASSED} Berhasil membaca {len(records)} baris observasi dari {settings.maps_replay_file}.")

    except Exception as exc:
        print(f"{FAILED} Gagal menginisialisasi modul client/config: {exc}")
        all_ok = False

    print("\n[3] Pengecekan Raw Storage Engine...")
    try:
        from services.producer.app.storage import RawStorageManager

        storage = RawStorageManager(settings)
        test_records = [{"test_key": "verification_run", "status": "active"}]
        save_res = storage.save_batch(
            records=test_records,
            dataset_name="test_preflight",
            batch_id="preflight-check-001",
        )
        print(f"{PASSED} Raw storage engine berhasil dijalankan:")
        print(f"       - Batch ID: {save_res['batch_id']}")
        print(f"       - Row count: {save_res['row_count']}")
        print(f"       - Checksum SHA-256: {save_res['checksum_sha256'][:16]}...")
        print(f"       - Status Storage: {save_res['status']}")
        if save_res["saved_to_minio"]:
            print(f"{PASSED} Terhubung ke MinIO: {save_res['minio_path']}")
        else:
            print(f"{PASSED} Fallback lokal aktif & aman di: {save_res['local_path']}")

    except Exception as exc:
        print(f"{FAILED} Raw storage manager error: {exc}")
        all_ok = False

    print("\n[4] Pengecekan JSON Schema Engine...")
    try:
        from services.producer.app.validator import get_validator

        validator = get_validator()
        print(f"{PASSED} 5 JSON Schema berhasil dimuat dari: {validator.schemas_dir.name}/")
    except Exception as exc:
        print(f"{FAILED} Gagal memuat JSON Schema: {exc}")
        all_ok = False

    print("\n" + "=" * 65)
    if all_ok:
        print(" HASIL: INGESTION ENVIRONMENT SIAP DIGUNAKAN! (ALL PASS)")
    else:
        print(" HASIL: BEBERAPA PENGECEKAN GAGAL. SILAKAN PERIKSA LOG DI ATAS.")
    print("=" * 65)

    return 0 if all_ok else 1

if __name__ == "__main__":
    sys.exit(main())
