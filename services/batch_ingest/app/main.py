"""STUB batch_ingest - ganti dengan implementasi asli. /health wajib dipertahankan."""
from fastapi import FastAPI

app = FastAPI(title="batch_ingest")


@app.get("/health")
def health():
    return {"status": "ok", "service": "batch_ingest"}
