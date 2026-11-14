"""STUB trainer - ganti dengan implementasi asli. /health wajib dipertahankan."""
from fastapi import FastAPI

app = FastAPI(title="trainer")


@app.get("/health")
def health():
    return {"status": "ok", "service": "trainer"}
