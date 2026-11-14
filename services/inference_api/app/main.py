"""STUB inference_api - ganti dengan implementasi asli. /health wajib dipertahankan."""
from fastapi import FastAPI

app = FastAPI(title="inference_api")


@app.get("/health")
def health():
    return {"status": "ok", "service": "inference_api"}
