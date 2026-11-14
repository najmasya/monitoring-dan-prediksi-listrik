"""STUB serving_api - ganti dengan implementasi asli. /health wajib dipertahankan."""
from fastapi import FastAPI

app = FastAPI(title="serving_api")


@app.get("/health")
def health():
    return {"status": "ok", "service": "serving_api"}
