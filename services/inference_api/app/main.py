from fastapi import FastAPI

app = FastAPI(title="inference_api")

@app.get("/health")
def health():
    return {"status": "ok", "service": "inference_api"}
