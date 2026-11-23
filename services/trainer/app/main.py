from fastapi import FastAPI, Header, HTTPException

from . import config, jobs

app = FastAPI(title="trainer")


def authorize(token):
    if token != config.JOB_RUNNER_TOKEN:
        raise HTTPException(status_code=401, detail="Invalid or missing X-Token")


@app.get("/health")
def health():
    return {"status": "ok", "service": "trainer"}


@app.post("/train")
def train(x_token: str = Header(None, alias="X-Token")):
    authorize(x_token)
    return jobs.train()


@app.post("/batch-inference")
def batch_inference(x_token: str = Header(None, alias="X-Token")):
    authorize(x_token)
    return jobs.batch_inference()
