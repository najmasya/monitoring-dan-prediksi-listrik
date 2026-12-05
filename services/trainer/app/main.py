import secrets

from fastapi import FastAPI, Header, HTTPException

from . import config, jobs


def _validate_config():
    token = config.JOB_RUNNER_TOKEN
    if not token or token == "change-me":
        raise RuntimeError(
            "JOB_RUNNER_TOKEN must be set to a non-default value before starting"
        )


_validate_config()

app = FastAPI(title="trainer")


def authorize(token):
    expected = config.JOB_RUNNER_TOKEN
    if not expected or not token or not secrets.compare_digest(token, expected):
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


@app.post("/hourly-forecast")
def hourly_forecast(x_token: str = Header(None, alias="X-Token")):
    authorize(x_token)
    return jobs.hourly_forecast()


@app.post("/daily-train")
def daily_train(x_token: str = Header(None, alias="X-Token")):
    authorize(x_token)
    return jobs.train_daily()


@app.post("/daily-forecast")
def daily_forecast(x_token: str = Header(None, alias="X-Token")):
    authorize(x_token)
    return jobs.daily_forecast()


@app.post("/hourly-train")
def hourly_train(x_token: str = Header(None, alias="X-Token")):
    authorize(x_token)
    return jobs.train_hourly_histgb()


@app.post("/weekly-train")
def weekly_train(x_token: str = Header(None, alias="X-Token")):
    authorize(x_token)
    return jobs.train_weekly()


@app.post("/weekly-forecast")
def weekly_forecast(x_token: str = Header(None, alias="X-Token")):
    authorize(x_token)
    return jobs.weekly_forecast()


@app.post("/forecast-all")
def forecast_all(x_token: str = Header(None, alias="X-Token")):
    authorize(x_token)
    return jobs.forecast_all()
