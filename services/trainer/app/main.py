import secrets

from fastapi import FastAPI, Header, HTTPException

from . import config, jobs, prometheus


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


@app.get("/metrics")
def metrics():
    return prometheus.metrics_response()


@app.post("/train")
def train(x_token: str = Header(None, alias="X-Token")):
    authorize(x_token)
    return prometheus.run_job(
        "hourly_train", jobs.train, records_training_output=True
    )


@app.post("/batch-inference")
def batch_inference(x_token: str = Header(None, alias="X-Token")):
    authorize(x_token)
    return prometheus.run_job("batch_inference", jobs.batch_inference)


@app.post("/hourly-forecast")
def hourly_forecast(x_token: str = Header(None, alias="X-Token")):
    authorize(x_token)
    return prometheus.run_job("hourly_forecast", jobs.hourly_forecast)


@app.post("/daily-train")
def daily_train(x_token: str = Header(None, alias="X-Token")):
    authorize(x_token)
    return prometheus.run_job(
        "daily_train", jobs.train_daily, records_training_output=True
    )


@app.post("/daily-forecast")
def daily_forecast(x_token: str = Header(None, alias="X-Token")):
    authorize(x_token)
    return prometheus.run_job("daily_forecast", jobs.daily_forecast)


@app.post("/hourly-train")
def hourly_train(x_token: str = Header(None, alias="X-Token")):
    authorize(x_token)
    return prometheus.run_job(
        "hourly_train", jobs.train_hourly_histgb, records_training_output=True
    )


@app.post("/weekly-train")
def weekly_train(x_token: str = Header(None, alias="X-Token")):
    authorize(x_token)
    return prometheus.run_job(
        "weekly_train", jobs.train_weekly, records_training_output=True
    )


@app.post("/weekly-forecast")
def weekly_forecast(x_token: str = Header(None, alias="X-Token")):
    authorize(x_token)
    return prometheus.run_job("weekly_forecast", jobs.weekly_forecast)


@app.post("/forecast-all")
def forecast_all(x_token: str = Header(None, alias="X-Token")):
    authorize(x_token)
    return prometheus.run_job("forecast_all", jobs.forecast_all)
