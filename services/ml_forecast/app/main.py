"""Forecast demand 24 jam: GradientBoosting + MLflow. Baca dari replica, tulis ke primary."""
import logging
import os
import time

import mlflow
import pandas as pd
from prometheus_client import Gauge
from sklearn.ensemble import GradientBoostingRegressor
from sklearn.metrics import mean_absolute_error

from dabd_common.db import get_connection
from dabd_common.log import setup_logging
from dabd_common.metrics import start_metrics_server

MAE = Gauge("dabd_ml_last_mae", "MAE model terakhir (MWh)")
log = logging.getLogger("ml")


def load_series(respondent: str) -> pd.DataFrame:
    with get_connection("replica") as conn:
        rows = conn.execute(
            "SELECT period, value_mwh FROM gold.electricity_demand "
            "WHERE respondent = %s AND type = 'D' ORDER BY period", (respondent,),
        ).fetchall()
    df = pd.DataFrame(rows, columns=["period", "value"]).set_index("period")
    df["value"] = df["value"].astype(float)
    return df.asfreq("h").interpolate()


def feats(idx: pd.DatetimeIndex, lag24) -> pd.DataFrame:
    return pd.DataFrame({"hour": idx.hour, "dow": idx.dayofweek, "lag24": lag24}, index=idx)


def run_once(respondent: str) -> None:
    df = load_series(respondent)
    if len(df) < 24 * 7:
        log.info("data belum cukup (%d jam) untuk %s", len(df), respondent)
        return
    x, y = feats(df.index, df["value"].shift(24)).iloc[24:], df["value"].iloc[24:]
    split = int(len(x) * 0.8)
    mlflow.set_experiment("eia-demand-forecast")
    with mlflow.start_run() as run:
        model = GradientBoostingRegressor(random_state=42).fit(x.iloc[:split], y.iloc[:split])
        mae = mean_absolute_error(y.iloc[split:], model.predict(x.iloc[split:]))
        mlflow.log_params({"respondent": respondent, "model": "GradientBoostingRegressor"})
        mlflow.log_metric("mae", mae)
        MAE.set(mae)
        model.fit(x, y)  # refit semua data
        future = pd.date_range(df.index[-1] + pd.Timedelta(hours=1), periods=24, freq="h")
        preds = model.predict(feats(future, df["value"].iloc[-24:].values))
        with get_connection("primary") as conn, conn.cursor() as cur:
            cur.executemany(
                """INSERT INTO ml.forecasts (respondent, period, yhat_mwh, model_run) VALUES (%s,%s,%s,%s)
                   ON CONFLICT (respondent, period) DO UPDATE
                   SET yhat_mwh = EXCLUDED.yhat_mwh, model_run = EXCLUDED.model_run, created_at = now()""",
                [(respondent, t.to_pydatetime(), float(p), run.info.run_id) for t, p in zip(future, preds)],
            )
        log.info("forecast selesai, MAE=%.1f", mae)


def main() -> None:
    setup_logging("ml-forecast")
    start_metrics_server()
    respondent = os.getenv("ML_RESPONDENT", "CISO")
    interval = int(os.getenv("ML_INTERVAL_SECONDS", "3600"))
    while True:
        try:
            run_once(respondent)
        except Exception:  # noqa: BLE001
            log.exception("run forecast gagal")
        time.sleep(interval)


if __name__ == "__main__":
    main()
