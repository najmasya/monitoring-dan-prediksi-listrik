import os

from dabd_common.log import setup_logging
from dabd_common.metrics import start_metrics_server
from flows.eia_batch import eia_batch_flow

if __name__ == "__main__":
    setup_logging("ingestion")
    start_metrics_server()
    eia_batch_flow.serve(
        name="eia-batch-hourly",
        cron=os.getenv("BATCH_CRON", "0 * * * *"),
        parameters={"lookback_days": int(os.getenv("BATCH_LOOKBACK_DAYS", "7"))},
    )
