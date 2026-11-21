"""Alerting utilities for Airflow DAGs (Telegram notifications)."""
import os
import logging
import requests

logger = logging.getLogger(__name__)

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")


def send_telegram_alert(message: str) -> bool:
    """Send alert message to Telegram if credentials are configured."""
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        logger.info("Telegram notification skipped: TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID not set.")
        return False

    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": TELEGRAM_CHAT_ID,
        "text": message,
        "parse_mode": "Markdown",
    }
    try:
        resp = requests.post(url, json=payload, timeout=10)
        resp.raise_for_status()
        return True
    except Exception as exc:
        logger.warning("Failed to send Telegram alert: %s", exc)
        return False


def on_failure_callback(context: dict) -> None:
    """Airflow failure callback to notify via Telegram."""
    dag_id = context.get("dag", {}).dag_id if context.get("dag") else context.get("dag_id", "unknown_dag")
    task_id = context.get("task_instance", {}).task_id if context.get("task_instance") else "unknown_task"
    execution_date = context.get("execution_date") or context.get("logical_date")
    exception = context.get("exception", "No exception info")

    msg = (
        f"🚨 *Airflow Task Failure Alert* 🚨\n"
        f"• *DAG:* `{dag_id}`\n"
        f"• *Task:* `{task_id}`\n"
        f"• *Execution Date:* `{execution_date}`\n"
        f"• *Error:* ```{exception}```"
    )
    send_telegram_alert(msg)

