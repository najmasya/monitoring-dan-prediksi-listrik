"""Dashboard Streamlit - Node D.

Konsumsi Serving API (read-only) untuk menampilkan 4+ KPI, 2 filter (zone + rentang
waktu), indikator freshness, dan grafik forecast/bauran pembangkit.
"""
from __future__ import annotations

import os
from datetime import date, timedelta

import pandas as pd
import requests
import streamlit as st

SERVING_API_URL = os.getenv("SERVING_API_URL", "http://127.0.0.1:8001")
TIMEOUT = 8

st.set_page_config(
    page_title="Energy Intelligence - Serving Dashboard",
    page_icon="⚡",
    layout="wide",
)


@st.cache_data(ttl=30)
def api_get(path: str, params: dict | None = None):
    try:
        resp = requests.get(f"{SERVING_API_URL}{path}", params=params or {}, timeout=TIMEOUT)
        resp.raise_for_status()
        return resp.json()
    except Exception as exc:  # noqa: BLE001
        return {"_error": str(exc)}


def as_dataframe(data) -> pd.DataFrame:
    if isinstance(data, list) and data:
        return pd.DataFrame(data)
    return pd.DataFrame()


def fmt(value, suffix: str = "", digits: int = 1) -> str:
    if value is None:
        return "—"
    try:
        return f"{value:,.{digits}f}{suffix}"
    except (TypeError, ValueError):
        return str(value)


st.title("⚡ Energy Intelligence — Serving Dashboard")
st.caption(f"Serving API: {SERVING_API_URL}")

# ---------- Filter (2 filter) ----------
with st.sidebar:
    st.header("Filter")
    ba = st.text_input("Zone / Balancing Authority", value="ID")
    today = date.today()
    default_start = today - timedelta(days=7)
    start_date = st.date_input("Tanggal mulai", value=default_start)
    end_date = st.date_input("Tanggal akhir", value=today)
    st.caption("Filter tanggal & zona berlaku untuk seluruh panel.")

if start_date > end_date:
    st.error("Tanggal mulai tidak boleh melebihi tanggal akhir.")
    st.stop()

start_iso = f"{start_date.isoformat()}T00:00:00Z"
end_iso = f"{end_date.isoformat()}T23:59:59Z"
range_params = {"ba": ba, "start": start_iso, "end": end_iso}

# ---------- KPI ----------
kpi = api_get("/kpi/summary", range_params)
fresh = api_get("/freshness", {"ba": ba})

if isinstance(kpi, dict) and "_error" in kpi:
    st.warning(f"Belum bisa menghubungi Serving API: {kpi['_error']}")

demand_kpi = (kpi or {}).get("demand", {}) if isinstance(kpi, dict) else {}
gen_kpi = (kpi or {}).get("generation", {}) if isinstance(kpi, dict) else {}
acc_kpi = (kpi or {}).get("accuracy", {}) if isinstance(kpi, dict) else {}

c1, c2, c3, c4, c5 = st.columns(5)
c1.metric("Rata-rata Demand", fmt(demand_kpi.get("avg_demand"), " MW"))
c2.metric("Peak Demand", fmt(demand_kpi.get("peak_demand"), " MW"))
c3.metric(
    "Renewable Share",
    fmt((gen_kpi.get("renewable_share") or 0) * 100 if gen_kpi.get("renewable_share") is not None else None, " %"),
)
mape = acc_kpi.get("mape")
c4.metric("MAPE", fmt(mape * 100 if mape is not None else None, " %", 2))
pred_lag = (fresh or {}).get("prediction_lag_seconds") if isinstance(fresh, dict) else None
c5.metric("Freshness Prediksi", fmt(pred_lag / 60 if pred_lag is not None else None, " menit"))

# ---------- Freshness detail ----------
with st.expander("Detail freshness data"):
    if isinstance(fresh, dict) and "_error" not in fresh:
        st.json(fresh)
    else:
        st.info("Data freshness belum tersedia.")

# ---------- Demand over time ----------
st.subheader("Demand per jam")
demand_rows = api_get("/demand", {**range_params, "limit": 5000})
demand_df = as_dataframe(demand_rows)
if not demand_df.empty:
    demand_df["ts_utc"] = pd.to_datetime(demand_df["ts_utc"])
    demand_df = demand_df.sort_values("ts_utc")
    st.line_chart(demand_df.set_index("ts_utc")["demand_mwh"], height=280)
else:
    st.info("Belum ada data demand pada rentang ini (dipublish Airflow Node B).")

# ---------- Forecast vs actual ----------
st.subheader("Forecast vs Actual")
acc_rows = api_get("/forecast-accuracy", {**range_params, "limit": 5000})
acc_df = as_dataframe(acc_rows)
if not acc_df.empty:
    acc_df["ts_utc"] = pd.to_datetime(acc_df["ts_utc"])
    acc_df = acc_df.sort_values("ts_utc")
    st.line_chart(acc_df.set_index("ts_utc")[["actual", "predicted"]], height=280)
else:
    st.info("Belum ada data forecast_accuracy pada rentang ini.")

# ---------- Generation mix ----------
st.subheader("Bauran Pembangkit")
gen_rows = api_get("/generation-mix", {**range_params, "limit": 5000})
gen_df = as_dataframe(gen_rows)
if not gen_df.empty:
    gen_df["ts_utc"] = pd.to_datetime(gen_df["ts_utc"])
    pivot = (
        gen_df.groupby(["ts_utc", "fuel_type"])["generation_mwh"]
        .sum()
        .unstack("fuel_type")
        .fillna(0)
        .sort_index()
    )
    st.bar_chart(pivot, height=300)
else:
    st.info("Belum ada data bauran pembangkit pada rentang ini.")

# ---------- Latest predictions (stream) ----------
st.subheader("Prediksi Terbaru (stream)")
pred_rows = api_get("/forecast/latest", {"ba": ba, "limit": 50})
pred_df = as_dataframe(pred_rows)
if not pred_df.empty:
    st.dataframe(pred_df, use_container_width=True, hide_index=True)
else:
    st.info("Belum ada hasil inference (consumer Node A belum menembak /predict).")
