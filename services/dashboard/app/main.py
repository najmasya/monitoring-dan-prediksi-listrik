import os

import pandas as pd
import requests
import streamlit as st

API = os.environ["API_BASE_URL"]
st.set_page_config(page_title="Data Listrik Amerika (EIA)", layout="wide")
st.title("Dashboard Data Listrik Amerika (EIA)")

respondent = st.sidebar.text_input("Respondent (kode BA/region)", "CISO")
limit = st.sidebar.slider("Jumlah jam terakhir", 24, 1000, 168)


def fetch(path: str, **params) -> pd.DataFrame:
    r = requests.get(f"{API}{path}", params=params, timeout=10)
    r.raise_for_status()
    return pd.DataFrame(r.json())


try:
    actual = fetch("/v1/demand", respondent=respondent, limit=limit)
    forecast = fetch("/v1/forecast", respondent=respondent)
except Exception as exc:  # noqa: BLE001
    st.error(f"Gagal mengambil data dari API: {exc}")
    st.stop()

if actual.empty:
    st.info("Belum ada data. Pastikan batch ingestion sudah berjalan.")
else:
    actual["period"] = pd.to_datetime(actual["period"])
    actual["value_mwh"] = pd.to_numeric(actual["value_mwh"])
    st.subheader("Demand aktual (MWh)")
    st.line_chart(actual.set_index("period")["value_mwh"])
if not forecast.empty:
    forecast["period"] = pd.to_datetime(forecast["period"])
    forecast["yhat_mwh"] = pd.to_numeric(forecast["yhat_mwh"])
    st.subheader("Prediksi 24 jam ke depan (MWh)")
    st.line_chart(forecast.set_index("period")["yhat_mwh"])
