"""Dashboard Streamlit - Node D.

Konsumsi Serving API dan MLflow Node C. Semua request berjalan server-side.
"""
from __future__ import annotations

import html
import json
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent))

import api
import charts
import data

VIEWS = {
    "Overview": "overview",
    "Demand Monitoring": "demand",
    "Data Masuk": "observations",
    "Forecast": "forecast",
    "Generation Mix": "generation",
    "Prediction Stream": "predictions",
    "Models": "models",
    "Runs": "runs",
    "Data & Pipeline": "data",
}

TITLES = {
    "overview": "Operational Overview",
    "demand": "Demand Monitoring",
    "observations": "Data Masuk",
    "forecast": "Forecast vs Actual",
    "generation": "Generation Mix",
    "predictions": "Prediction Stream",
    "models": "Model Performance",
    "runs": "Model Run History",
    "data": "Data & Pipeline Health",
}

SUBTITLES = {
    "overview": "Demand, generation, forecast, and system health in one view.",
    "demand": "Hourly demand, profile, coverage, and missing data.",
    "observations": "Observasi listrik dan cuaca terbaru yang tersimpan di Bronze MinIO.",
    "forecast": "Actual demand compared with model predictions.",
    "generation": "Generation by fuel and renewable contribution.",
    "predictions": "Live inference results from the Node A stream.",
    "models": "Registry, champion metrics, parameters, and features.",
    "runs": "MLflow experiments and training run history.",
    "data": "Freshness, table coverage, lineage, and service health.",
}

PRESETS = ["7 hari terakhir", "24 jam terakhir", "30 hari terakhir", "Semua data", "Kustom"]
FULL_LIMIT = 100_000

st.set_page_config(
    page_title="Energy Intelligence - Serving Dashboard",
    layout="wide",
    initial_sidebar_state="auto",
)


def _load_css() -> str:
    try:
        return Path(__file__).with_name("styles.css").read_text(encoding="utf-8")
    except OSError:
        return ""


st.markdown(f"<style>{_load_css()}</style>", unsafe_allow_html=True)


def esc(value) -> str:
    return html.escape(str(value))


def fmt(value, digits: int = 1) -> str:
    return data.fmt(value, digits)


def badge(label: str, kind: str = "ok", light: bool = False) -> str:
    classes = "status-tag"
    if kind != "ok":
        classes += f" {kind}"
    if light:
        classes += " light"
    return f'<span class="{classes}"><span class="status-dot"></span>{esc(label)}</span>'


def kpi_card(label: str, value, unit: str = "", tone: str = "primary", note: str = "") -> str:
    return (
        '<div class="kpi-card">'
        f'<div class="kpi-label"><span>{esc(label)}</span><span class="status-dot tone-{tone}"></span></div>'
        f'<div class="kpi-value"><span class="tone-{tone}">{esc(value)}</span>'
        f'<span class="kpi-unit">{esc(unit)}</span></div>'
        f'<div class="kpi-foot"><span class="status-dot tone-{tone}"></span>{esc(note)}</div>'
        "</div>"
    )


def start_panel(title: str, subtitle: str = "", right: str = ""):
    box = st.container(border=True)
    with box:
        sub = f'<p class="ei-panel-sub">{esc(subtitle)}</p>' if subtitle else ""
        st.markdown(
            '<div class="ei-panel-head"><div>'
            f'<h2 class="ei-panel-title">{esc(title)}</h2>{sub}'
            f"</div><div>{right}</div></div>",
            unsafe_allow_html=True,
        )
    return box


def empty(message: str) -> None:
    st.markdown(f'<div class="ei-empty">{esc(message)}</div>', unsafe_allow_html=True)


def fetch_ts(path: str, params: dict | None = None, live: bool = False):
    payload = api.api_get_now(path, params) if live else api.api_get(path, params)
    if api.is_error(payload):
        return pd.DataFrame(), payload["_error"]
    frame = data.as_df(payload)
    if not frame.empty and "ts_utc" not in frame.columns:
        for column in ("target_ts", "event_ts", "predicted_at", "start_time", "bucket"):
            if column in frame.columns:
                frame = frame.copy()
                frame["ts_utc"] = pd.to_datetime(frame[column], utc=True, errors="coerce")
                break
    return data.ts_frame(frame), None


def fetch_ts_full(path: str, params: dict | None = None, live: bool = False):
    return fetch_ts(path, {**(params or {}), "limit": FULL_LIMIT}, live=live)


def fetch_df(path: str, params: dict | None = None, live: bool = False):
    payload = api.api_get_now(path, params) if live else api.api_get(path, params)
    if api.is_error(payload):
        return pd.DataFrame(), payload["_error"]
    return data.as_df(payload), None


def metric(metrics: dict, *names: str):
    for name in names:
        value = metrics.get(name)
        try:
            number = float(value)
        except (TypeError, ValueError):
            continue
        if number == number:
            return number
    return None


def show_table(df: pd.DataFrame, rename: dict | None = None, height: int | None = None) -> None:
    view = df.rename(columns=rename) if rename else df
    st.dataframe(view, use_container_width=True, hide_index=True, height=height)


def section_error(message: str) -> None:
    st.markdown(badge("Data tidak tersedia", "warning"), unsafe_allow_html=True)
    empty(message)


def render_service_health(health: dict, data_health: dict | None = None) -> None:
    data_health = data_health if isinstance(data_health, dict) and not api.is_error(data_health) else {}
    fresh = data_health.get("freshness") or {}
    items = [
        ("Serving API (Node D)", health.get("api_ok"), "Read-only endpoint"),
        ("Postgres serving", health.get("db_ok"), "role serving_ro"),
        ("MLflow tracking (Node C)", health.get("mlflow_ok"), api.MLFLOW_URL),
        ("Demand data (Node B)", fresh.get("demand_latest") is not None, str(fresh.get("demand_latest") or "belum ada")),
        (
            "Prediction stream (Node A)",
            fresh.get("prediction_latest") is not None,
            str(fresh.get("prediction_latest") or "belum ada"),
        ),
    ]
    ok_count = sum(1 for _, ok, _ in items if ok)
    with start_panel(
        "System Health",
        "Source availability and data freshness",
        badge(f"{ok_count}/{len(items)} connected", "ok" if ok_count == len(items) else "warning"),
    ):
        rows = "".join(
            '<div class="ei-health-item">'
            f"<div><div>{esc(name)}</div><div class='ei-panel-sub'>{esc(detail)}</div></div>"
            f"{badge('Connected' if ok else 'Unavailable', 'ok' if ok else 'warning')}"
            "</div>"
            for name, ok, detail in items
        )
        st.markdown(rows, unsafe_allow_html=True)


def render_kpi_cards(cards: list[tuple], columns: int = 3) -> None:
    grid_class = "kpi-grid kpi-grid-4" if columns == 4 else "kpi-grid"
    cards_html = "".join(kpi_card(*card) for card in cards)
    st.markdown(f'<div class="{grid_class}">{cards_html}</div>', unsafe_allow_html=True)


def render_demand_panel(
    params: dict,
    title: str = "Electricity Demand",
    height: int = 300,
    demand_df: pd.DataFrame | None = None,
    demand_error: str | None = None,
) -> pd.DataFrame:
    if demand_df is None:
        df, error = fetch_ts_full("/demand", params)
    else:
        df, error = demand_df, demand_error
    with start_panel(title, "Hourly demand in MW", badge("Serving API")):
        if error:
            section_error(f"Gagal memuat demand: {error}")
            return pd.DataFrame()
        if df.empty:
            empty("Belum ada data demand pada rentang ini.")
            return df
        st.altair_chart(charts.demand_line(df, height=height), use_container_width=True)
    return df


def render_overview(params: dict, zone: str, dims: dict, ml: dict, health: dict) -> None:
    kpi = api.api_get("/kpi/summary", params)
    gen = api.api_get("/generation/summary", params)
    pred_summary = api.api_get("/predictions/summary", params)
    demand_df, demand_error = fetch_ts_full("/demand", params)
    stream_df, stream_error = fetch_ts_full("/forecast/stream", params, live=True)
    data_health = api.api_get("/data/health", {"ba": zone})
    stream_valid = stream_df.dropna(subset=["actual", "predicted"]) if not stream_df.empty else pd.DataFrame()
    latest_value = data.last_observation(demand_df, "demand_mwh") if not demand_df.empty else None
    latest_ts = demand_df["ts_utc"].iloc[-1] if not demand_df.empty else None

    demand = (kpi.get("demand") or {}) if isinstance(kpi, dict) and not api.is_error(kpi) else {}
    generation = (gen or {}) if isinstance(gen, dict) and not api.is_error(gen) else {}
    counts = (pred_summary.get("counts") or {}) if isinstance(pred_summary, dict) and not api.is_error(pred_summary) else {}
    champion_metrics = ml.get("champion_metrics") or {}
    mae = metric(champion_metrics, "mae", "hourly_mae")
    ok_rate = data.safe_div(counts.get("ok"), counts.get("total"))

    render_kpi_cards(
        [
            ("Demand terbaru", fmt(latest_value), "MW", "primary", data.human_ts(latest_ts)),
            ("Rata-rata demand", fmt(demand.get("avg_demand")), "MW", "primary", f"{int(demand.get('n') or 0)} observasi"),
            ("Peak demand", fmt(demand.get("peak_demand")), "MW", "energy", "periode terpilih"),
            ("Renewable share", data.pct(generation.get("renewable_share")), "%", "renewable", "generation mix"),
            ("Champion MAE", fmt(mae), "MW", "energy", f"{api.MODEL_NAME}@{api.MODEL_ALIAS}"),
            ("Stream OK", data.pct(ok_rate), "%", "renewable", f"{int(counts.get('ok') or 0)}/{int(counts.get('total') or 0)} prediksi"),
        ]
    )

    left, right = st.columns([2, 1], gap="medium")
    with left:
        render_demand_panel(params, height=320, demand_df=demand_df, demand_error=demand_error)
    with right:
        fuels = generation.get("fuels") or []
        with start_panel("Generation Mix", "Total MWh by fuel in selected range", badge("Fuel")):
            if not fuels:
                empty("Belum ada data generation_mix pada rentang ini.")
            else:
                st.altair_chart(
                    charts.fuel_donut(pd.DataFrame(fuels), height=320),
                    use_container_width=True,
                )

    left, right = st.columns([1.5, 1])
    with left:
        with start_panel("Forecast vs Actual", "Stream prediction joined with observed demand", badge("Stream")):
            if stream_error:
                section_error(f"Gagal memuat stream: {stream_error}")
            elif stream_df.empty or not stream_df["predicted"].notna().any():
                empty("Belum ada prediksi pada rentang ini.")
            else:
                if stream_valid.empty:
                    st.caption("Prediksi sudah tersedia. Data aktual pada jam target belum masuk.")
                st.altair_chart(charts.actual_predicted_chart(stream_df, height=280), use_container_width=True)
    with right:
        models_df = ml.get("models_df")
        with start_panel("Model Comparison", "Registry MAE by model", badge("MLflow")):
            if ml.get("error"):
                section_error(ml["error"])
            elif not isinstance(models_df, pd.DataFrame) or models_df.empty or models_df["mae"].dropna().empty:
                empty("Belum ada metrik model di registry MLflow.")
            else:
                chart_df = models_df.dropna(subset=["mae"]).copy()
                chart_df["model_rank"] = chart_df.apply(
                    lambda row: "champion"
                    if row["name"] == api.MODEL_NAME and api.MODEL_ALIAS in row["aliases"]
                    else "other",
                    axis=1,
                )
                st.altair_chart(charts.model_metric_bar(chart_df, "mae", height=280), use_container_width=True)

    left, right = st.columns([1.2, 1])
    with left:
        render_service_health(health, data_health)
    with right:
        with start_panel("Pipeline Lineage", "Latest published gold run", badge("Node B")):
            lineage = (data_health or {}).get("lineage_latest") if isinstance(data_health, dict) and not api.is_error(data_health) else None
            if not lineage:
                empty("Belum ada catatan lineage.")
            else:
                st.markdown(
                    '<table class="energy-table"><tbody>'
                    f"<tr><td>Run</td><td>{esc(lineage.get('run_id') or '—')}</td></tr>"
                    f"<tr><td>DAG</td><td>{esc(lineage.get('dag_id') or '—')}</td></tr>"
                    f"<tr><td>Rows</td><td>{fmt(lineage.get('row_count'), 0)}</td></tr>"
                    f"<tr><td>DQ pass</td><td>{esc(lineage.get('dq_pass'))}</td></tr>"
                    f"<tr><td>Published</td><td>{esc(data.human_ts(lineage.get('published_at')))}</td></tr>"
                    "</tbody></table>",
                    unsafe_allow_html=True,
                )


def render_demand(params: dict) -> None:
    df, error = fetch_ts_full("/demand", params)
    profile, profile_error = fetch_df("/demand/profile", params)
    coverage, coverage_error = fetch_df("/demand/coverage", params)
    peaks, peaks_error = fetch_df("/demand/peaks", {**params, "limit": 10})

    if error:
        section_error(f"Gagal memuat demand: {error}")
        return
    if df.empty:
        empty("Belum ada data demand pada rentang ini.")
        return

    render_kpi_cards(
        [
            ("Observasi", fmt(len(df), 0), "baris", "primary", "hourly"),
            ("Rata-rata", fmt(df["demand_mwh"].mean()), "MW", "primary", "periode terpilih"),
            ("Peak", fmt(df["demand_mwh"].max()), "MW", "energy", "nilai maksimum"),
            ("Minimum", fmt(df["demand_mwh"].min()), "MW", "renewable", "nilai minimum"),
            ("Terbaru", fmt(data.last_observation(df, "demand_mwh")), "MW", "primary", data.human_ts(df["ts_utc"].iloc[-1])),
            ("Hari tercakup", fmt(len(coverage), 0) if not coverage.empty else "—", "hari", "primary", "coverage"),
        ]
    )

    with start_panel("Demand Time Series", "Hourly demand in MW", badge("Hourly")):
        st.altair_chart(charts.demand_line(df, height=340), use_container_width=True)

    left, right = st.columns(2)
    with left:
        with start_panel("Hourly Profile", "Average demand by hour, weekday vs weekend", badge("Profile")):
            if profile_error:
                section_error(profile_error)
            elif profile.empty:
                empty("Profil belum tersedia.")
            else:
                st.altair_chart(charts.demand_profile_chart(profile, height=280), use_container_width=True)
    with right:
        with start_panel("Daily Coverage", "Available hours per day (UTC)", badge("Quality")):
            if coverage_error:
                section_error(coverage_error)
            elif coverage.empty:
                empty("Coverage belum tersedia.")
            else:
                st.altair_chart(charts.coverage_chart(coverage, height=280), use_container_width=True)

    left, right = st.columns(2)
    with left:
        with start_panel("Top Peaks", "Highest demand observations", badge("Peak")):
            if peaks_error:
                section_error(peaks_error)
            elif peaks.empty:
                empty("Belum ada peak data.")
            else:
                show_table(
                    peaks,
                    rename={"ts_utc": "Waktu", "demand_mwh": "Demand (MW)"},
                )
    with right:
        gaps = data.gap_table(df)
        with start_panel("Missing Hours", "Gaps inside the selected demand range", badge("Quality")):
            if gaps.empty:
                empty("Tidak ada gap pada data terpilih.")
            else:
                show_table(gaps, rename={"mulai": "Mulai", "selesai": "Selesai", "jam_hilang": "Jam hilang"})


def render_generation(params: dict, dims: dict) -> None:
    bucket_label = st.radio(
        "Agregasi",
        ["Per jam", "Per hari"],
        horizontal=True,
        key="generation_bucket",
    )
    bucket = "hour" if bucket_label == "Per jam" else "day"
    raw, error = fetch_ts_full("/generation-mix", params)
    summary = api.api_get("/generation/summary", params)

    if error:
        section_error(f"Gagal memuat generation mix: {error}")
        return
    if raw.empty:
        empty("Belum ada data generation mix pada rentang ini.")
        return

    fuel_options = sorted(raw["fuel_type"].dropna().unique())
    selected = st.multiselect("Fuel type", fuel_options, default=fuel_options, key="fuel_filter")
    view = raw[raw["fuel_type"].isin(selected)] if selected else raw.iloc[0:0]

    generation = (summary or {}) if isinstance(summary, dict) and not api.is_error(summary) else {}
    view_total = float(view["generation_mwh"].sum()) if not view.empty else 0.0
    renewable_mask = (
        view["is_renewable"].fillna(False).astype(bool)
        if "is_renewable" in view.columns
        else pd.Series(False, index=view.index)
    )
    view_renewable = float(view.loc[renewable_mask, "generation_mwh"].sum()) if not view.empty else 0.0
    view_share = data.safe_div(view_renewable, view_total)
    render_kpi_cards(
        [
            ("Total", fmt(view_total), "MWh", "primary", "fuel terpilih"),
            ("Renewable", fmt(view_renewable), "MWh", "renewable", "fuel terbarukan"),
            ("Renewable share", data.pct(view_share), "%", "renewable", "dari total terpilih"),
            ("Fuel aktif", fmt(len(selected), 0), "fuel", "primary", "filter"),
        ],
        columns=4,
    )

    agg = view.copy()
    agg["bucket"] = agg["ts_utc"].dt.floor("h" if bucket == "hour" else "D")
    agg = agg.groupby(["bucket", "fuel_type"], as_index=False)["generation_mwh"].sum()
    with start_panel("Generation Mix Over Time", "Stacked generation by fuel", badge(bucket_label)):
        if agg.empty:
            empty("Tidak ada fuel yang dipilih.")
        else:
            st.altair_chart(charts.generation_area(agg, height=340), use_container_width=True)

    share = view.copy()
    if not share.empty:
        share["renewable_mwh"] = share["generation_mwh"].where(renewable_mask, 0.0)
        share["bucket"] = share["ts_utc"].dt.floor("h" if bucket == "hour" else "D")
        share = share.groupby("bucket", as_index=False)[["renewable_mwh", "generation_mwh"]].sum()
        share["share_pct"] = share["renewable_mwh"] / share["generation_mwh"].replace(0, pd.NA) * 100

    left, right = st.columns([1, 1.35])
    with left:
        latest_ts = view["ts_utc"].max() if not view.empty else None
        latest = (
            view[view["ts_utc"] == latest_ts].groupby("fuel_type", as_index=False)["generation_mwh"].sum()
            if latest_ts is not None
            else pd.DataFrame()
        )
        with start_panel("Latest Mix", "Latest observation by fuel", badge("Snapshot")):
            if latest.empty:
                empty("Belum ada snapshot terbaru.")
            else:
                st.altair_chart(
                    charts.fuel_donut(latest, value="generation_mwh", height=280),
                    use_container_width=True,
                )
    with right:
        with start_panel("Renewable Share", "Renewable generation share over time", badge("Trend")):
            if share.empty:
                empty("Belum ada data renewable share.")
            else:
                st.altair_chart(charts.renewable_share_chart(share, height=280), use_container_width=True)

    fuels = pd.DataFrame(generation.get("fuels") or []) if generation else pd.DataFrame()
    if not fuels.empty and "fuel_type" in fuels.columns:
        fuels = fuels[fuels["fuel_type"].isin(selected)]
    with start_panel("Fuel Summary", "Aggregate generation by fuel", badge("Table")):
        if fuels.empty:
            empty("Belum ada ringkasan fuel.")
        else:
            show_table(
                fuels,
                rename={
                    "fuel_type": "Fuel",
                    "is_renewable": "Renewable",
                    "total_mwh": "Total MWh",
                    "avg_mwh": "Avg MWh",
                    "rows": "Rows",
                },
            )


def render_forecast(params: dict, dims: dict) -> None:
    horizon_label = st.radio(
        "Periodic forecast horizon",
        ["Daily", "Weekly"],
        horizontal=True,
        key="periodic_horizon",
    )
    horizon = horizon_label.lower()
    periodic_params = {"horizon": horizon, "ba": params["ba"]}
    latest, latest_error = fetch_df("/forecast/periodic/latest", periodic_params)
    history, history_error = fetch_df(
        "/forecast/periodic",
        {**periodic_params, "limit": 30 if horizon == "daily" else 16},
    )

    for frame in (latest, history):
        if frame.empty:
            continue
        for column in ("predicted_average_mw", "predicted_total_mwh", "predicted_peak_mw"):
            if column in frame.columns:
                frame[column] = pd.to_numeric(frame[column], errors="coerce")
        for column in ("period_start_wib", "period_end_wib", "generated_at"):
            if column in frame.columns:
                frame[column] = pd.to_datetime(frame[column], utc=True, errors="coerce")

    if not history.empty and "period_start_wib" in history.columns:
        history = history.dropna(subset=["period_start_wib"]).sort_values("period_start_wib")
    latest_row = latest.iloc[0] if not latest.empty else None
    if latest_row is None and not history.empty:
        latest_row = history.iloc[-1]

    if latest_row is None:
        with start_panel(
            f"{horizon_label} Forecast",
            "Periodic demand outlook",
            badge("Unavailable", "warning"),
        ):
            if latest_error or history_error:
                section_error("Periodic forecast belum tersedia dari Serving API.")
            else:
                empty(f"Belum ada periodic forecast {horizon} untuk {params['ba']}.")
    else:
        status = str(latest_row.get("status") or "unknown")
        generated = latest_row.get("generated_at")
        generated_note = (
            generated.tz_convert("Asia/Jakarta").strftime("%d %b %Y %H:%M WIB")
            if isinstance(generated, pd.Timestamp) and not pd.isna(generated)
            else "Waktu generate tidak tersedia"
        )
        render_kpi_cards(
            [
                ("Forecast average", fmt(latest_row.get("predicted_average_mw")), "MW", "primary", horizon_label),
                ("Forecast total", fmt(latest_row.get("predicted_total_mwh")), "MWh", "renewable", horizon_label),
                ("Forecast peak", fmt(latest_row.get("predicted_peak_mw")), "MW", "energy", horizon_label),
            ]
        )

        start_value = latest_row.get("period_start_wib")
        end_value = latest_row.get("period_end_wib")
        period_start = (
            start_value.tz_convert("Asia/Jakarta").strftime("%d %b %Y %H:%M WIB")
            if isinstance(start_value, pd.Timestamp) and not pd.isna(start_value)
            else "—"
        )
        period_end = (
            end_value.tz_convert("Asia/Jakarta").strftime("%d %b %Y %H:%M WIB")
            if isinstance(end_value, pd.Timestamp) and not pd.isna(end_value)
            else "—"
        )
        model_rows = pd.DataFrame(
            [
                {
                    "Metric": "Average / total",
                    "Model": latest_row.get("avg_model_name") or "—",
                    "Version": latest_row.get("avg_model_version") or "—",
                },
                {
                    "Metric": "Peak",
                    "Model": latest_row.get("peak_model_name") or "—",
                    "Version": latest_row.get("peak_model_version") or "—",
                },
            ]
        )
        with start_panel(
            "Forecast Period & Models",
            f"{period_start} sampai {period_end} · generated {generated_note}",
            badge(status.title(), data.status_kind(status)),
        ):
            show_table(model_rows)
            if latest_error:
                st.caption("Latest endpoint tidak tersedia; menampilkan baris historis terbaru.")

    with start_panel(
        f"{horizon_label} Forecast History",
        f"Average and peak demand for {params['ba']}",
        badge("Periodic"),
    ):
        if history_error:
            section_error("Riwayat periodic forecast belum tersedia dari Serving API.")
        elif history.empty:
            empty(f"Belum ada riwayat periodic forecast {horizon} untuk {params['ba']}.")
        else:
            chart_history = history.copy()
            starts_wib = chart_history["period_start_wib"].dt.tz_convert("Asia/Jakarta")
            ends_wib = chart_history["period_end_wib"].dt.tz_convert("Asia/Jakarta")
            label_format = "%d %b" if horizon == "daily" else "%d %b %Y"
            chart_history["period_label"] = starts_wib.dt.strftime(label_format)
            chart_history["period_end_label"] = ends_wib.dt.strftime("%d %b %Y %H:%M")
            st.altair_chart(charts.periodic_forecast_chart(chart_history), use_container_width=True)

    st.markdown("---")
    source = st.radio(
        "Sumber data",
        ["Test historis", "Stream inference"],
        horizontal=True,
        key="forecast_source",
    )
    is_test = source == "Test historis"
    model_options = sorted(
        str(row["model"]) for row in dims.get("models", [])
        if row.get("source") == ("batch" if is_test else "stream")
        and row.get("model") and (not is_test or str(row["model"]).endswith(" (test)"))
    )
    if is_test and not model_options:
        empty("Belum ada hasil evaluasi test yang dipublikasikan.")
        return
    if not is_test:
        model_options = ["Semua", *model_options]
    model_choice = st.selectbox("Model version", model_options,
                                key="forecast_test_model" if is_test else "forecast_live_model")
    model_param = None if model_choice == "Semua" else model_choice

    if source == "Stream inference":
        df, error = fetch_ts_full(
            "/forecast/stream",
            {**params, "model_version": model_param},
        )
        ts_column = "target_ts"
    else:
        st.caption("Menampilkan periode test model yang dipilih, terpisah dari filter tanggal live.")
        df, error = fetch_ts_full(
            "/forecast-accuracy",
            {"ba": params["ba"], "model_version": model_param},
        )
        ts_column = "ts_utc"

    if error:
        section_error(f"Gagal memuat forecast: {error}")
        return

    if not df.empty and ts_column in df.columns:
        df = df.copy()
        df["ts_utc"] = pd.to_datetime(df[ts_column], utc=True, errors="coerce")
        df = df.dropna(subset=["ts_utc"]).sort_values("ts_utc")

    valid = df.dropna(subset=["actual", "predicted"]) if not df.empty else pd.DataFrame()
    if valid.empty:
        with start_panel("Forecast vs Actual", "Prediction and observed demand", badge(source)):
            if df.empty:
                if source == "Stream inference":
                    empty("Belum ada prediksi pada rentang/filter ini.")
                else:
                    empty("Belum ada hasil test untuk model dan zona ini.")
            else:
                empty("Prediksi sudah ada, tetapi actual untuk target_ts belum tersedia.")
    else:
        if is_test:
            st.caption(f"Periode test (UTC): {valid['ts_utc'].min():%d %b %Y %H:%M} sampai {valid['ts_utc'].max():%d %b %Y %H:%M}")
        errors = (valid["predicted"] - valid["actual"]).abs()
        mae = errors.mean()
        rmse = ((valid["predicted"] - valid["actual"]) ** 2).mean() ** 0.5
        denominator = valid["actual"].abs().replace(0, float("nan"))
        mape = (errors / denominator).mean() * 100
        smape_denominator = (valid["actual"].abs() + valid["predicted"].abs()).replace(0, float("nan"))
        smape = (2 * errors / smape_denominator).mean() * 100
        render_kpi_cards(
            [
                ("MAE", fmt(mae), "MW", "primary", f"n={len(valid)}"),
                ("RMSE", fmt(rmse), "MW", "energy", "root mean squared error"),
                ("MAPE", fmt(mape, 2), "%", "renewable", "mean absolute percentage error"),
                ("SMAPE", fmt(smape, 2), "%", "primary", "symmetric MAPE"),
            ],
            columns=4,
        )
        left, right = st.columns([1.4, 1])
        with left:
            with start_panel("Actual vs Predicted", "Observed demand and model output", badge(source)):
                st.altair_chart(charts.actual_predicted_chart(valid, height=340), use_container_width=True)
        with right:
            with start_panel("Prediction Scatter", "Points close to the diagonal are accurate", badge("Quality")):
                st.altair_chart(charts.scatter_actual_predicted(valid, height=340), use_container_width=True)

    if not is_test:
        return
    summary, summary_error = fetch_df("/forecast/summary", {"ba": params["ba"], "model_version": model_param})
    with start_panel("Test Accuracy Summary", "Metrics for the selected test period", badge("Test")):
        if summary_error:
            section_error(summary_error)
        elif summary.empty:
            empty("forecast_accuracy belum terisi. Sumber online tetap tersedia lewat Stream inference.")
        else:
            show_table(
                summary,
                rename={
                    "model_version": "Model",
                    "n": "N",
                    "mae": "MAE",
                    "rmse": "RMSE",
                    "mape": "MAPE",
                    "smape": "SMAPE",
                    "min_ts": "Mulai",
                    "max_ts": "Selesai",
                },
            )


def _predictions_body(params: dict, zone: str, status: str, model_param: str | None) -> None:
    filter_params = {**params, "status": status, "model_version": model_param}
    stream, stream_error = fetch_ts_full("/forecast/stream", filter_params, live=True)
    predictions, pred_error = fetch_ts_full("/predictions", filter_params, live=True)
    summary_payload = api.api_get_now("/predictions/summary", {**params, "model_version": model_param})
    summary = summary_payload if isinstance(summary_payload, dict) and not api.is_error(summary_payload) else {}
    counts = summary.get("counts") or {}
    statuses = summary.get("statuses") or []
    stream_valid = stream.dropna(subset=["actual", "predicted"]) if not stream.empty else pd.DataFrame()
    if not predictions.empty:
        predictions = predictions.copy()
        for column in ("predicted_at", "event_ts", "target_ts", "updated_at"):
            if column in predictions.columns:
                predictions[column] = pd.to_datetime(predictions[column], utc=True, errors="coerce")

    render_kpi_cards(
        [
            ("Total prediksi", fmt(counts.get("total"), 0), "baris", "primary", data.human_ts(counts.get("latest"))),
            ("OK", fmt(counts.get("ok"), 0), "baris", "renewable", "model champion"),
            ("Fallback", fmt(counts.get("fallback"), 0), "baris", "energy", "naive persistence"),
            ("Error", fmt(counts.get("error"), 0), "baris", "danger", "gagal prediksi"),
            ("Latency p50", fmt(counts.get("latency_p50")), "ms", "primary", "median"),
            ("Latency p95", fmt(counts.get("latency_p95")), "ms", "energy", "persentil 95"),
        ]
    )

    left, right = st.columns([1.55, 1])
    with left:
        with start_panel("Stream Actual vs Predicted", "Stream predictions joined with demand", badge("Live")):
            if stream_error:
                section_error(stream_error)
            elif stream.empty:
                empty("Belum ada stream prediction pada filter ini.")
            elif stream_valid.empty:
                empty("Prediksi sudah ada, tetapi actual untuk target_ts belum tersedia.")
            else:
                st.altair_chart(charts.actual_predicted_chart(stream_valid, height=310), use_container_width=True)
    with right:
        with start_panel("Status Distribution", "Inference status counts across all statuses", badge("Quality")):
            if not statuses:
                empty("Belum ada status stream.")
            else:
                st.altair_chart(charts.status_bar(pd.DataFrame(statuses), height=310), use_container_width=True)

    left, right = st.columns([1, 1])
    with left:
        with start_panel("Latency Timeline", "Per-request inference latency", badge("Performance")):
            if predictions.empty:
                empty("Belum ada latency data.")
            else:
                st.altair_chart(charts.latency_scatter(predictions, height=280), use_container_width=True)
    with right:
        with start_panel("Latest Predictions", "Newest stream rows", badge("Table")):
            if pred_error:
                section_error(pred_error)
            elif predictions.empty:
                empty("Belum ada prediksi pada filter ini.")
            else:
                display = predictions.drop(columns=["updated_at", "ts_utc"], errors="ignore").copy()
                display["weather_input"] = display["model_version"].eq(
                    "demand_hourly_weather_forecaster@champion_weather"
                ).map({True: "Suhu 24 jam lalu", False: "Tidak"})
                show_table(
                    display,
                    rename={
                        "input_record_id": "Event",
                        "model_version": "Model",
                        "weather_input": "Cuaca",
                        "predicted_at": "Predicted at",
                        "event_ts": "Event time",
                        "target_ts": "Target time",
                        "input_value": "Input MW",
                        "value": "Predicted MW",
                        "status": "Status",
                        "latency_ms": "Latency ms",
                        "error_message": "Catatan",
                    },
                    height=280,
                )


@st.fragment(run_every="15s")
def _predictions_live(params: dict, zone: str, status: str, model_param: str | None) -> None:
    _predictions_body(params, zone, status, model_param)


def render_predictions(params: dict, zone: str, dims: dict) -> None:
    status_label = st.selectbox("Status", ["Semua", "ok", "fallback", "error"], key="pred_status")
    model_options = ["Semua"] + sorted(
        {str(row.get("model")) for row in dims.get("models", []) if row.get("model")}
    )
    if st.session_state.get("pred_model") not in model_options:
        st.session_state["pred_model"] = "Semua"
    model_choice = st.selectbox("Model version", model_options, key="pred_model")
    auto = st.toggle("Auto-refresh setiap 15 detik", value=False, key="pred_auto")
    status = None if status_label == "Semua" else status_label
    model_param = None if model_choice == "Semua" else model_choice
    if auto:
        _predictions_live(params, zone, status, model_param)
    else:
        _predictions_body(params, zone, status, model_param)


def render_models(ml: dict) -> None:
    models_df = ml.get("models_df")
    if ml.get("error"):
        section_error(ml["error"])
        return
    if not isinstance(models_df, pd.DataFrame) or models_df.empty:
        empty("Belum ada model di registry MLflow.")
        return

    view = models_df.copy()
    view["model_rank"] = view.apply(
        lambda row: "champion"
        if row["name"] == api.MODEL_NAME and api.MODEL_ALIAS in row["aliases"]
        else "other",
        axis=1,
    )
    chart_df = view.dropna(subset=["mae"]).copy()
    left, right = st.columns([1, 1])
    with left:
        with start_panel("Registry", "Registered models and champion aliases", badge("MLflow")):
            display = view[
                [
                    "name",
                    "version",
                    "aliases_label",
                    "status",
                    "mae",
                    "mape",
                    "run_id_short",
                    "model",
                ]
            ].copy()
            show_table(
                display,
                rename={
                    "name": "Model",
                    "version": "Version",
                    "aliases_label": "Alias",
                    "status": "Status",
                    "mae": "MAE",
                    "mape": "MAPE",
                    "run_id_short": "Run",
                    "model": "Estimator",
                },
                height=280,
            )
    with right:
        with start_panel("MAE Comparison", "Lower is better", badge("Champion")):
            if chart_df.empty:
                empty("Belum ada metrik MAE.")
            else:
                st.altair_chart(charts.model_metric_bar(chart_df, "mae", height=280), use_container_width=True)

    champion = ml.get("champion")
    metrics = ml.get("champion_metrics") or {}
    params = ml.get("champion_params") or {}
    tags = ml.get("champion_tags") or {}
    features = ml.get("champion_features") or []
    with start_panel(
        "Champion Model",
        "Active hourly model used by the inference API",
        badge(f"v{champion.get('version')}" if champion else "No champion", "ok" if champion else "warning"),
    ):
        if not champion:
            empty(f"Model {api.MODEL_NAME}@{api.MODEL_ALIAS} belum ada di registry.")
        else:
            render_kpi_cards(
                [
                    ("MAE", fmt(metric(metrics, "mae", "hourly_mae")), "MW", "primary", "champion"),
                    ("RMSE", fmt(metric(metrics, "rmse", "hourly_rmse")), "MW", "energy", "champion"),
                    ("MAPE", fmt(metric(metrics, "mape", "hourly_mape"), 2), "%", "renewable", "champion"),
                    ("SMAPE", fmt(metric(metrics, "smape", "hourly_smape"), 2), "%", "primary", "champion"),
                ],
                columns=4,
            )
            rows = [
                ("MAE", metric(metrics, "mae", "hourly_mae"), metric(metrics, "baseline_mae", "hourly_baseline_mae"), metric(metrics, "persistence_mae", "hourly_persistence_mae")),
                ("MAPE", metric(metrics, "mape", "hourly_mape"), metric(metrics, "baseline_mape", "hourly_baseline_mape"), metric(metrics, "persistence_mape", "hourly_persistence_mape")),
                ("RMSE", metric(metrics, "rmse", "hourly_rmse"), metric(metrics, "baseline_rmse", "hourly_baseline_rmse"), None),
            ]
            body = "".join(
                f"<tr><td>{esc(label)}</td><td class='tone-primary'>{fmt(champ, 2)}</td>"
                f"<td>{fmt(base, 2)}</td><td>{fmt(persist, 2)}</td></tr>"
                for label, champ, base, persist in rows
            )
            st.markdown(
                '<table class="energy-table"><thead><tr><th>Metric</th><th>Champion</th>'
                f"<th>Seasonal baseline</th><th>Persistence</th></tr></thead><tbody>{body}</tbody></table>",
                unsafe_allow_html=True,
            )
            st.caption(
                f"{esc(api.MODEL_NAME)}@{esc(api.MODEL_ALIAS)} · versi {esc(champion.get('version'))} · "
                f"run `{esc(champion.get('run_id_short'))}` · {esc(champion.get('run_name'))}"
            )
            left, right = st.columns(2)
            with left:
                st.write("Parameters")
                if params:
                    show_table(pd.DataFrame([params]))
                else:
                    empty("Tidak ada parameter.")
            with right:
                st.write("Tags")
                tag_keys = ("dataset_version", "git_commit", "data_source", "row_count", "target_mode")
                tag_value = {key: tags.get(key, params.get(key, "")) for key in tag_keys}
                show_table(pd.DataFrame([tag_value]))
            if features:
                chips = "".join(f'<span class="ei-chip">{esc(feature)}</span>' for feature in features)
                st.markdown(f'<div class="ei-chip-row">{chips}</div>', unsafe_allow_html=True)

    feature_importance = ml.get("feature_importance")
    with start_panel("Feature Importance", "Artifact from the champion run", badge("Artifact")):
        if not isinstance(feature_importance, pd.DataFrame) or feature_importance.empty:
            empty("Feature importance belum tersedia untuk model hourly ini.")
        else:
            fi = feature_importance.iloc[:, :2].copy()
            fi.columns = ["feature", "importance"]
            fi["importance"] = pd.to_numeric(fi["importance"], errors="coerce")
            fi = fi.dropna().sort_values("importance", ascending=False).head(15)
            st.altair_chart(charts.feature_importance_chart(fi, height=max(240, 24 * len(fi))), use_container_width=True)


def render_runs(ml: dict) -> None:
    runs = ml.get("runs")
    if ml.get("runs_error"):
        section_error(f"Gagal memuat runs MLflow: {ml['runs_error']}")
        return
    if not isinstance(runs, pd.DataFrame) or runs.empty:
        empty("Belum ada run pada experiment MLflow.")
        return

    experiments = ["Semua"] + sorted(str(item) for item in runs["experiment"].dropna().unique())
    if st.session_state.get("runs_experiment") not in experiments:
        st.session_state["runs_experiment"] = "Semua"
    metric_columns = [column for column in runs.columns if column.startswith("m_")]
    default_metric = "m_mae" if "m_mae" in metric_columns else (metric_columns[0] if metric_columns else None)
    if default_metric is None:
        empty("Tidak ada metrik pada run MLflow.")
        return
    if st.session_state.get("runs_metric") not in metric_columns:
        st.session_state["runs_metric"] = default_metric

    left, right, third = st.columns([1, 1, 1.2])
    with left:
        experiment = st.selectbox("Experiment", experiments, key="runs_experiment")
    with right:
        metric_col = st.selectbox(
            "Metric",
            metric_columns,
            key="runs_metric",
            format_func=lambda value: value.replace("m_", "").upper(),
        )
    with third:
        query = st.text_input("Cari run", placeholder="Nama atau run id", key="runs_search")

    view = runs
    if experiment != "Semua":
        view = view[view["experiment"] == experiment]
    if query:
        mask = view["run_name"].astype(str).str.contains(query, case=False, na=False) | view[
            "run_id"
        ].astype(str).str.contains(query, case=False, na=False)
        view = view[mask]
    view = view.sort_values("start_time", ascending=False)

    display = view[
        ["run_id_short", "run_name", "experiment", "status", "start_time", metric_col, "target_mode"]
    ].copy()
    show_table(
        display,
        rename={
            "run_id_short": "Run",
            "run_name": "Nama",
            "experiment": "Experiment",
            "status": "Status",
            "start_time": "Waktu",
            metric_col: metric_col.replace("m_", "").upper(),
            "target_mode": "Target mode",
        },
        height=300,
    )
    st.caption(f"{len(view)} run ditampilkan")

    trend = view.dropna(subset=[metric_col, "start_time"]).copy()
    with start_panel("Metric Trend", f"{metric_col.replace('m_', '').upper()} across runs", badge("MLflow")):
        if trend.empty:
            empty("Metrik tidak tersedia pada run terfilter.")
        else:
            st.altair_chart(charts.runs_trend(trend, metric_col, height=300), use_container_width=True)


def render_data(health: dict, zone: str) -> None:
    payload = api.api_get("/data/health", {"ba": zone})
    if api.is_error(payload):
        section_error(f"Gagal memuat data health: {payload['_error']}")
        return
    fresh = payload.get("freshness") or {}
    tables = payload.get("tables") or []
    lineage = payload.get("lineage_latest")
    catalog_rows = payload.get("catalog_rows", 0)

    render_kpi_cards(
        [
            ("Demand latest", data.human_ts(fresh.get("demand_latest")), "UTC", "primary", "serving.demand_hourly"),
            ("Prediction latest", data.human_ts(fresh.get("prediction_latest")), "UTC", "energy", "stream.fact_prediction"),
            ("Demand lag", fmt(data.safe_div(fresh.get("demand_lag_seconds"), 3600)), "jam", "primary", "terhadap sekarang"),
            ("Stream lag", fmt(data.safe_div(fresh.get("prediction_lag_seconds"), 60)), "menit", "energy", "terhadap sekarang"),
            ("Catalog", fmt(catalog_rows, 0), "entri", "primary", "meta.catalog"),
            ("Lineage", fmt(lineage.get("row_count"), 0) if lineage else "—", "baris", "renewable", "publish terakhir"),
        ]
    )

    left, right = st.columns(2)
    with left:
        with start_panel("Table Coverage", "Row counts and time bounds", badge("Metadata")):
            if not tables:
                empty("Metadata tabel belum tersedia.")
            else:
                show_table(
                    pd.DataFrame(tables),
                    rename={"table": "Table", "rows": "Rows", "min_ts": "Min", "max_ts": "Max"},
                )
    with right:
        with start_panel("Lineage", "Latest gold publication", badge("Node B")):
            if not lineage:
                empty("Belum ada lineage.")
            else:
                show_table(
                    pd.DataFrame([lineage]),
                    rename={
                        "source": "Source",
                        "target": "Target",
                        "dag_id": "DAG",
                        "run_id": "Run",
                        "row_count": "Rows",
                        "dq_pass": "DQ pass",
                        "published_at": "Published",
                    },
                )

    coverage, coverage_error = fetch_df("/demand/coverage", {"ba": zone})
    with start_panel("Data Coverage", "Hourly availability per day", badge("Quality")):
        if coverage_error:
            section_error(coverage_error)
        elif coverage.empty:
            empty("Coverage belum tersedia.")
        else:
            st.altair_chart(charts.coverage_chart(coverage, height=280), use_container_width=True)

    with start_panel("Catalog", "Data catalog entries", badge("Metadata")):
        catalog = api.api_get("/catalog")
        if api.is_error(catalog):
            section_error(catalog["_error"])
        elif not catalog:
            empty("meta.catalog masih kosong. Isi katalog untuk dokumentasi dataset.")
        else:
            show_table(pd.DataFrame(catalog))

    render_service_health(health, payload)


@st.fragment(run_every="15s")
def render_observations(source: str, location: str) -> None:
    st.caption("50 observasi terbaru dalam 7 tanggal UTC terakhir. Diperbarui setiap 15 detik.")
    rows = api.api_get_now("/observations", {"source": source, "location": location, "limit": 50})
    if not isinstance(rows, list):
        st.warning("Data Bronze tidak dapat dibaca. Periksa status penyimpanan dan Serving API.")
        return
    if not rows:
        st.info("Belum ada observasi terbaru untuk pilihan ini.")
        return
    labels = {"observed_at": "Waktu observasi (UTC)", "total_load_mw": "Beban (MW)"}
    if source == "weather":
        labels = {"observed_at": labels["observed_at"], "temperature_2m": "Suhu (°C)",
                  "relative_humidity_2m": "Kelembapan (%)", "precipitation": "Presipitasi (mm)"}
    frame = pd.DataFrame(rows).reindex(columns=list(labels))
    frame["observed_at"] = pd.to_datetime(frame["observed_at"], format="ISO8601", utc=True).dt.strftime("%Y-%m-%d %H:%M:%S")
    st.dataframe(frame.rename(columns=labels), hide_index=True, use_container_width=True)


def _reset_filters() -> None:
    for key in (
        "zone_filter",
        "range_preset",
        "start_date_filter",
        "end_date_filter",
        "generation_bucket",
        "fuel_filter",
        "forecast_source",
        "forecast_model",
        "periodic_horizon",
        "pred_status",
        "pred_model",
        "pred_auto",
        "runs_experiment",
        "runs_metric",
        "runs_search",
    ):
        st.session_state.pop(key, None)


dimensions = api.api_get("/dimensions")
dimensions = dimensions if isinstance(dimensions, dict) and not api.is_error(dimensions) else {}
min_ts, max_ts = data.end_of_data_bounds(dimensions.get("demand_range"))
if max_ts is None:
    max_ts = datetime.now(timezone.utc)
if min_ts is None:
    min_ts = max_ts - timedelta(days=30)


with st.sidebar:
    st.markdown(
        '<div class="ei-brand">'
        '<div class="ei-brand-mark">EI</div>'
        '<div><div class="ei-brand-title">Energy<span> Intelligence</span></div>'
        '<div class="ei-brand-sub">Monitoring & forecasting</div></div>'
        "</div>",
        unsafe_allow_html=True,
    )
    st.markdown('<div class="ei-side-section">Workspace</div>', unsafe_allow_html=True)
    view_label = st.radio("Navigation", list(VIEWS.keys()), label_visibility="collapsed")
    view = VIEWS[view_label]

    st.markdown('<div class="ei-side-section">Filters</div>', unsafe_allow_html=True)
    zones = [str(item.get("ba")) for item in dimensions.get("zones", []) if item.get("ba")] or ["ID"]
    if st.session_state.get("zone_filter") not in zones:
        st.session_state["zone_filter"] = zones[0]
    zone = st.selectbox("Zona / Balancing Authority", zones, key="zone_filter")
    preset = "7 hari terakhir" if view == "observations" else st.selectbox("Rentang data", PRESETS, key="range_preset")

    if preset == "Kustom":
        default_end = max_ts.date()
        default_start = max(min_ts.date(), default_end - timedelta(days=6))
        if "start_date_filter" not in st.session_state:
            st.session_state["start_date_filter"] = default_start
        if "end_date_filter" not in st.session_state:
            st.session_state["end_date_filter"] = default_end
        start_date = st.date_input(
            "Mulai",
            min_value=min_ts.date(),
            max_value=max_ts.date(),
            key="start_date_filter",
        )
        end_date = st.date_input(
            "Selesai",
            min_value=min_ts.date(),
            max_value=max_ts.date(),
            key="end_date_filter",
        )
        start_ts, end_ts = data.day_bounds(start_date, end_date)
        start_ts = max(start_ts, min_ts)
        end_ts = min(end_ts, max_ts)
    else:
        end_ts = max_ts
        if preset == "24 jam terakhir":
            start_ts = max_ts - timedelta(hours=24)
        elif preset == "7 hari terakhir":
            start_ts = max_ts - timedelta(days=7)
        elif preset == "30 hari terakhir":
            start_ts = max_ts - timedelta(days=30)
        else:
            start_ts = min_ts
        start_ts = max(start_ts, min_ts)
        start_date = start_ts.date()
        end_date = end_ts.date()
        if view != "observations":
            st.caption(f"{data.human_ts(start_ts)} → {data.human_ts(end_ts)}")

    st.button("Reset filter", on_click=_reset_filters)

    health = api.service_health()
    st.markdown(
        '<div class="ei-side-status">'
        '<div class="ei-side-section">System status</div>'
        '<div class="ei-health-item"><span>Serving API</span>'
        f"{badge('Online' if health['api_ok'] else 'Offline', 'ok' if health['api_ok'] else 'warning')}</div>"
        '<div class="ei-health-item"><span>MLflow (C)</span>'
        f"{badge('Online' if health['mlflow_ok'] else 'Offline', 'ok' if health['mlflow_ok'] else 'warning')}</div>"
        "</div>",
        unsafe_allow_html=True,
    )


if start_ts > end_ts:
    st.error("Tanggal mulai tidak boleh melebihi tanggal selesai.")
    st.stop()

range_params = {"ba": zone, "start": data.to_iso(start_ts), "end": data.to_iso(end_ts)}
mlflow_data = api.load_mlflow_data() if view in {"overview", "models", "runs"} else {}

now_utc = datetime.now(timezone.utc).strftime("%d %b %Y %H:%M UTC")
st.markdown(
    '<div class="ei-header"><div>'
    f"<h1>{esc(TITLES[view])}</h1>"
    f"<p>{esc(SUBTITLES[view])}</p>"
    '</div><div class="ei-header-meta">'
    f"<span>{now_utc}</span>"
    f"{badge('API connected' if health['api_ok'] else 'API unavailable', 'ok' if health['api_ok'] else 'warning', light=True)}"
    "</div></div>",
    unsafe_allow_html=True,
)
if view != "observations":
    st.markdown(
        '<div class="ei-filterbar">'
        f"<span>Zone <b>{esc(zone)}</b></span>"
        f'<span class="ei-muted">{esc(start_date.isoformat())} → {esc(end_date.isoformat())} · UTC</span>'
        f"<span class='ei-muted'>Data max {esc(data.human_ts(max_ts))}</span>"
        "</div>",
        unsafe_allow_html=True,
    )

if view == "overview":
    render_overview(range_params, zone, dimensions, mlflow_data, health)
elif view == "demand":
    render_demand(range_params)
elif view == "observations":
    source_label = st.radio("Sumber observasi", ["Beban listrik", "Cuaca"], horizontal=True, key="bronze_source")
    source = "weather" if source_label == "Cuaca" else "demand"
    location = zone
    if source == "weather":
        try:
            cities = json.loads((Path(__file__).resolve().parents[1] / "config" / "weather_cities.json").read_text(encoding="utf-8"))
        except (OSError, ValueError):
            cities = {"jakarta": {"name": "Jakarta"}}
        location = st.selectbox("Kota", list(cities), format_func=lambda city: cities[city]["name"])
    render_observations(source, location)
elif view == "forecast":
    render_forecast(range_params, dimensions)
elif view == "generation":
    render_generation(range_params, dimensions)
elif view == "predictions":
    render_predictions(range_params, zone, dimensions)
elif view == "models":
    render_models(mlflow_data)
elif view == "runs":
    render_runs(mlflow_data)
elif view == "data":
    render_data(health, zone)

st.markdown(
    '<div class="ei-filterbar" style="margin-top:1.2rem">'
    "<span>Energy Intelligence / Serving dashboard</span>"
    '<span class="ei-muted">Source-driven monitoring</span>'
    "</div>",
    unsafe_allow_html=True,
)
