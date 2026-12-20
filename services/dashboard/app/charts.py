from __future__ import annotations

import altair as alt
import pandas as pd

BLUE = "#2563eb"
BLUE_DARK = "#1e3a8a"
SKY = "#38bdf8"
NAVY = "#0f2a5f"
ORANGE = "#f59e0b"
GREEN = "#10b981"
RED = "#ef4444"
MUTED = "#64748b"
GRID = "#e2e8f0"

FUEL_COLORS = {
    "BIOMASS": "#16a34a",
    "COAL": "#334155",
    "GAS": "#f97316",
    "GEOTHERMAL": "#dc2626",
    "HYDRO": "#0284c7",
    "OIL": "#92400e",
    "SOLAR": "#eab308",
    "WIND": "#14b8a6",
}

FUEL_DOMAIN = ["BIOMASS", "COAL", "GAS", "GEOTHERMAL", "HYDRO", "OIL", "SOLAR", "WIND"]


def _style(chart: alt.Chart, height: int = 300) -> alt.Chart:
    return (
        chart.properties(height=height)
        .configure_axis(
            labelColor=MUTED,
            titleColor=MUTED,
            gridColor=GRID,
            domainColor=GRID,
            tickColor=GRID,
            labelFontSize=10,
            titleFontSize=11,
            labelOverlap="greedy",
            labelLimit=140,
        )
        .configure_legend(labelColor=MUTED, titleColor=MUTED, labelFontSize=10, titleFontSize=10)
        .configure_view(stroke=None)
    )


def demand_line(df: pd.DataFrame, height: int = 300) -> alt.Chart:
    base = alt.Chart(df).encode(
        x=alt.X("ts_utc:T", title=None, axis=alt.Axis(format="%d %b", labelAngle=0)),
        y=alt.Y("demand_mwh:Q", title="MW", scale=alt.Scale(zero=False)),
    )
    area = base.mark_area(color=BLUE, opacity=0.12)
    line = base.mark_line(color=BLUE, strokeWidth=2.2).encode(
        tooltip=[
            alt.Tooltip("ts_utc:T", title="Waktu", format="%Y-%m-%d %H:%M"),
            alt.Tooltip("demand_mwh:Q", title="Demand (MW)", format=",.1f"),
        ]
    )
    return _style((area + line).interactive(), height=height)


def demand_profile_chart(df: pd.DataFrame, height: int = 260) -> alt.Chart:
    chart = alt.Chart(df).mark_line(point=True, strokeWidth=2).encode(
        x=alt.X("hour:Q", title="Jam (UTC)", axis=alt.Axis(values=list(range(0, 24, 3)))),
        y=alt.Y("avg_demand:Q", title="MW", scale=alt.Scale(zero=False)),
        color=alt.Color(
            "day_type:N",
            title=None,
            scale=alt.Scale(domain=["weekday", "weekend"], range=[BLUE, ORANGE]),
        ),
        tooltip=[
            alt.Tooltip("hour:Q", title="Jam"),
            alt.Tooltip("day_type:N", title="Hari"),
            alt.Tooltip("avg_demand:Q", title="Rata-rata MW", format=",.1f"),
        ],
    )
    return _style(chart, height=height)


def coverage_chart(df: pd.DataFrame, height: int = 220) -> alt.Chart:
    chart = alt.Chart(df).mark_bar(cornerRadiusTopLeft=3, cornerRadiusTopRight=3).encode(
        x=alt.X("date:T", title=None, axis=alt.Axis(format="%d %b", labelAngle=0)),
        y=alt.Y("rows:Q", title="Jam tersedia", scale=alt.Scale(domain=[0, 24])),
        color=alt.condition(
            alt.datum.missing_hours > 0,
            alt.value(ORANGE),
            alt.value(BLUE),
        ),
        tooltip=[
            alt.Tooltip("date:T", title="Tanggal", format="%Y-%m-%d"),
            alt.Tooltip("rows:Q", title="Jam tersedia"),
            alt.Tooltip("missing_hours:Q", title="Jam hilang"),
        ],
    )
    return _style(chart, height=height)


def generation_area(df: pd.DataFrame, height: int = 320) -> alt.Chart:
    chart = alt.Chart(df).mark_area(opacity=0.9, line=True, strokeWidth=0.8).encode(
        x=alt.X("bucket:T", title=None, axis=alt.Axis(format="%d %b %H:%M", labelAngle=0)),
        y=alt.Y("generation_mwh:Q", title="MWh", stack="zero"),
        color=alt.Color(
            "fuel_type:N",
            title=None,
            scale=alt.Scale(domain=FUEL_DOMAIN, range=[FUEL_COLORS[f] for f in FUEL_DOMAIN]),
        ),
        tooltip=[
            alt.Tooltip("bucket:T", title="Waktu", format="%Y-%m-%d %H:%M"),
            alt.Tooltip("fuel_type:N", title="Fuel"),
            alt.Tooltip("generation_mwh:Q", title="MWh", format=",.1f"),
        ],
    )
    return _style(chart, height=height)


def fuel_donut(df: pd.DataFrame, label: str = "fuel_type", value: str = "total_mwh", height: int = 260) -> alt.Chart:
    chart = alt.Chart(df).mark_arc(innerRadius=54, outerRadius=92, stroke="#ffffff", strokeWidth=2).encode(
        theta=alt.Theta(f"{value}:Q", stack=True),
        color=alt.Color(
            f"{label}:N",
            title=None,
            scale=alt.Scale(domain=FUEL_DOMAIN, range=[FUEL_COLORS[f] for f in FUEL_DOMAIN]),
            legend=alt.Legend(orient="bottom", columns=2, labelLimit=150, padding=8),
        ),
        tooltip=[
            alt.Tooltip(f"{label}:N", title="Fuel"),
            alt.Tooltip(f"{value}:Q", title="MWh", format=",.1f"),
        ],
    )
    return _style(chart, height=height)


def renewable_share_chart(df: pd.DataFrame, height: int = 240) -> alt.Chart:
    base = alt.Chart(df).encode(
        x=alt.X("bucket:T", title=None, axis=alt.Axis(format="%d %b %H:%M", labelAngle=0)),
        y=alt.Y("share_pct:Q", title="Renewable share (%)", scale=alt.Scale(zero=True)),
    )
    area = base.mark_area(color=GREEN, opacity=0.14)
    line = base.mark_line(color=GREEN, strokeWidth=2.2, point=True).encode(
        tooltip=[
            alt.Tooltip("bucket:T", title="Waktu", format="%Y-%m-%d %H:%M"),
            alt.Tooltip("share_pct:Q", title="Share (%)", format=",.1f"),
        ]
    )
    return _style(area + line, height=height)


def actual_predicted_chart(df: pd.DataFrame, height: int = 300) -> alt.Chart:
    long = df.melt(
        id_vars=["ts_utc"],
        value_vars=["actual", "predicted"],
        var_name="series",
        value_name="mw",
    ).dropna(subset=["mw"])
    chart = alt.Chart(long).mark_line(strokeWidth=2.2, point=True).encode(
        x=alt.X("ts_utc:T", title=None, axis=alt.Axis(format="%d %b %H:%M", labelAngle=0)),
        y=alt.Y("mw:Q", title="MW", scale=alt.Scale(zero=False)),
        color=alt.Color(
            "series:N",
            title=None,
            scale=alt.Scale(domain=["actual", "predicted"], range=[NAVY, BLUE]),
        ),
        tooltip=[
            alt.Tooltip("ts_utc:T", title="Waktu", format="%Y-%m-%d %H:%M"),
            alt.Tooltip("series:N", title="Seri"),
            alt.Tooltip("mw:Q", title="MW", format=",.1f"),
        ],
    )
    return _style(chart, height=height)


def periodic_forecast_chart(df: pd.DataFrame, height: int = 280) -> alt.Chart:
    long = df.melt(
        id_vars=["period_label", "period_end_label"],
        value_vars=["predicted_average_mw", "predicted_peak_mw"],
        var_name="series",
        value_name="mw",
    ).dropna(subset=["mw"])
    long["series"] = long["series"].map(
        {
            "predicted_average_mw": "Average MW",
            "predicted_peak_mw": "Peak MW",
        }
    )
    chart = alt.Chart(long).mark_line(point=True, strokeWidth=2.2).encode(
        x=alt.X("period_label:O", title=None, sort=None, axis=alt.Axis(labelAngle=0)),
        y=alt.Y("mw:Q", title="MW", scale=alt.Scale(zero=False)),
        color=alt.Color(
            "series:N",
            title=None,
            scale=alt.Scale(domain=["Average MW", "Peak MW"], range=[BLUE, ORANGE]),
        ),
        tooltip=[
            alt.Tooltip("period_label:N", title="Mulai (WIB)"),
            alt.Tooltip("period_end_label:N", title="Selesai (WIB)"),
            alt.Tooltip("series:N", title="Metrik"),
            alt.Tooltip("mw:Q", title="MW", format=",.1f"),
        ],
    )
    return _style(chart.interactive(), height=height)


def scatter_actual_predicted(df: pd.DataFrame, height: int = 300) -> alt.Chart:
    valid = df.dropna(subset=["actual", "predicted"])
    points = alt.Chart(valid).mark_circle(size=55, color=BLUE, opacity=0.7).encode(
        x=alt.X("predicted:Q", title="Prediksi (MW)", scale=alt.Scale(zero=False)),
        y=alt.Y("actual:Q", title="Aktual (MW)", scale=alt.Scale(zero=False)),
        tooltip=[
            alt.Tooltip("ts_utc:T", title="Waktu", format="%Y-%m-%d %H:%M"),
            alt.Tooltip("predicted:Q", title="Prediksi", format=",.1f"),
            alt.Tooltip("actual:Q", title="Aktual", format=",.1f"),
        ],
    )
    diagonal = alt.Chart(valid).mark_line(color=MUTED, strokeDash=[5, 4], strokeWidth=1.2).encode(
        x="predicted:Q",
        y="predicted:Q",
    )
    return _style((points + diagonal).interactive(), height=height)


def model_metric_bar(df: pd.DataFrame, metric: str, height: int = 260) -> alt.Chart:
    chart = alt.Chart(df).mark_bar(cornerRadiusTopRight=4, cornerRadiusBottomRight=4).encode(
        y=alt.Y("name:N", title=None, sort="-x"),
        x=alt.X(f"{metric}:Q", title=metric.upper()),
        color=alt.condition(
            alt.datum.model_rank == "champion",
            alt.value(ORANGE),
            alt.value(BLUE),
        ),
        tooltip=[
            alt.Tooltip("name:N", title="Model"),
            alt.Tooltip("aliases_label:N", title="Alias"),
            alt.Tooltip(f"{metric}:Q", title=metric.upper(), format=",.2f"),
        ],
    )
    return _style(chart, height=height)


def runs_trend(df: pd.DataFrame, metric: str, height: int = 260) -> alt.Chart:
    chart = alt.Chart(df).mark_line(point=True, strokeWidth=2).encode(
        x=alt.X("start_time:T", title=None, axis=alt.Axis(format="%d %b %H:%M", labelAngle=0)),
        y=alt.Y(f"{metric}:Q", title=metric.replace("m_", "").upper(), scale=alt.Scale(zero=False)),
        color=alt.Color("experiment:N", title=None, scale=alt.Scale(range=[BLUE, ORANGE, GREEN, SKY])),
        tooltip=[
            alt.Tooltip("run_name:N", title="Run"),
            alt.Tooltip("experiment:N", title="Experiment"),
            alt.Tooltip(f"{metric}:Q", title="Nilai", format=",.4f"),
            alt.Tooltip("start_time:T", title="Waktu", format="%Y-%m-%d %H:%M"),
        ],
    )
    return _style(chart, height=height)


def latency_scatter(df: pd.DataFrame, height: int = 260) -> alt.Chart:
    chart = alt.Chart(df).mark_circle(size=45, opacity=0.75).encode(
        x=alt.X("predicted_at:T", title=None, axis=alt.Axis(format="%d %b %H:%M", labelAngle=0)),
        y=alt.Y("latency_ms:Q", title="Latency (ms)", scale=alt.Scale(zero=False)),
        color=alt.Color(
            "status:N",
            title=None,
            scale=alt.Scale(domain=["ok", "fallback", "error"], range=[GREEN, ORANGE, RED]),
        ),
        tooltip=[
            alt.Tooltip("input_record_id:N", title="Event"),
            alt.Tooltip("latency_ms:Q", title="Latency", format=",.1f"),
            alt.Tooltip("status:N", title="Status"),
            alt.Tooltip("predicted_at:T", title="Waktu", format="%Y-%m-%d %H:%M"),
        ],
    )
    return _style(chart, height=height)


def status_bar(df: pd.DataFrame, height: int = 240) -> alt.Chart:
    chart = alt.Chart(df).mark_bar(cornerRadiusTopLeft=4, cornerRadiusTopRight=4).encode(
        x=alt.X("status:N", title=None),
        y=alt.Y("rows:Q", title="Jumlah"),
        color=alt.Color(
            "status:N",
            title=None,
            scale=alt.Scale(domain=["ok", "fallback", "error"], range=[GREEN, ORANGE, RED]),
        ),
        tooltip=[alt.Tooltip("status:N", title="Status"), alt.Tooltip("rows:Q", title="Jumlah")],
    )
    return _style(chart, height=height)


def feature_importance_chart(df: pd.DataFrame, height: int = 300) -> alt.Chart:
    chart = alt.Chart(df).mark_bar(color=BLUE, cornerRadiusTopRight=4, cornerRadiusBottomRight=4).encode(
        y=alt.Y("feature:N", title=None, sort="-x"),
        x=alt.X("importance:Q", title="Importance"),
        tooltip=[
            alt.Tooltip("feature:N", title="Feature"),
            alt.Tooltip("importance:Q", title="Importance", format=",.4f"),
        ],
    )
    return _style(chart, height=height)
