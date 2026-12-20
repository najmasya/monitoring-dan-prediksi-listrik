from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
from typing import Any, Iterable

import pandas as pd


def as_df(payload: Any) -> pd.DataFrame:
    if isinstance(payload, list) and payload:
        return pd.DataFrame(payload)
    if isinstance(payload, dict) and payload and "_error" not in payload:
        return pd.DataFrame([payload])
    return pd.DataFrame()


def parse_ts(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        parsed = value
    else:
        try:
            parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        except ValueError:
            return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def ts_frame(df: pd.DataFrame, columns: Iterable[str] = ("ts_utc",)) -> pd.DataFrame:
    if df.empty:
        return df
    out = df.copy()
    for column in columns:
        if column in out.columns:
            out[column] = pd.to_datetime(out[column], utc=True, errors="coerce")
    primary = next((column for column in columns if column in out.columns), None)
    if primary:
        out = out.dropna(subset=[primary]).sort_values(primary)
    return out.reset_index(drop=True)


def fmt(value: Any, digits: int = 1) -> str:
    if value is None:
        return "—"
    try:
        number = float(value)
    except (TypeError, ValueError):
        return str(value)
    if pd.isna(number):
        return "—"
    return f"{number:,.{digits}f}"


def pct(value: Any, digits: int = 1) -> str:
    if value is None:
        return "—"
    try:
        number = float(value)
    except (TypeError, ValueError):
        return "—"
    if pd.isna(number):
        return "—"
    return f"{number * 100:,.{digits}f}"


def safe_div(numerator: Any, denominator: Any) -> float | None:
    try:
        numerator = float(numerator)
        denominator = float(denominator)
    except (TypeError, ValueError):
        return None
    if denominator == 0:
        return None
    return numerator / denominator


def to_iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def day_bounds(start: date, end: date) -> tuple[datetime, datetime]:
    start_dt = datetime.combine(start, time.min, tzinfo=timezone.utc)
    end_dt = datetime.combine(end, time.max, tzinfo=timezone.utc)
    return start_dt, end_dt


def human_ts(value: Any) -> str:
    parsed = parse_ts(value)
    if parsed is None:
        return "—"
    return parsed.strftime("%Y-%m-%d %H:%M UTC")


def gap_table(df: pd.DataFrame, value_column: str = "demand_mwh") -> pd.DataFrame:
    if df.empty or "ts_utc" not in df.columns:
        return pd.DataFrame()
    series = (
        df.dropna(subset=["ts_utc"])
        .set_index("ts_utc")[value_column]
        .sort_index()
    )
    if series.empty:
        return pd.DataFrame()
    full_index = pd.date_range(series.index.min(), series.index.max(), freq="h", tz="UTC")
    missing = series.reindex(full_index).isna()
    if not missing.any():
        return pd.DataFrame()
    groups = (missing != missing.shift()).cumsum()
    gaps = []
    for _, chunk in missing[missing].groupby(groups[missing]):
        start = chunk.index.min()
        end = chunk.index.max()
        gaps.append(
            {
                "mulai": start.strftime("%Y-%m-%d %H:%M"),
                "selesai": end.strftime("%Y-%m-%d %H:%M"),
                "jam_hilang": int(len(chunk)),
            }
        )
    return pd.DataFrame(gaps)


def status_kind(status: Any) -> str:
    value = str(status or "").lower()
    if value == "ok":
        return "ok"
    if value == "fallback":
        return "warning"
    if value == "error":
        return "danger"
    return "warning"


def days_between(start: Any, end: Any) -> int:
    start_dt = parse_ts(start)
    end_dt = parse_ts(end)
    if not start_dt or not end_dt:
        return 0
    return max(int((end_dt - start_dt).total_seconds() // 86400), 0) + 1


def end_of_data_bounds(demand_range: dict | None) -> tuple[datetime | None, datetime | None]:
    demand_range = demand_range or {}
    return parse_ts(demand_range.get("min_ts")), parse_ts(demand_range.get("max_ts"))


def add_day_type(df: pd.DataFrame, column: str = "ts_utc") -> pd.DataFrame:
    if df.empty or column not in df.columns:
        return df
    out = df.copy()
    out["day_type"] = out[column].dt.weekday.map(lambda value: "weekend" if value >= 5 else "weekday")
    return out


def resample_bucket(df: pd.DataFrame, bucket: str, value_columns: list[str]) -> pd.DataFrame:
    if df.empty or "ts_utc" not in df.columns:
        return df
    frequency = "h" if bucket == "hour" else "D"
    grouped = (
        df.set_index("ts_utc")[value_columns]
        .resample(frequency)
        .sum()
        .reset_index()
    )
    return grouped


def last_observation(df: pd.DataFrame, value_column: str) -> float | None:
    if df.empty or value_column not in df.columns:
        return None
    values = df[value_column].dropna()
    if values.empty:
        return None
    return float(values.iloc[-1])


def trim_range(df: pd.DataFrame, start: datetime, end: datetime, column: str = "ts_utc") -> pd.DataFrame:
    if df.empty or column not in df.columns:
        return df
    return df[(df[column] >= start) & (df[column] <= end)].reset_index(drop=True)
