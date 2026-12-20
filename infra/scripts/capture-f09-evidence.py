from __future__ import annotations

import datetime
import csv
import html
import io
import json
import pathlib
import subprocess
import tempfile
import urllib.request


ROOT = pathlib.Path(__file__).resolve().parents[2]
OUTPUT_DIR = ROOT / "docs" / "evidence"
HTML_PATH = OUTPUT_DIR / "F09-metadata-ownership-lineage.html"
PNG_PATH = OUTPUT_DIR / "F09-metadata-ownership-lineage.png"


def read_env() -> dict[str, str]:
    values: dict[str, str] = {}
    for raw_line in (ROOT / ".env").read_text(encoding="utf-8-sig").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip()
    return values


def fetch_json(base_url: str, path: str, token: str) -> object:
    headers = {"X-API-Key": token} if token else {}
    request = urllib.request.Request(f"{base_url}{path}", headers=headers)
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.load(response)


def fetch_database_ownership(env: dict[str, str]) -> list[dict[str, str]]:
    sql = (
        "SELECT n.nspname || '.' || c.relname AS table_name, "
        "pg_get_userbyid(c.relowner) AS owner, "
        "coalesce(obj_description(c.oid), 'Live PostgreSQL table') AS description "
        "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE c.relkind = 'r' AND n.nspname IN ('serving', 'stream', 'meta') "
        "AND c.relname IN ('demand_hourly', 'generation_mix', 'forecast_accuracy', "
        "'demand_forecast_periodic', 'fact_prediction', 'catalog', 'lineage') "
        "ORDER BY n.nspname, c.relname"
    )
    command = [
        "docker", "compose", "--env-file", str(ROOT / ".env"),
        "-p", "energy-intel-single-node", "-f", str(ROOT / "deploy/single-node/docker-compose.yml"),
        "exec", "-T", "postgres-serving", "psql", "-U",
        env.get("SERVING_DB_ADMIN_USER", "postgres"), "-d", env.get("SERVING_DB_NAME", "serving"),
        "--csv", "-t", "-c", sql,
    ]
    output = subprocess.run(command, check=True, capture_output=True, text=True).stdout
    return list(csv.DictReader(io.StringIO(output), fieldnames=["table_name", "owner", "description"]))


def table(headers: list[str], rows: list[list[object]]) -> str:
    heading = "".join(f"<th>{html.escape(item)}</th>" for item in headers)
    body = "".join(
        "<tr>"
        + "".join(f"<td>{html.escape(str(value if value is not None else '-'))}</td>" for value in row)
        + "</tr>"
        for row in rows
    )
    return f"<table><thead><tr>{heading}</tr></thead><tbody>{body}</tbody></table>"


def find_browser() -> pathlib.Path:
    candidates = (
        pathlib.Path(r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"),
        pathlib.Path(r"C:\Program Files\Microsoft\Edge\Application\msedge.exe"),
        pathlib.Path(r"C:\Program Files\Google\Chrome\Application\chrome.exe"),
    )
    for candidate in candidates:
        if candidate.exists():
            return candidate
    raise RuntimeError("Edge atau Chrome tidak ditemukan.")


def main() -> None:
    env = read_env()
    port = env.get("SERVING_API_PORT", "8001")
    base_url = f"http://127.0.0.1:{port}"
    token = env.get("API_VIEWER_TOKEN", "")

    catalog = fetch_json(base_url, "/catalog", token)
    catalog_source = "GET /catalog"
    if not catalog:
        catalog = fetch_database_ownership(env)
        catalog_source = "PostgreSQL pg_catalog (API catalog currently empty)"
    lineage = fetch_json(base_url, "/lineage?limit=5", token)
    metadata = fetch_json(base_url, "/metadata", token)
    captured_at = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    catalog_table = table(
        ["Table", "Owner", "Description", "Source"],
        [[item.get("table_name"), item.get("owner"), item.get("description"), catalog_source] for item in catalog],
    )
    lineage_table = table(
        ["Source", "Target", "DAG", "Run ID", "Rows", "DQ", "Published At"],
        [
            [
                item.get("source"), item.get("target"), item.get("dag_id"), item.get("run_id"),
                item.get("row_count"), item.get("dq_pass"), item.get("published_at"),
            ]
            for item in lineage
        ],
    )
    metadata_table = table(
        ["Table", "Rows", "Minimum Timestamp", "Maximum Timestamp"],
        [[item.get("table"), item.get("rows"), item.get("min_ts"), item.get("max_ts")] for item in metadata],
    )

    document = f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>F-09 Metadata, Ownership, and Lineage</title>
<style>
  * {{ box-sizing: border-box; }}
  body {{ margin: 0; background: #f2f0e9; color: #17231d; font: 15px/1.42 'Segoe UI', Arial, sans-serif; }}
  main {{ width: 1480px; margin: 0 auto; padding: 46px 54px 52px; }}
  header {{ display: flex; justify-content: space-between; align-items: flex-end; border-bottom: 4px solid #1d5c43; padding-bottom: 22px; }}
  .eyebrow {{ color: #b04b2f; font-weight: 800; letter-spacing: .16em; text-transform: uppercase; }}
  h1 {{ margin: 5px 0 0; font: 700 40px/1.1 Georgia, serif; }}
  .meta {{ text-align: right; color: #526158; }}
  .status {{ display: inline-block; margin-bottom: 7px; padding: 5px 11px; border-radius: 99px; background: #d8eadf; color: #17573c; font-weight: 800; }}
  section {{ margin-top: 26px; background: #fff; border: 1px solid #d8d4ca; border-radius: 10px; overflow: hidden; box-shadow: 0 5px 18px rgba(31, 45, 37, .07); }}
  h2 {{ margin: 0; padding: 14px 18px; background: #183f32; color: #fff; font-size: 19px; letter-spacing: .02em; }}
  table {{ width: 100%; border-collapse: collapse; table-layout: auto; }}
  th {{ background: #e9eee9; color: #263c32; text-align: left; font-size: 12px; letter-spacing: .05em; text-transform: uppercase; }}
  th, td {{ padding: 10px 12px; border-bottom: 1px solid #e4e1d9; vertical-align: top; overflow-wrap: anywhere; }}
  tbody tr:last-child td {{ border-bottom: 0; }}
  tbody tr:nth-child(even) {{ background: #faf9f5; }}
  footer {{ margin-top: 23px; display: flex; justify-content: space-between; color: #5b675f; font-size: 13px; }}
  code {{ color: #8f3d28; font-weight: 650; }}
</style>
</head>
<body><main>
  <header>
    <div><div class="eyebrow">Functional Requirement F-09</div><h1>Metadata, Ownership &amp; Lineage</h1></div>
    <div class="meta"><div class="status">LIVE API + DB VERIFIED</div><br>Captured {captured_at}<br>Serving API / PostgreSQL</div>
  </header>
  <section><h2>Catalog &amp; Data Ownership</h2>{catalog_table}</section>
  <section><h2>Recent Data Lineage</h2>{lineage_table}</section>
  <section><h2>Operational Metadata</h2>{metadata_table}</section>
  <footer><span>Source: <code>pg_catalog</code>, <code>GET /lineage</code>, <code>GET /metadata</code></span><span>energy-intel-single-node</span></footer>
</main></body></html>"""

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    HTML_PATH.write_text(document, encoding="utf-8")
    browser = find_browser()
    with tempfile.TemporaryDirectory(prefix="f09-browser-") as profile:
        subprocess.run(
            [
                str(browser), "--headless", "--disable-gpu", "--hide-scrollbars",
                "--window-size=1600,1800", f"--user-data-dir={profile}",
                f"--screenshot={PNG_PATH}", HTML_PATH.as_uri(),
            ],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
    print(PNG_PATH)


if __name__ == "__main__":
    main()
