"""
load_chokepoint_traffic.py
Loads measured tanker traffic through chokepoints from IMF PortWatch
(AIS-based daily transit counts and estimated carrying capacity).

Writes to Neo4j:
    (Chokepoint)-[:WEEKLY]->(TransitWeek)  complete ISO weeks since 2019
    (Chokepoint)-[:DAILY]->(TransitDay)    last 90 days of data (rolling)

How it fetches:
    1. Cached CSV download (one request, full history since 2019, ~9 MB).
       Not subject to the shared per-minute query quota.
    2. Fallback: the ArcGIS query API (paginated), if the CSV fails.
    Every run writes the full history, so any PortWatch revision is picked
    up and re-running always gives the same result.

PortWatch publishes weekly on Tuesdays (data through the previous Sunday)
and is unavailable Tuesdays 06:00–09:00 ET. Normal lag: 2–9 days.

Reliability:
    - retries with exponential backoff + jitter on 429, 5xx, timeouts and
      connection errors
    - if PortWatch is unreachable, stored data is kept and the run succeeds
      while stored data is <= 14 days old; beyond that it fails loudly

Raw layer: data/raw/portwatch/chokepoints_daily.csv (as downloaded)

Source: IMF PortWatch, Daily Chokepoints Data (attribution: IMF PortWatch)
Run from project root:
    python scripts/load_chokepoint_traffic.py
"""

import io
import os
import random
import re
import sys
import time
from datetime import date, datetime, UTC
from pathlib import Path

import pandas as pd
import requests
from dotenv import load_dotenv
from neo4j import GraphDatabase

load_dotenv()

URI      = os.getenv("NEO4J_URI")
USER     = os.getenv("NEO4J_USERNAME")
PASSWORD = os.getenv("NEO4J_PASSWORD")

ITEM_ID = "3da2b9ca97684916b75c4013f95d18ab"   # Daily_Chokepoints_Data
CSV_URL = f"https://hub.arcgis.com/api/download/v1/items/{ITEM_ID}/csv?redirect=true&layers=0"
API_URL = ("https://services9.arcgis.com/weJ1QsnbMYJlCHdG/arcgis/rest/services/"
           "Daily_Chokepoints_Data/FeatureServer/0/query")
RAW_PATH = Path("data/raw/portwatch/chokepoints_daily.csv")

DAILY_WINDOW   = 90     # days kept at daily resolution
MAX_STALE_DAYS = 14     # normal lag is 2–9 days; beyond 14 an update was missed
MAX_RETRIES    = 5      # backoff ≈ 30, 60, 120, 240, 300 s
TIMEOUT        = (10, 180)
PAGE_SIZE      = 2000

# Our chokepoint id → PortWatch name.
# Note: PortWatch "Oresund Strait" covers only part of the Danish Straits
# (the Great Belt, the main tanker route, is not tracked).
CHOKEPOINTS = {
    "chk_hormuz":    "Strait of Hormuz",
    "chk_malacca":   "Malacca Strait",
    "chk_suez":      "Suez Canal",
    "chk_bab":       "Bab el-Mandeb Strait",
    "chk_bosphorus": "Bosporus Strait",
    "chk_danish":    "Oresund Strait",
    "chk_gibraltar": "Gibraltar Strait",
    "chk_panama":    "Panama Canal",
    "chk_cape":      "Cape of Good Hope",
    "chk_lombok":    "Lombok Strait",
}

FIELDS = ["date", "portid", "portname", "n_tanker", "capacity_tanker", "n_total"]
RETRYABLE = (429, 500, 502, 503, 504)


class SourceUnavailable(Exception):
    """PortWatch could not be reached after all retries."""


# ── Extract ───────────────────────────────────────────────────────────────────
def with_retries(label, call):
    """Run call() with exponential backoff. call() returns a result or raises."""
    last_error = None
    for attempt in range(MAX_RETRIES):
        try:
            return call()
        except RetryAfter as e:
            last_error, wait = str(e), e.seconds
        except (requests.ConnectionError, requests.Timeout,
                requests.HTTPError, ValueError) as e:
            last_error, wait = str(e)[:120], None
        wait = (wait or min(300, 30 * 2 ** attempt)) + random.uniform(0, 10)
        print(f"    {label}: attempt {attempt + 1}/{MAX_RETRIES} failed "
              f"({last_error}), retrying in {wait:.0f}s")
        time.sleep(wait)
    raise SourceUnavailable(f"{label}: {last_error}")


class RetryAfter(Exception):
    def __init__(self, msg, seconds=None):
        super().__init__(msg)
        self.seconds = seconds


def fetch_csv(session):
    def call():
        resp = session.get(CSV_URL, timeout=TIMEOUT)
        if resp.status_code in RETRYABLE:
            raise RetryAfter(f"HTTP {resp.status_code}")
        resp.raise_for_status()
        if "csv" not in resp.headers.get("content-type", ""):
            raise ValueError(f"unexpected content type {resp.headers.get('content-type')}")
        return resp.content
    content = with_retries("CSV download", call)
    df = pd.read_csv(io.BytesIO(content), encoding="utf-8-sig")
    missing = set(FIELDS) - set(df.columns)
    if missing:
        raise RuntimeError(f"CSV format changed, missing columns: {sorted(missing)}")
    return df, content


def fetch_api(session):
    names = ", ".join(f"'{n}'" for n in CHOKEPOINTS.values())
    params = {
        "where": f"portname IN ({names})",
        "outFields": ",".join(FIELDS),
        "orderByFields": "ObjectId",
        "resultRecordCount": PAGE_SIZE,
        "returnGeometry": "false",
        "f": "json",
    }

    def page(offset):
        def call():
            resp = session.get(API_URL, params={**params, "resultOffset": offset},
                               timeout=TIMEOUT)
            if resp.status_code in RETRYABLE:
                raise RetryAfter(f"HTTP {resp.status_code}")
            resp.raise_for_status()
            data = resp.json()
            err = data.get("error")
            if err and err.get("code") in RETRYABLE:
                # quota errors say "Retry after N sec"
                m = re.search(r"Retry after (\d+)", " ".join(err.get("details", [])))
                raise RetryAfter(f"API error {err['code']}",
                                 int(m.group(1)) + 5 if m else None)
            if err:
                raise RuntimeError(f"PortWatch rejected the query: {err}")
            return data
        return with_retries("API", call)

    rows = []
    while True:
        data = page(len(rows))
        batch = [f["attributes"] for f in data["features"]]
        rows += batch
        if not batch or not data.get("exceededTransferLimit"):
            break
        time.sleep(2)   # be gentle with the shared quota
    df = pd.DataFrame(rows, columns=FIELDS)
    return df, df.to_csv(index=False).encode()


def fetch():
    with requests.Session() as session:
        try:
            df, raw = fetch_csv(session)
            via = "CSV download"
        except SourceUnavailable as e:
            print(f"  {e} — falling back to query API")
            df, raw = fetch_api(session)
            via = "query API"
    print(f"  {len(df)} rows via {via}")
    return df, raw


# ── Transform ─────────────────────────────────────────────────────────────────
def transform(df):
    df = df[df["portname"].isin(CHOKEPOINTS.values())][FIELDS].copy()
    missing = set(CHOKEPOINTS.values()) - set(df["portname"])
    if len(missing) == len(CHOKEPOINTS):
        raise RuntimeError("PortWatch returned none of our chokepoints")
    if missing:
        print(f"  WARNING: no rows for {sorted(missing)} — their stored data is kept")

    name_to_id = {v: k for k, v in CHOKEPOINTS.items()}
    df["chokepoint_id"] = df["portname"].map(name_to_id)
    df["date"] = pd.to_datetime(df["date"], format="mixed")   # CSV: 2021/03/11, API: 2021-03-11
    df = df.drop_duplicates(["chokepoint_id", "date"], keep="last").sort_values("date")

    # Weekly: ISO weeks (Mon–Sun), complete weeks only (all 7 days present)
    df["week_start"] = df["date"] - pd.to_timedelta(df["date"].dt.weekday, unit="D")
    weekly = (df.groupby(["chokepoint_id", "week_start"])
                .agg(n_tanker=("n_tanker", "sum"),
                     capacity_tanker_t=("capacity_tanker", "sum"),
                     n_total=("n_total", "sum"),
                     days=("date", "nunique"))
                .reset_index())
    weekly = weekly[weekly["days"] == 7].drop(columns="days")

    latest = df["date"].max()
    daily = df[df["date"] > latest - pd.Timedelta(days=DAILY_WINDOW)][
        ["chokepoint_id", "date", "n_tanker", "capacity_tanker", "n_total"]
    ].rename(columns={"capacity_tanker": "capacity_tanker_t"})

    weekly["week_start"] = weekly["week_start"].dt.strftime("%Y-%m-%d")
    daily["date"] = daily["date"].dt.strftime("%Y-%m-%d")
    for frame in (weekly, daily):
        for col in ("n_tanker", "capacity_tanker_t", "n_total"):
            frame[col] = frame[col].fillna(0).astype(int)
    return weekly, daily, latest.date()


# ── Load ──────────────────────────────────────────────────────────────────────
def latest_stored(driver):
    with driver.session() as s:
        rec = s.run("MATCH (d:TransitDay) RETURN max(d.date) AS latest").single()
    return rec["latest"].to_native() if rec and rec["latest"] else None


def write_to_neo4j(driver, weekly, daily):
    loaded_at = datetime.now(UTC).isoformat()

    def upsert(tx):
        # Single transaction: readers never see a half-written update
        tx.run("""
            UNWIND $rows AS row
            MATCH (c:Chokepoint {id: row.chokepoint_id})
            MERGE (w:TransitWeek {chokepoint_id: row.chokepoint_id,
                                  week_start: date(row.week_start)})
            MERGE (c)-[:WEEKLY]->(w)
            SET w.n_tanker          = row.n_tanker,
                w.capacity_tanker_t = row.capacity_tanker_t,
                w.n_total           = row.n_total,
                w.source            = 'IMF PortWatch',
                w.loaded_at         = $loaded_at
        """, rows=weekly.to_dict("records"), loaded_at=loaded_at)
        tx.run("""
            UNWIND $rows AS row
            MATCH (c:Chokepoint {id: row.chokepoint_id})
            MERGE (d:TransitDay {chokepoint_id: row.chokepoint_id,
                                 date: date(row.date)})
            MERGE (c)-[:DAILY]->(d)
            SET d.n_tanker          = row.n_tanker,
                d.capacity_tanker_t = row.capacity_tanker_t,
                d.n_total           = row.n_total,
                d.source            = 'IMF PortWatch',
                d.loaded_at         = $loaded_at
        """, rows=daily.to_dict("records"), loaded_at=loaded_at)
        # Roll the daily window: drop days that fell out of the last 90
        tx.run("""
            MATCH (old:TransitDay) WHERE old.date < date($cutoff)
            DETACH DELETE old
        """, cutoff=daily["date"].min())

    with driver.session() as session:
        for label, key in (("TransitWeek", "week_start"), ("TransitDay", "date")):
            session.run(f"""
                CREATE CONSTRAINT {label.lower()}_key IF NOT EXISTS
                FOR (n:{label}) REQUIRE (n.chokepoint_id, n.{key}) IS UNIQUE
            """)
        session.execute_write(upsert)
    print(f"  {len(weekly)} TransitWeek + {len(daily)} TransitDay nodes upserted")


def main():
    driver = GraphDatabase.driver(URI, auth=(USER, PASSWORD))
    try:
        print("Fetching chokepoint traffic from IMF PortWatch...")
        try:
            df, raw = fetch()
        except SourceUnavailable as e:
            stored = latest_stored(driver)
            lag = (date.today() - stored).days if stored else None
            if lag is not None and lag <= MAX_STALE_DAYS:
                print(f"WARNING: PortWatch unavailable ({e}). Keeping stored data "
                      f"(latest {stored}, {lag} days old).")
                return
            raise RuntimeError(f"PortWatch unavailable and stored data is "
                               f"{'missing' if lag is None else f'{lag} days old'}")

        RAW_PATH.parent.mkdir(parents=True, exist_ok=True)
        RAW_PATH.write_bytes(raw)

        weekly, daily, latest = transform(df)
        lag = (date.today() - latest).days
        print(f"  latest PortWatch data: {latest} ({lag} days ago), "
              f"{weekly['week_start'].nunique()} complete weeks, "
              f"{daily['date'].nunique()} days in daily window")

        print("Writing to Neo4j...")
        write_to_neo4j(driver, weekly, daily)

        if lag > MAX_STALE_DAYS:   # written anyway, but flag the missed update
            raise RuntimeError(f"PortWatch data is stale: last date {latest} "
                               f"({lag} days, limit {MAX_STALE_DAYS})")
        print("Done.")
    finally:
        driver.close()


if __name__ == "__main__":
    try:
        main()
    except RuntimeError as e:
        print(f"ERROR: {e}")
        sys.exit(1)
