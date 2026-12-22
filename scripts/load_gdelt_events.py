"""
load_gdelt_events.py
Counts GDELT news events geolocated near each chokepoint, per day.
Feeds the daily disruption signal (fast, same-day indicator).

Source: GDELT 1.0 daily event exports (free, no key, one file per day,
published ~07:00 UTC for the previous day).
    https://data.gdeltproject.org/events/YYYYMMDD.export.CSV.zip

Per chokepoint and day:
    events           all events with a precise location inside the box
    conflict_events  subset with QuadClass 3/4 (verbal / material conflict)
    avg_goldstein    mean Goldstein score of those events, −10 (military
                     attack) … +10 (cooperation): severity, not just volume
                     (null on days with no events)
    global_events    all precisely located events worldwide that day
                     → signals use shares (events / global_events), because
                       GDELT's total volume varies a lot over time

Only events with a precise location are counted (ActionGeo_Type 2–5).
Country-level geocodes (type 1) sit on country centroids and would
put e.g. every "Iran" mention in the wrong place.

Writes to Neo4j:
    (Chokepoint)-[:EVENTS]->(EventDay {chokepoint_id, date, ...})

Modes:
    (default)            last 7 days — fills any gap from failed runs
    --since YYYY-MM-DD   backfill from a date (one-time, for the baseline)

Raw layer: daily files are not kept (~4 MB/day); they remain available in
GDELT's public archive, so counts can be rebuilt at any time.

Run from project root:
    python scripts/load_gdelt_events.py [--since 2023-01-01]
"""

import csv
import io
import os
import random
import sys
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, UTC

import requests
from dotenv import load_dotenv
from neo4j import GraphDatabase

load_dotenv()

URI      = os.getenv("NEO4J_URI")
USER     = os.getenv("NEO4J_USERNAME")
PASSWORD = os.getenv("NEO4J_PASSWORD")

FILE_URL      = "https://data.gdeltproject.org/events/{day}.export.CSV.zip"
DEFAULT_DAYS  = 7
MAX_RETRIES   = 4
TIMEOUT       = (10, 120)
WORKERS       = 4
WRITE_BATCH   = 200   # days per Neo4j transaction during backfill

# GDELT 1.0 export columns (58 total, verified on 2026-12-20 file)
COL_QUADCLASS = 29
COL_GOLDSTEIN = 30
COL_GEO_TYPE  = 49
COL_LAT       = 53
COL_LON       = 54
PRECISE_GEO   = {"2", "3", "4", "5"}
CONFLICT      = {"3", "4"}

# Bounding boxes (lat_min, lat_max, lon_min, lon_max) — first version,
# to be tuned against known events. Boxes around big cities (Istanbul,
# Singapore, Copenhagen, Cape Town) also catch unrelated city news; the
# signal compares each box with its own history, which absorbs a steady
# level but dilutes spikes there.
BOXES = {
    "chk_hormuz":    (25.0, 27.5,  55.6,  58.0),   # starts east of Dubai/Sharjah
    "chk_bab":       (11.0, 16.0,  41.0,  45.5),
    "chk_suez":      (29.5, 31.5,  32.0,  33.0),
    "chk_malacca":   ( 1.0,  6.5,  96.0, 104.0),
    "chk_bosphorus": (40.9, 41.3,  28.9,  29.2),
    "chk_danish":    (54.5, 57.8,   9.5,  13.0),
    "chk_gibraltar": (35.7, 36.3,  -6.0,  -5.0),
    "chk_panama":    ( 8.7,  9.5, -80.0, -79.4),
    "chk_cape":      (-35.5, -33.5, 17.5,  20.5),
    "chk_lombok":    (-9.2, -8.0, 115.5, 116.2),
}


# ── Extract + count ───────────────────────────────────────────────────────────
def download(session, day):
    """Return file bytes, None if GDELT has no file for that day."""
    url = FILE_URL.format(day=day.strftime("%Y%m%d"))
    for attempt in range(MAX_RETRIES):
        try:
            resp = session.get(url, timeout=TIMEOUT)
            if resp.status_code == 404:
                return None
            if resp.status_code in (429, 500, 502, 503, 504):
                raise requests.HTTPError(f"HTTP {resp.status_code}")
            resp.raise_for_status()
            return resp.content
        except (requests.ConnectionError, requests.Timeout, requests.HTTPError) as e:
            wait = min(120, 15 * 2 ** attempt) + random.uniform(0, 5)
            print(f"    {day}: attempt {attempt + 1}/{MAX_RETRIES} failed ({e}), "
                  f"retrying in {wait:.0f}s")
            time.sleep(wait)
    raise RuntimeError(f"GDELT file for {day} could not be downloaded")


def count_day(session, day):
    content = download(session, day)
    if content is None:
        return None
    with zipfile.ZipFile(io.BytesIO(content)) as z:
        text = z.read(z.namelist()[0]).decode("utf-8", errors="ignore")

    counts = {cp: [0, 0, 0.0] for cp in BOXES}   # events, conflict, goldstein sum
    global_events = 0
    for row in csv.reader(io.StringIO(text), delimiter="\t"):
        if len(row) < 58 or row[COL_GEO_TYPE] not in PRECISE_GEO:
            continue
        try:
            lat, lon = float(row[COL_LAT]), float(row[COL_LON])
        except ValueError:
            continue
        global_events += 1
        for cp, (a, b, c, d) in BOXES.items():
            if a <= lat <= b and c <= lon <= d:
                counts[cp][0] += 1
                try:
                    counts[cp][2] += float(row[COL_GOLDSTEIN])
                except ValueError:
                    pass
                if row[COL_QUADCLASS] in CONFLICT:
                    counts[cp][1] += 1
    return [{"chokepoint_id": cp, "date": day.isoformat(),
             "events": ev, "conflict_events": cf, "global_events": global_events,
             "avg_goldstein": round(gs / ev, 3) if ev else None}
            for cp, (ev, cf, gs) in counts.items()]


# ── Load ──────────────────────────────────────────────────────────────────────
def write_to_neo4j(driver, rows):
    loaded_at = datetime.now(UTC).isoformat()
    with driver.session() as session:
        session.run("""
            CREATE CONSTRAINT eventday_key IF NOT EXISTS
            FOR (n:EventDay) REQUIRE (n.chokepoint_id, n.date) IS UNIQUE
        """)
        session.execute_write(lambda tx: tx.run("""
            UNWIND $rows AS row
            MATCH (c:Chokepoint {id: row.chokepoint_id})
            MERGE (e:EventDay {chokepoint_id: row.chokepoint_id, date: date(row.date)})
            MERGE (c)-[:EVENTS]->(e)
            SET e.events          = row.events,
                e.conflict_events = row.conflict_events,
                e.global_events   = row.global_events,
                e.avg_goldstein   = row.avg_goldstein,
                e.source          = 'GDELT 1.0 daily events',
                e.loaded_at       = $loaded_at
        """, rows=rows, loaded_at=loaded_at))


def main():
    # Latest complete day is yesterday (UTC); files appear ~07:00 UTC
    end = datetime.now(UTC).date() - timedelta(days=1)
    if "--since" in sys.argv:
        start = date.fromisoformat(sys.argv[sys.argv.index("--since") + 1])
    else:
        start = end - timedelta(days=DEFAULT_DAYS - 1)
    days = [start + timedelta(days=i) for i in range((end - start).days + 1)]
    print(f"GDELT events {start} → {end} ({len(days)} days)")

    driver = GraphDatabase.driver(URI, auth=(USER, PASSWORD))
    missing, written = [], 0
    try:
        with requests.Session() as session, ThreadPoolExecutor(WORKERS) as pool:
            for i in range(0, len(days), WRITE_BATCH):
                chunk = days[i:i + WRITE_BATCH]
                results = list(pool.map(lambda d: count_day(session, d), chunk))
                rows = []
                for d, r in zip(chunk, results):
                    if r is None:
                        missing.append(d)
                    else:
                        rows += r
                if rows:
                    write_to_neo4j(driver, rows)
                    written += len(rows) // len(BOXES)
                print(f"  {chunk[-1]}: {written} days written")
    finally:
        driver.close()

    if missing:
        print(f"  WARNING: no GDELT file for {len(missing)} day(s): "
              f"{', '.join(map(str, missing[:10]))}{' …' if len(missing) > 10 else ''}")
    # Today's file may not be out yet; only fail if recent days are all missing
    recent = {end - timedelta(days=k) for k in range(3)}
    if recent <= set(missing):
        print("ERROR: no GDELT data for the last 3 days")
        sys.exit(1)
    print("Done.")


if __name__ == "__main__":
    try:
        main()
    except RuntimeError as e:
        print(f"ERROR: {e}")
        sys.exit(1)
