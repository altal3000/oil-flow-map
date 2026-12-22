"""
load_ports.py
Oil ports and their weekly tanker activity (IMF PortWatch).

Ports:     the TOP_PORTS ports with the most tanker visits (PortWatch ports
           database), plus the nearest port (same country, ≤ REFINERY_KM)
           of every refinery in Neo4j — so coastal refineries can be linked
           (run load_refineries.py first), plus every port with ≥ SEA_MIN_TANKERS
           tanker visits in an enclosed sea (Persian Gulf, Baltic, Black Sea) —
           needed to trace traffic through Hormuz, the Danish Straits and the
           Bosphorus, plus the ports at crude pipeline ends (stored on
           OilPipeline nodes by load_pipelines.py). "Tanker" is PortWatch's category:
           crude, product and chemical tankers.
Activity:  daily port data, summed to complete ISO weeks (Mon–Sun):
           tanker port calls, tanker import and export volume (metric tonnes,
           PortWatch estimates from ship draught).

Where the data comes from:
    ports list   ArcGIS Hub CSV of the PortWatch ports database (cached file)
    daily data   HDX (data.humdata.org) — PortWatch publishes one CSV per
                 country there, refreshed weekly. Plain files, so the shared
                 ArcGIS query quota does not apply. Only countries that hold a
                 selected port are downloaded.

Licence: IMF terms — non-commercial reuse with attribution
"Source: International Monetary Fund, PortWatch" and a note that data was
transformed (weekly sums).

Writes to Neo4j:
    (Port {portid, name, iso3, lat, lon, tanker_visits_ref, industry_top1, source})
        -[:LOCATED_IN]->(Country)
    (Port)-[:YEARLY]->(PortYear {portid, year, week_starts[], tanker_calls[],
                                 import_tanker_t[], export_tanker_t[], loaded_at})
        one node per port-year ("bucket"); every run rewrites the full history,
        because PortWatch revises past weeks.

Raw layer (gitignored): data/raw/portwatch/ports_db.csv, data/raw/portwatch/ports/{ISO3}.csv

Run from project root:
    python scripts/load_ports.py [--dry-run]
"""

import os
import random
import sys
import time
from datetime import datetime, UTC
from pathlib import Path

import numpy as np
import pandas as pd
import requests
from dotenv import load_dotenv
from neo4j import GraphDatabase

load_dotenv()

URI      = os.getenv("NEO4J_URI")
USER     = os.getenv("NEO4J_USERNAME")
PASSWORD = os.getenv("NEO4J_PASSWORD")

PORTS_DB_URL = ("https://hub.arcgis.com/api/download/v1/items/"
                "acc668d199d1472abaaf2467133d4ca4/csv?redirect=true&layers=0")
HDX_SEARCH   = "https://data.humdata.org/api/3/action/package_search"
HDX_SUFFIX   = "daily-port-activity-data-and-shipment-estimates"
RAW_DIR      = Path("data/raw/portwatch")

TOP_PORTS   = 300
REFINERY_KM = 50
SEA_MIN_TANKERS = 100
MAX_RETRIES = 5
MAX_AGE     = 21      # days: fail if the newest complete week is older than this


def download(url, path, label):
    for attempt in range(MAX_RETRIES):
        try:
            with requests.get(url, stream=True, timeout=(10, 300)) as r:
                r.raise_for_status()
                if "json" in r.headers.get("content-type", ""):
                    raise requests.HTTPError(f"got JSON instead of CSV: {r.text[:150]}")
                path.parent.mkdir(parents=True, exist_ok=True)
                tmp = path.with_suffix(".part")
                with open(tmp, "wb") as f:
                    for chunk in r.iter_content(1 << 20):
                        f.write(chunk)
                tmp.replace(path)
                return path
        except requests.RequestException as e:
            wait = 15 * 2 ** attempt + random.uniform(0, 5)
            print(f"    {label}: attempt {attempt + 1}/{MAX_RETRIES} failed ({e}), retry in {wait:.0f}s")
            time.sleep(wait)
    raise RuntimeError(f"{label}: download failed")


def haversine_km(lat1, lon1, lat2, lon2):
    lat1, lon1, lat2, lon2 = map(np.radians, (lat1, lon1, lat2, lon2))
    a = np.sin((lat2 - lat1) / 2) ** 2 + np.cos(lat1) * np.cos(lat2) * np.sin((lon2 - lon1) / 2) ** 2
    return 6371 * 2 * np.arcsin(np.sqrt(a))


def pipeline_ports(driver):
    """portids at crude pipeline ends, stored by load_pipelines.py."""
    with driver.session() as s:
        ids = {r["pid"] for r in s.run(
            "MATCH (p:OilPipeline) UNWIND coalesce(p.port_ids, []) AS pid RETURN DISTINCT pid")}
    if not ids:
        print("  WARNING: no pipelines in Neo4j — pipeline-end ports not added")
    return ids


def refinery_ports(db, driver):
    """portids of the nearest same-country port (≤ REFINERY_KM) for each refinery."""
    with driver.session() as s:
        r = pd.DataFrame(s.run("MATCH (f:Refinery) RETURN f.iso3 AS iso3, f.lat AS lat, f.lon AS lon").data())
    if r.empty:
        print("  WARNING: no refineries in Neo4j — refinery ports not added")
        return set()
    d = haversine_km(r.lat.values[:, None], r.lon.values[:, None],
                     db.lat.values[None, :], db.lon.values[None, :])
    d = np.where(r.iso3.values[:, None] == db.ISO3.values[None, :], d, np.inf)
    near = d.min(axis=1) <= REFINERY_KM
    return set(db.portid.values[d.argmin(axis=1)][near])


def select_ports(driver):
    path = RAW_DIR / "ports_db.csv"
    try:
        download(PORTS_DB_URL, path, "ports database")
    except RuntimeError:
        if not path.exists():
            raise
        print("  ports database unavailable — using the saved copy")
    db = pd.read_csv(path, encoding="utf-8-sig")
    top = set(db.nlargest(TOP_PORTS, "vessel_count_tanker")["portid"])
    from build_links import sea_exit
    refinery = refinery_ports(db, driver) - top
    sea = {r.portid for r in db.itertuples()
           if r.vessel_count_tanker >= SEA_MIN_TANKERS and sea_exit(r.lon, r.lat, r.ISO3)}
    sea -= top | refinery
    pipeline = pipeline_ports(driver) - top - refinery - sea
    print(f"  top {TOP_PORTS} tanker ports + {len(refinery)} refinery ports "
          f"+ {len(sea)} enclosed-sea ports + {len(pipeline)} pipeline-end ports")
    return db[db["portid"].isin(top | refinery | sea | pipeline)]


def hdx_country_files():
    """ISO3 → CSV url of PortWatch's per-country daily port file on HDX."""
    urls, start = {}, 0
    while True:
        resp = requests.get(HDX_SEARCH, params={"fq": "organization:portwatch",
                                                "rows": 500, "start": start}, timeout=60)
        resp.raise_for_status()
        res = resp.json()["result"]
        for p in res["results"]:
            if p["name"].endswith(HDX_SUFFIX) and p.get("groups") and p.get("resources"):
                urls[p["groups"][0]["name"].upper()] = p["resources"][0]["url"]
        start += len(res["results"])
        if start >= res["count"] or not res["results"]:
            return urls


def weekly(ports):
    urls = hdx_country_files()
    wanted = set(ports["portid"])
    frames = []
    for iso3 in sorted(ports["ISO3"].unique()):
        if iso3 not in urls:
            print(f"  WARNING: no HDX file for {iso3}")
            continue
        path = download(urls[iso3], RAW_DIR / "ports" / f"{iso3}.csv", f"HDX {iso3}")
        d = pd.read_csv(path, usecols=["date", "portid", "portcalls_tanker",
                                       "import_tanker", "export_tanker"])
        frames.append(d[d["portid"].isin(wanted)])
    d = pd.concat(frames)
    d["date"] = pd.to_datetime(d["date"], format="mixed", utc=True).dt.tz_localize(None).dt.normalize()
    d["week_start"] = d["date"] - pd.to_timedelta(d["date"].dt.weekday, unit="D")
    w = (d.groupby(["portid", "week_start"])
          .agg(days=("date", "nunique"), tanker_calls=("portcalls_tanker", "sum"),
               import_tanker_t=("import_tanker", "sum"), export_tanker_t=("export_tanker", "sum"))
          .reset_index())
    last_day = d["date"].max()
    w = w[w["week_start"] + pd.Timedelta(days=6) <= last_day]        # complete weeks only
    missing = wanted - set(w["portid"])
    if missing:
        print(f"  WARNING: {len(missing)} selected ports have no daily data")
    return w, last_day


def buckets(w):
    w = w.sort_values("week_start").assign(year=w["week_start"].dt.year)
    out = []
    for (pid, year), g in w.groupby(["portid", "year"]):
        out.append({"portid": pid, "year": int(year),
                    "week_starts": g["week_start"].dt.strftime("%Y-%m-%d").tolist(),
                    "tanker_calls": g["tanker_calls"].astype(int).tolist(),
                    "import_tanker_t": g["import_tanker_t"].round(0).tolist(),
                    "export_tanker_t": g["export_tanker_t"].round(0).tolist()})
    return out


def write_to_neo4j(driver, ports, yearly):
    now = datetime.now(UTC).isoformat()
    port_rows = [{"portid": r.portid, "name": r.portname, "iso3": r.ISO3,
                  "lat": float(r.lat), "lon": float(r.lon),
                  "tanker_visits_ref": int(r.vessel_count_tanker),
                  "industry_top1": None if pd.isna(r.industry_top1) else r.industry_top1}
                 for r in ports.itertuples()]
    with driver.session() as s:
        s.run("CREATE CONSTRAINT port_id IF NOT EXISTS FOR (p:Port) REQUIRE p.portid IS UNIQUE")
        s.run("CREATE CONSTRAINT portyear_key IF NOT EXISTS "
              "FOR (y:PortYear) REQUIRE (y.portid, y.year) IS UNIQUE")
        s.execute_write(lambda tx: tx.run("""
            UNWIND $rows AS r
            MERGE (p:Port {portid: r.portid})
            SET p.name = r.name, p.iso3 = r.iso3, p.lat = r.lat, p.lon = r.lon,
                p.tanker_visits_ref = r.tanker_visits_ref, p.industry_top1 = r.industry_top1,
                p.source = 'IMF PortWatch', p.loaded_at = $now
            WITH p, r
            MATCH (c:Country {iso3: r.iso3})
            MERGE (p)-[:LOCATED_IN]->(c)
        """, rows=port_rows, now=now))
        for i in range(0, len(yearly), 500):
            s.execute_write(lambda tx: tx.run("""
                UNWIND $rows AS r
                MATCH (p:Port {portid: r.portid})
                MERGE (y:PortYear {portid: r.portid, year: r.year})
                SET y.week_starts = r.week_starts, y.tanker_calls = r.tanker_calls,
                    y.import_tanker_t = r.import_tanker_t, y.export_tanker_t = r.export_tanker_t,
                    y.loaded_at = $now
                MERGE (p)-[:YEARLY]->(y)
            """, rows=yearly[i:i + 500], now=now))
    print(f"  {len(port_rows)} ports, {len(yearly)} port-years written")


def main():
    driver = GraphDatabase.driver(URI, auth=(USER, PASSWORD))
    try:
        print("Selecting ports...")
        ports = select_ports(driver)
        print(f"  {len(ports)} ports in {ports['ISO3'].nunique()} countries")
        print("Downloading daily port data from HDX...")
        w, last_day = weekly(ports)
        yearly = buckets(w)
        newest = w["week_start"].max()
        print(f"  {w['portid'].nunique()} ports, weeks {w['week_start'].min():%Y-%m-%d} → "
              f"{newest:%Y-%m-%d} (data through {last_day:%Y-%m-%d}), {len(yearly)} port-years")
        age = (pd.Timestamp.now() - (newest + pd.Timedelta(days=6))).days
        if age > MAX_AGE:
            raise RuntimeError(f"newest complete week ended {age} days ago — HDX files look stale")
        if "--dry-run" in sys.argv:
            return ports, w, yearly
        write_to_neo4j(driver, ports, yearly)
    finally:
        driver.close()
    print("Done.")


if __name__ == "__main__":
    try:
        main()
    except RuntimeError as e:
        print(f"ERROR: {e}")
        sys.exit(1)
