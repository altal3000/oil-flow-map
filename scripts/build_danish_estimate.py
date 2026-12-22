"""
build_danish_estimate.py
Weekly estimate of oil tanker traffic through the Danish Straits.

Why: PortWatch measures the Øresund only. Large tankers use the Great Belt,
which PortWatch does not track, so the measured series sees ~10 Mt/year of
a ~250 Mt/year flow.

Method: the Baltic Sea's only ocean exit is the Danish Straits (the Kiel
Canal takes small ships only), so tanker cargo loaded or unloaded at Baltic
ports (PortWatch export_tanker + import_tanker, all ports inside the Baltic
per build_links.sea_exit) approximates the oil passing the straits.
Cross-check: 2024 Baltic tanker cargo ≈ 248 Mt vs EIA Danish Straits 2024
4.9 mb/d ≈ 245 Mt. Known bias: cargo moved between two Baltic ports is
counted but never passes the straits.

Uses the per-country files load_ports.py downloads (run it first).

Writes to Neo4j:
    (Chokepoint {id:'chk_danish'})-[:WEEKLY_ESTIMATE]->(TransitEstimateWeek
        {chokepoint_id, week_start, cargo_tanker_t, tanker_calls, n_ports,
         method, source, loaded_at})
    complete weeks only; every run rewrites the full history.

Run from project root:
    python scripts/build_danish_estimate.py [--dry-run]
"""

import os
import sys
from datetime import datetime, UTC
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv
from neo4j import GraphDatabase

sys.path.insert(0, os.path.dirname(__file__))
from build_links import sea_exit, BALTIC_COUNTRIES  # noqa: E402

load_dotenv()

URI      = os.getenv("NEO4J_URI")
USER     = os.getenv("NEO4J_USERNAME")
PASSWORD = os.getenv("NEO4J_PASSWORD")

RAW_DIR  = Path("data/raw/portwatch")
METHOD   = ("tanker cargo (export + import) at all Baltic ports — the Baltic's only "
            "ocean exit is the Danish Straits")
MIN_DAYS = 7


def baltic_weeks():
    db = pd.read_csv(RAW_DIR / "ports_db.csv", encoding="utf-8-sig")
    baltic = {r.portid for r in db.itertuples()
              if (sea_exit(r.lon, r.lat, r.ISO3) or ("",))[0] == "chk_danish"}
    frames = []
    for iso3 in sorted(BALTIC_COUNTRIES):
        path = RAW_DIR / "ports" / f"{iso3}.csv"
        if not path.exists():
            raise RuntimeError(f"missing {path} — run load_ports.py first")
        d = pd.read_csv(path, usecols=["date", "portid", "portcalls_tanker",
                                       "import_tanker", "export_tanker"])
        frames.append(d[d["portid"].isin(baltic)])
    d = pd.concat(frames)
    d["date"] = pd.to_datetime(d["date"], format="mixed", utc=True).dt.tz_localize(None).dt.normalize()
    d["week_start"] = d["date"] - pd.to_timedelta(d["date"].dt.weekday, unit="D")
    w = (d.groupby("week_start")
          .agg(days=("date", "nunique"), n_ports=("portid", "nunique"),
               tanker_calls=("portcalls_tanker", "sum"),
               imp=("import_tanker", "sum"), exp=("export_tanker", "sum"))
          .reset_index())
    last_day = d["date"].max()
    w = w[(w["week_start"] + pd.Timedelta(days=6) <= last_day) & (w["days"] >= MIN_DAYS)]
    w["cargo_tanker_t"] = (w["imp"] + w["exp"]).round(0)
    return w[["week_start", "cargo_tanker_t", "tanker_calls", "n_ports"]], len(baltic)


def write_to_neo4j(driver, w):
    now = datetime.now(UTC).isoformat()
    rows = [{"week_start": r.week_start.strftime("%Y-%m-%d"), "cargo": float(r.cargo_tanker_t),
             "calls": int(r.tanker_calls), "n_ports": int(r.n_ports)} for r in w.itertuples()]
    with driver.session() as s:
        s.run("CREATE CONSTRAINT transitestimateweek_key IF NOT EXISTS "
              "FOR (t:TransitEstimateWeek) REQUIRE (t.chokepoint_id, t.week_start) IS UNIQUE")
        s.execute_write(lambda tx: tx.run("""
            MATCH (c:Chokepoint {id: 'chk_danish'})
            UNWIND $rows AS r
            MERGE (t:TransitEstimateWeek {chokepoint_id: 'chk_danish', week_start: date(r.week_start)})
            SET t.cargo_tanker_t = r.cargo, t.tanker_calls = r.calls, t.n_ports = r.n_ports,
                t.method = $method, t.source = 'IMF PortWatch (port data)', t.loaded_at = $now
            MERGE (c)-[:WEEKLY_ESTIMATE]->(t)
        """, rows=rows, method=METHOD, now=now))
    print(f"  {len(rows)} estimate weeks written")


def main():
    w, n_ports = baltic_weeks()
    yearly = (w.groupby(w["week_start"].dt.year)["cargo_tanker_t"].sum() / 1e6).round(0)
    print(f"Danish Straits estimate from {n_ports} Baltic ports: weeks "
          f"{w['week_start'].min():%Y-%m-%d} → {w['week_start'].max():%Y-%m-%d}")
    print(f"  cargo Mt/year: {yearly.to_dict()}")
    if "--dry-run" in sys.argv:
        return w
    driver = GraphDatabase.driver(URI, auth=(USER, PASSWORD))
    try:
        write_to_neo4j(driver, w)
    finally:
        driver.close()
    print("Done.")


if __name__ == "__main__":
    try:
        main()
    except RuntimeError as e:
        print(f"ERROR: {e}")
        sys.exit(1)
