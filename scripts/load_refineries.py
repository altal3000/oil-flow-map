"""
load_refineries.py
Oil refineries worldwide with location and capacity (Climate TRACE v6 API).

Source:  api.climatetrace.org/v6/assets, subsector oil-and-gas-refining.
Licence: CC BY 4.0 — credit "Climate TRACE" and note changes
         (refining is not among Climate TRACE's external-dataset exceptions).
Capacity: barrels per day, from the asset's emissions summary for the latest
          year; Climate TRACE gives a confidence rating per value (kept).

Writes to Neo4j:
    (Refinery {refinery_id, name, iso3, lat, lon, capacity_bpd, asset_type,
               owners[], capacity_confidence, data_year, source, loaded_at})
        -[:LOCATED_IN]->(Country)

Run from project root:
    python scripts/load_refineries.py [--dry-run]
"""

import os
import sys
import time
from datetime import datetime, UTC

import requests
from dotenv import load_dotenv
from neo4j import GraphDatabase

load_dotenv()

URI      = os.getenv("NEO4J_URI")
USER     = os.getenv("NEO4J_USERNAME")
PASSWORD = os.getenv("NEO4J_PASSWORD")

API_URL     = "https://api.climatetrace.org/v6/assets"
MAX_RETRIES = 5
MIN_ASSETS  = 600     # sanity floor: fail rather than load a truncated list


def fetch(year):
    for attempt in range(MAX_RETRIES):
        try:
            resp = requests.get(API_URL, params={"subsectors": "oil-and-gas-refining",
                                                 "limit": 2000, "year": year},
                                timeout=(10, 180))
            resp.raise_for_status()
            return resp.json()["assets"]
        except (requests.RequestException, ValueError, KeyError) as e:
            if attempt == MAX_RETRIES - 1:
                raise RuntimeError(f"Climate TRACE API failed: {e}")
            time.sleep(15 * 2 ** attempt)


def confidence(asset, year):
    for entry in asset.get("Confidence") or []:
        if str(year) in entry:
            return entry[str(year)][0].get("capacity")
    return None


def transform(assets, year):
    rows = []
    for a in assets:
        summary = (a.get("EmissionsSummary") or [{}])[0]
        lon, lat = (a.get("Centroid") or {}).get("Geometry", [None, None])
        cap = summary.get("Capacity")
        rows.append({
            "refinery_id": str(a["Id"]), "name": a.get("Name"), "iso3": a.get("Country"),
            "lat": lat, "lon": lon,
            "capacity_bpd": float(cap) if cap else None,
            "asset_type": a.get("AssetType"),
            "owners": [o["CompanyName"] for o in a.get("Owners") or [] if o.get("CompanyName")],
            "capacity_confidence": confidence(a, year),
            "data_year": year,
        })
    return [r for r in rows if r["lat"] is not None]


def write_to_neo4j(driver, rows):
    now = datetime.now(UTC).isoformat()
    with driver.session() as s:
        s.run("CREATE CONSTRAINT refinery_id IF NOT EXISTS "
              "FOR (r:Refinery) REQUIRE r.refinery_id IS UNIQUE")
        s.execute_write(lambda tx: tx.run("""
            UNWIND $rows AS r
            MERGE (f:Refinery {refinery_id: r.refinery_id})
            SET f.name = r.name, f.iso3 = r.iso3, f.lat = r.lat, f.lon = r.lon,
                f.capacity_bpd = r.capacity_bpd, f.asset_type = r.asset_type,
                f.owners = r.owners, f.capacity_confidence = r.capacity_confidence,
                f.data_year = r.data_year, f.source = 'Climate TRACE', f.loaded_at = $now
            WITH f, r
            MATCH (c:Country {iso3: r.iso3})
            MERGE (f)-[:LOCATED_IN]->(c)
        """, rows=rows, now=now))
    print(f"  {len(rows)} refineries written")


def main():
    year = datetime.now(UTC).year
    assets = fetch(year)
    if len(assets) < MIN_ASSETS:          # current year not published yet → previous year
        year -= 1
        assets = fetch(year)
    if len(assets) < MIN_ASSETS:
        raise RuntimeError(f"only {len(assets)} refineries returned — refusing to load")
    rows = transform(assets, year)
    with_cap = [r for r in rows if r["capacity_bpd"]]
    print(f"  {len(rows)} refineries ({year}), {len(with_cap)} with capacity, "
          f"world capacity {sum(r['capacity_bpd'] for r in with_cap) / 1e6:.1f} mb/d")
    if "--dry-run" in sys.argv:
        return rows
    driver = GraphDatabase.driver(URI, auth=(USER, PASSWORD))
    try:
        write_to_neo4j(driver, rows)
    finally:
        driver.close()
    print("Done.")


if __name__ == "__main__":
    try:
        main()
    except RuntimeError as e:
        print(f"ERROR: {e}")
        sys.exit(1)
