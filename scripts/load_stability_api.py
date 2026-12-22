"""
load_stability_api.py
Fetches World Bank political stability scores (WGI "Political Stability and
Absence of Violence/Terrorism", estimate) from the World Bank API and stores
them in Neo4j — same structure as load_stability.py, but automated and current.

Source: World Bank API, indicator GOV_WGI_PV.EST (source 3, WGI). Free, no key.
Scale: about -2.5 (least stable) to +2.5 (most stable).

Also creates Country nodes (iso3 + name) for countries the index needs
but the country list lacks (e.g. Yemen, Djibouti for Bab el-Mandeb).

Writes to Neo4j (for every Country node with an iso3 code):
    Country.stability_score_{year}
    Country.stability_latest, Country.stability_latest_year
    (Country)-[:HAS_STABILITY_SCORE]->(StabilityScore {id, iso3, year, score})

Run from project root:
    python scripts/load_stability_api.py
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

API_URL     = "https://api.worldbank.org/v2/country/{codes}/indicator/GOV_WGI_PV.EST"
FIRST_YEAR  = 2015
BATCH       = 40      # countries per request
MAX_RETRIES = 4


def fetch(iso3_codes):
    records = []
    this_year = datetime.now(UTC).year
    for i in range(0, len(iso3_codes), BATCH):
        codes = ";".join(iso3_codes[i:i + BATCH])
        params = {"format": "json", "source": 3, "per_page": 2000,
                  "date": f"{FIRST_YEAR}:{this_year}"}
        for attempt in range(MAX_RETRIES):
            try:
                resp = requests.get(API_URL.format(codes=codes), params=params, timeout=60)
                resp.raise_for_status()
                data = resp.json()
                if len(data) < 2 or data[1] is None:
                    raise ValueError(f"unexpected response: {str(data)[:200]}")
                break
            except (requests.RequestException, ValueError) as e:
                if attempt == MAX_RETRIES - 1:
                    raise RuntimeError(f"World Bank API failed: {e}")
                time.sleep(15 * 2 ** attempt)
        for row in data[1]:
            if row["value"] is not None:
                records.append({"iso3": row["countryiso3code"],
                                "year": int(row["date"]),
                                "score": round(float(row["value"]), 4)})
    return records


def ensure_countries(driver, needed):
    """Create minimal Country nodes for needed iso3 codes that do not exist yet."""
    with driver.session() as s:
        have = {r["iso3"] for r in s.run("MATCH (c:Country) RETURN c.iso3 AS iso3")}
    missing = sorted(set(needed) - have)
    if not missing:
        return []
    resp = requests.get(f"https://api.worldbank.org/v2/country/{';'.join(missing)}",
                        params={"format": "json"}, timeout=60)
    resp.raise_for_status()
    names = {c["id"]: c["name"] for c in resp.json()[1]}
    with driver.session() as s:
        s.run("""
            UNWIND $rows AS r
            MERGE (c:Country {iso3: r.iso3})
            ON CREATE SET c.id = r.iso3, c.name = r.name, c.source = 'World Bank API'
        """, rows=[{"iso3": i, "name": names.get(i, i)} for i in missing])
    return missing


def write_to_neo4j(driver, records):
    with driver.session() as session:
        session.execute_write(lambda tx: tx.run("""
            UNWIND $rows AS r
            MATCH (c:Country {iso3: r.iso3})
            SET c['stability_score_' + toString(r.year)] = r.score
            MERGE (s:StabilityScore {id: r.iso3 + '_' + toString(r.year)})
            SET s.year = r.year, s.score = r.score, s.iso3 = r.iso3,
                s.source = 'World Bank WGI API'
            MERGE (c)-[:HAS_STABILITY_SCORE]->(s)
        """, rows=records))
        # Latest available year per country, for consumers that need one value
        session.execute_write(lambda tx: tx.run("""
            MATCH (c:Country)-[:HAS_STABILITY_SCORE]->(s:StabilityScore)
            WITH c, s ORDER BY s.year DESC
            WITH c, collect(s)[0] AS latest
            SET c.stability_latest = latest.score,
                c.stability_latest_year = latest.year
        """))


def main():
    driver = GraphDatabase.driver(URI, auth=(USER, PASSWORD))
    try:
        from build_vulnerability_index import CHOKEPOINT_COUNTRIES, PIPELINE_COUNTRIES
        needed = {c for m in (CHOKEPOINT_COUNTRIES, PIPELINE_COUNTRIES)
                  for cs in m.values() for c in cs}
        added = ensure_countries(driver, needed)
        if added:
            print(f"  added missing countries: {added}")
        with driver.session() as s:
            codes = [r["iso3"] for r in s.run(
                "MATCH (c:Country) WHERE c.iso3 IS NOT NULL RETURN DISTINCT c.iso3 AS iso3")]
        print(f"Fetching stability scores for {len(codes)} countries...")
        records = fetch(sorted(codes))
        if not records:
            raise RuntimeError("World Bank API returned no data")
        latest = max(r["year"] for r in records)
        covered = {r["iso3"] for r in records}
        print(f"  {len(records)} country-year scores, latest year {latest}")
        missing = sorted(set(codes) - covered)
        if missing:
            print(f"  WARNING: no data for {missing}")
        write_to_neo4j(driver, records)
        print("Done.")
    finally:
        driver.close()


if __name__ == "__main__":
    try:
        main()
    except RuntimeError as e:
        print(f"ERROR: {e}")
        sys.exit(1)
