"""
load_oil_balance.py
Oil production and consumption per country from the EIA international API —
one source for every country (JODI lacks Russia, Iraq, UAE, Iran, Brazil,
Qatar, Oman; see docs/data_plan.md).

    Production  = "Total petroleum and other liquids", monthly, thousand b/d
                  (crude + condensate + NGL + other liquids, the usual headline)
    Consumption = "Petroleum and other liquids", yearly, thousand b/d
                  (EIA publishes monthly consumption for ~36 countries only)

Writes to Neo4j:
    (Country)-[:OIL_BALANCE]->(OilYear {iso3, year, production_monthly[Jan..latest],
                                        production_kbpd, consumption_kbpd,
                                        source, loaded_at})
        one node per country-year; production_kbpd = average of the months
        available, production_months = how many
    Country.production_kbpd / production_month    latest month
    Country.consumption_kbpd / consumption_year    latest year
    Country.production_source / consumption_source = 'EIA'
    Missing Country nodes are created (iso3 + EIA name).

Raw layer (gitignored): data/raw/eia/international_{production|consumption}.json

Run from project root:
    python scripts/load_oil_balance.py [--dry-run]
"""

import json
import os
import sys
import time
from datetime import datetime, UTC
from pathlib import Path

import pandas as pd
import requests
from dotenv import load_dotenv
from neo4j import GraphDatabase

load_dotenv()

URI      = os.getenv("NEO4J_URI")
USER     = os.getenv("NEO4J_USERNAME")
PASSWORD = os.getenv("NEO4J_PASSWORD")
EIA_KEY  = os.getenv("EIA_API_KEY")

EIA_URL     = "https://api.eia.gov/v2/international/data/"
RAW_DIR     = Path("data/raw/eia")
START_YEAR  = 2019
MAX_RETRIES = 5
PAGE        = 5000

SERIES = {
    "production":  {"productId": "53", "activityId": "1", "frequency": "monthly"},
    "consumption": {"productId": "5",  "activityId": "2", "frequency": "annual"},
}


def get_json(params, label):
    for attempt in range(MAX_RETRIES):
        try:
            resp = requests.get(EIA_URL, params=params, timeout=(10, 120))
            resp.raise_for_status()
            return resp.json()["response"]
        except (requests.RequestException, ValueError, KeyError) as e:
            if attempt == MAX_RETRIES - 1:
                raise RuntimeError(f"{label}: EIA API failed ({e})")
            time.sleep(10 * 2 ** attempt)


def fetch(name):
    s = SERIES[name]
    start = f"{START_YEAR}-01" if s["frequency"] == "monthly" else str(START_YEAR)
    rows, offset = [], 0
    while True:
        resp = get_json([("api_key", EIA_KEY), ("frequency", s["frequency"]),
                         ("data[0]", "value"), ("facets[productId][]", s["productId"]),
                         ("facets[activityId][]", s["activityId"]),
                         ("facets[unit][]", "TBPD"), ("start", start),
                         ("offset", offset), ("length", PAGE)], f"EIA {name}")
        rows += resp["data"]
        offset += len(resp["data"])
        if len(resp["data"]) < PAGE:
            break
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    (RAW_DIR / f"international_{name}.json").write_text(json.dumps(rows))
    df = pd.DataFrame(rows)
    df = df[df["countryRegionTypeName"] == "Country"]
    df["value"] = pd.to_numeric(df["value"], errors="coerce")
    df = df.dropna(subset=["value"])
    return df.rename(columns={"countryRegionId": "iso3", "countryRegionName": "name"})


def build(prod, cons):
    prod["year"] = prod["period"].str[:4].astype(int)
    prod["m"] = prod["period"].str[5:7].astype(int)
    years = []
    for (iso3, year), g in prod.groupby(["iso3", "year"]):
        monthly = [None] * 12
        for _, r in g.iterrows():
            monthly[r["m"] - 1] = round(r["value"], 2)
        vals = [v for v in monthly if v is not None]
        # Neo4j lists cannot hold nulls: keep Jan..last reported month, NaN for any gap
        last = max(i for i, v in enumerate(monthly) if v is not None)
        monthly = [float("nan") if v is None else v for v in monthly[:last + 1]]
        years.append({"iso3": iso3, "year": year, "production_monthly": monthly,
                      "production_kbpd": round(sum(vals) / len(vals), 2),
                      "production_months": len(vals)})
    years = pd.DataFrame(years)
    c = cons.assign(year=cons["period"].astype(int))[["iso3", "year", "value"]] \
            .rename(columns={"value": "consumption_kbpd"})
    years = years.merge(c, on=["iso3", "year"], how="outer")
    years["consumption_kbpd"] = years["consumption_kbpd"].round(2)

    latest_p = prod.sort_values("period").groupby("iso3").tail(1) \
                   .set_index("iso3")[["period", "value"]]
    latest_c = cons.sort_values("period").groupby("iso3").tail(1) \
                   .set_index("iso3")[["period", "value"]]
    names = pd.concat([prod, cons]).groupby("iso3")["name"].first()
    countries = pd.DataFrame({"name": names})
    countries["production_kbpd"] = latest_p["value"].round(2)
    countries["production_month"] = latest_p["period"]
    countries["consumption_kbpd"] = latest_c["value"].round(2)
    countries["consumption_year"] = pd.to_numeric(latest_c["period"])
    return years, countries.reset_index()


def clean(df):
    return [{k: (None if not isinstance(v, list) and pd.isna(v) else v) for k, v in r.items()}
            for r in df.to_dict("records")]


def write_to_neo4j(driver, years, countries):
    now = datetime.now(UTC).isoformat()
    with driver.session() as s:
        s.run("CREATE CONSTRAINT oilyear_key IF NOT EXISTS "
              "FOR (o:OilYear) REQUIRE (o.iso3, o.year) IS UNIQUE")
        s.execute_write(lambda tx: tx.run("""
            UNWIND $rows AS r
            MERGE (c:Country {iso3: r.iso3})
            ON CREATE SET c.id = r.iso3, c.name = r.name, c.source = 'EIA'
            SET c.production_kbpd = r.production_kbpd, c.production_month = r.production_month,
                c.consumption_kbpd = r.consumption_kbpd, c.consumption_year = r.consumption_year,
                c.production_source = 'EIA', c.consumption_source = 'EIA'
        """, rows=clean(countries)))
        s.execute_write(lambda tx: tx.run("""
            UNWIND $rows AS r
            MATCH (c:Country {iso3: r.iso3})
            MERGE (o:OilYear {iso3: r.iso3, year: r.year})
            SET o.production_monthly = r.production_monthly,
                o.production_kbpd = r.production_kbpd,
                o.production_months = r.production_months,
                o.consumption_kbpd = r.consumption_kbpd,
                o.source = 'EIA', o.loaded_at = $now
            MERGE (c)-[:OIL_BALANCE]->(o)
        """, rows=clean(years), now=now))
    print(f"  {len(countries)} countries, {len(years)} country-years written")


def main():
    print("Fetching EIA production (monthly) and consumption (yearly)...")
    prod, cons = fetch("production"), fetch("consumption")
    years, countries = build(prod, cons)
    print(f"  production through {prod['period'].max()}, consumption through {cons['period'].max()}")
    print(f"  {len(countries)} countries, {len(years)} country-years")
    if "--dry-run" in sys.argv:
        return years, countries
    driver = GraphDatabase.driver(URI, auth=(USER, PASSWORD))
    try:
        write_to_neo4j(driver, years, countries)
    finally:
        driver.close()
    print("Done.")


if __name__ == "__main__":
    try:
        main()
    except RuntimeError as e:
        print(f"ERROR: {e}")
        sys.exit(1)
