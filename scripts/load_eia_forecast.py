"""
load_eia_forecast.py
EIA's official oil price forecast: the Short-Term Energy Outlook (STEO), monthly
average spot prices for Brent and WTI, history plus about 18 months ahead.
Replaces the Prophet forecast on the web app: backtested over eight 90-day
windows, Prophet missed by more than "price stays the same" (Dec 2026).

Source:  api.eia.gov/v2/steo, series BREPUUS (Brent) and WTIPUUS (WTI),
         dollars per barrel. Public domain (U.S. government). Credit "EIA".
Forecast months: from the current calendar month on (STEO is released early
each month; the current month is still a projection).

Writes to Neo4j:
    (PriceOutlook {series, month, price, forecast, source, loaded_at})
    series = 'brent' | 'wti', month = 'YYYY-MM'
    The whole set is replaced each run, so a new release overwrites the last.

Run from project root:
    python scripts/load_eia_forecast.py [--dry-run]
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
EIA_KEY  = os.getenv("EIA_API_KEY")

EIA_URL     = "https://api.eia.gov/v2/steo/data/"
SERIES      = {"BREPUUS": "brent", "WTIPUUS": "wti"}
START       = "2023-01"          # same start as the daily market prices
MAX_RETRIES = 5


def fetch():
    params = {"api_key": EIA_KEY, "frequency": "monthly", "data[0]": "value", "start": START,
              "sort[0][column]": "period", "sort[0][direction]": "asc", "length": 5000}
    params["facets[seriesId][]"] = list(SERIES)
    for attempt in range(MAX_RETRIES):
        try:
            resp = requests.get(EIA_URL, params=params, timeout=(10, 120))
            resp.raise_for_status()
            return resp.json()["response"]["data"]
        except (requests.RequestException, ValueError, KeyError) as e:
            if attempt == MAX_RETRIES - 1:
                raise RuntimeError(f"EIA STEO API failed ({e})")
            time.sleep(10 * 2 ** attempt)


def main():
    if not EIA_KEY:
        sys.exit("EIA_API_KEY is not set")
    this_month = datetime.now(UTC).strftime("%Y-%m")
    rows = [{"series": SERIES[r["seriesId"]], "month": r["period"], "price": float(r["value"]),
             "forecast": r["period"] >= this_month}
            for r in fetch() if r.get("value") is not None]
    if not rows:
        sys.exit("EIA STEO returned no rows; keeping the current outlook")
    for s in SERIES.values():
        f = [r for r in rows if r["series"] == s and r["forecast"]]
        print(f"  {s}: {sum(r['series'] == s for r in rows)} months, "
              f"forecast {f[0]['month']}–{f[-1]['month']} ({f[0]['price']} → {f[-1]['price']} $/bbl)")
    if "--dry-run" in sys.argv:
        return

    loaded_at = datetime.now(UTC).isoformat()
    driver = GraphDatabase.driver(URI, auth=(USER, PASSWORD))
    with driver.session() as session:
        session.run("CREATE CONSTRAINT priceoutlook_key IF NOT EXISTS "
                    "FOR (n:PriceOutlook) REQUIRE (n.series, n.month) IS UNIQUE")
        def replace(tx):
            tx.run("MATCH (n:PriceOutlook) DETACH DELETE n").consume()
            return tx.run("""
                UNWIND $rows AS row
                CREATE (:PriceOutlook {series: row.series, month: row.month, price: row.price,
                                       forecast: row.forecast, source: 'EIA STEO', loaded_at: $loaded_at})
            """, rows=rows, loaded_at=loaded_at).consume().counters.nodes_created
        created = session.execute_write(replace)
    driver.close()
    print(f"  wrote {created} PriceOutlook nodes")
    if created != len(rows):
        sys.exit(f"expected {len(rows)} nodes, created {created}")


if __name__ == "__main__":
    main()
