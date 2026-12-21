"""
extract_prices.py
Fetches 5 years of Brent crude front-month futures (BZ=F) from Yahoo Finance.

Outputs:
    Neo4j Price nodes            — for app.py price chart

Run from project root:
    python scripts/extract_prices.py
"""

import os
import sys
import pandas as pd
import yfinance as yf
from datetime import datetime, timedelta, UTC
from dotenv import load_dotenv
from neo4j import GraphDatabase

load_dotenv()

URI      = os.getenv("NEO4J_URI")
USER     = os.getenv("NEO4J_USERNAME")
PASSWORD = os.getenv("NEO4J_PASSWORD")



def fetch_prices():
    """Fetch 5 years of Brent front-month futures from Yahoo Finance."""
    print("Fetching Brent crude futures (BZ=F) from Yahoo Finance...")

    end_date   = datetime.today()
    start_date = end_date - timedelta(days=365 * 5)

    ticker = yf.Ticker("BZ=F")
    hist   = ticker.history(
        start=start_date.strftime("%Y-%m-%d"),
        end=end_date.strftime("%Y-%m-%d"),
        interval="1d",
    )

    if hist.empty:
        print("ERROR: No data returned from Yahoo Finance.")
        return None

    hist = hist.reset_index()
    hist["Date"] = pd.to_datetime(hist["Date"]).dt.tz_localize(None)

    df = pd.DataFrame({
        "period": hist["Date"].dt.strftime("%Y-%m-%d"),
        "value":  hist["Close"].round(2),
    })

    df = df.sort_values("period", ascending=False).reset_index(drop=True)
    return df


def write_to_neo4j(df):
    """Write price series to Neo4j as Price nodes."""
    driver = GraphDatabase.driver(URI, auth=(USER, PASSWORD))

    rows = [
        {"date": p, "price": float(v)}
        for p, v in zip(df["period"], df["value"])
    ]
    updated_at = datetime.now(UTC).isoformat()

    def replace_prices(tx):
        # Delete + rewrite in one transaction: readers never see an empty set
        tx.run("MATCH (p:Price) DETACH DELETE p")
        tx.run("""
            UNWIND $rows AS row
            MERGE (p:Price {date: row.date})
            SET p.price      = row.price,
                p.series     = 'BRENT',
                p.updated_at = $updated_at
        """, rows=rows, updated_at=updated_at)

    with driver.session() as session:
        session.run("""
            CREATE CONSTRAINT price_date IF NOT EXISTS
            FOR (p:Price) REQUIRE p.date IS UNIQUE
        """)
        session.execute_write(replace_prices)

    driver.close()
    print(f"  {len(rows)} Price nodes written to Neo4j")


def main():
    df = fetch_prices()
    if df is None:
        sys.exit(1)

    print("Writing prices to Neo4j...")
    write_to_neo4j(df)
    print("Done.")


if __name__ == "__main__":
    main()
