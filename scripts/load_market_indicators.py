"""
load_market_indicators.py
Daily market stress indicators for the disruption signal (same-day,
global — not specific to one chokepoint).

Series (Yahoo Finance, daily close):
    FRO, DHT, INSW   tanker shipping equities — rise when freight tightens
                     (longer routes, ships tied up, war-risk premiums)
    BZ=F, CL=F       Brent and WTI front-month futures — the Brent–WTI
                     spread widens when seaborne (Brent-linked) crude is at risk

Not included: Brent calendar spreads — Yahoo keeps no history for expired
contracts, so they cannot be backtested (verified 2026-12-22).

Writes to Neo4j:
    (MarketDay {symbol, date, close})

The full history since 2023 is refetched each run (small: ~5k rows), so
corrections and missed days are picked up automatically.

Only finished trading days are kept: during a session Yahoo returns the price
of the moment as that day's "close". A half-day value stored earlier is removed.

Run from project root:
    python scripts/load_market_indicators.py
"""

import os
import sys
import time
from datetime import datetime, timedelta, UTC
from zoneinfo import ZoneInfo

import pandas as pd
import yfinance as yf
from dotenv import load_dotenv
from neo4j import GraphDatabase

load_dotenv()

URI      = os.getenv("NEO4J_URI")
USER     = os.getenv("NEO4J_USERNAME")
PASSWORD = os.getenv("NEO4J_PASSWORD")

START       = "2023-01-01"
SYMBOLS     = ["FRO", "DHT", "INSW", "BZ=F", "CL=F"]
MAX_RETRIES = 4
MAX_STALE   = 5   # calendar days; covers weekends and holidays

NEW_YORK    = ZoneInfo("America/New_York")
DAY_ENDS    = 18  # New York hour by which the day's closes are final (futures stop at 17:00)


def last_finished_day(now=None):
    """Latest calendar date whose trading is over, as YYYY-MM-DD."""
    ny = (now or datetime.now(UTC)).astimezone(NEW_YORK)
    return (ny.date() if ny.hour >= DAY_ENDS else ny.date() - timedelta(days=1)).isoformat()


def fetch(symbol):
    for attempt in range(MAX_RETRIES):
        try:
            hist = yf.Ticker(symbol).history(start=START, auto_adjust=False)
            if not hist.empty:
                return pd.DataFrame({
                    "symbol": symbol,
                    "date":   hist.index.tz_localize(None).strftime("%Y-%m-%d"),
                    "close":  hist["Close"].round(4).astype(float),
                })
            err = "empty response"
        except Exception as e:   # yfinance raises a variety of errors
            err = str(e)[:100]
        wait = 20 * 2 ** attempt
        print(f"    {symbol}: attempt {attempt + 1}/{MAX_RETRIES} failed ({err}), "
              f"retrying in {wait}s")
        time.sleep(wait)
    return None


def write_to_neo4j(df, last_day):
    loaded_at = datetime.now(UTC).isoformat()
    driver = GraphDatabase.driver(URI, auth=(USER, PASSWORD))
    with driver.session() as session:
        session.run("""
            CREATE CONSTRAINT marketday_key IF NOT EXISTS
            FOR (n:MarketDay) REQUIRE (n.symbol, n.date) IS UNIQUE
        """)
        session.execute_write(lambda tx: tx.run("""
            UNWIND $rows AS row
            MERGE (m:MarketDay {symbol: row.symbol, date: date(row.date)})
            SET m.close     = row.close,
                m.source    = 'Yahoo Finance',
                m.loaded_at = $loaded_at
        """, rows=df.to_dict("records"), loaded_at=loaded_at))
        session.run("MATCH (m:MarketDay) WHERE m.date > date($last_day) DETACH DELETE m",
                    last_day=last_day).consume()
    driver.close()


def main():
    print("Fetching market indicators from Yahoo Finance...")
    last_day = last_finished_day()
    frames, failed = [], []
    for s in SYMBOLS:
        df = fetch(s)
        if df is None:
            failed.append(s)
            continue
        df = df[df["date"] <= last_day]
        latest = pd.to_datetime(df["date"]).max()
        lag = (pd.Timestamp.now() - latest).days
        print(f"  {s:5} {len(df)} days, latest {latest.date()}")
        if lag > MAX_STALE:
            print(f"  WARNING: {s} is {lag} days old")
        frames.append(df)

    if frames:
        data = pd.concat(frames)
        write_to_neo4j(data, last_day)
        print(f"  {len(data)} MarketDay rows upserted")
    if failed:
        # Stored history stays valid; the signal uses whatever is available
        print(f"ERROR: could not fetch {failed}")
        sys.exit(1)
    print("Done.")


if __name__ == "__main__":
    main()
