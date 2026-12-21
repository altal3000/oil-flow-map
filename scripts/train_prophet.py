"""
train_prophet.py
Trains a Prophet model on Brent crude daily prices
and produces a 90-day forward forecast.

Outputs:
    data/processed/price_forecast.csv
    Writes PriceForecast nodes to Neo4j

Run from project root:
    python scripts/train_prophet.py
"""

import os
import pandas as pd
from datetime import datetime, UTC
from dotenv import load_dotenv
from neo4j import GraphDatabase
from prophet import Prophet

load_dotenv()

URI      = os.getenv("NEO4J_URI")
USER     = os.getenv("NEO4J_USERNAME")
PASSWORD = os.getenv("NEO4J_PASSWORD")

OUT_PATH  = "data/processed/price_forecast.csv"
FORECAST_DAYS = 90


def load_brent():
    """Load Brent price series from Neo4j for Prophet."""
    driver = GraphDatabase.driver(URI, auth=(USER, PASSWORD))
    with driver.session() as session:
        result = session.run("""
            MATCH (p:Price)
            RETURN p.date  AS ds,
                   p.price AS y
            ORDER BY p.date
        """)
        df = pd.DataFrame([dict(r) for r in result])
    driver.close()
    df["ds"] = pd.to_datetime(df["ds"])
    df = df.dropna(subset=["y"]).reset_index(drop=True)
    print(f"  Brent data: {len(df)} trading days, "
          f"{df['ds'].min().date()} to {df['ds'].max().date()}")
    return df


def train_and_forecast(df):
    """Train Prophet and generate 90-day forecast."""
    model = Prophet(
        daily_seasonality=False,   # oil prices don't have intraday patterns
        weekly_seasonality=True,   # trading week patterns
        yearly_seasonality=True,   # annual demand cycles
        changepoint_prior_scale=0.05,  # moderate flexibility for trend changes
        interval_width=0.80,       # 80% confidence interval
    )

    model.fit(df)

    # Create future dataframe — trading days only (freq='B' = business days)
    future = model.make_future_dataframe(
        periods=FORECAST_DAYS,
        freq='B',
        include_history=False,
    )

    forecast = model.predict(future)

    # Keep relevant columns only
    forecast = forecast[["ds", "yhat", "yhat_lower", "yhat_upper"]].copy()
    forecast.columns = ["date", "price_forecast", "price_lower", "price_upper"]

    # Round to 2 decimal places
    for col in ["price_forecast", "price_lower", "price_upper"]:
        forecast[col] = forecast[col].round(2)

    return forecast


def write_to_neo4j(driver, forecast):
    """Write forecast to Neo4j as PriceForecast nodes."""
    rows = [
        {
            "date":           r.date.strftime("%Y-%m-%d"),
            "price_forecast": float(r.price_forecast),
            "price_lower":    float(r.price_lower),
            "price_upper":    float(r.price_upper),
        }
        for r in forecast.itertuples(index=False)
    ]
    created_at = datetime.now(UTC).isoformat()

    def replace_forecast(tx):
        # Delete + rewrite in one transaction: readers never see an empty set
        tx.run("MATCH (pf:PriceForecast) DETACH DELETE pf")
        tx.run("""
            UNWIND $rows AS row
            MERGE (pf:PriceForecast {date: row.date})
            SET pf.price_forecast = row.price_forecast,
                pf.price_lower    = row.price_lower,
                pf.price_upper    = row.price_upper,
                pf.series         = 'BRENT',
                pf.created_at     = $created_at
        """, rows=rows, created_at=created_at)

    with driver.session() as session:
        session.run("""
            CREATE CONSTRAINT priceForecast_date IF NOT EXISTS
            FOR (pf:PriceForecast) REQUIRE pf.date IS UNIQUE
        """)
        session.execute_write(replace_forecast)

    print(f"  {len(rows)} forecast nodes written to Neo4j")


def main():
    print("Loading Brent price data...")
    df = load_brent()

    print("Training Prophet model...")
    forecast = train_and_forecast(df)

    print(f"Forecast generated: {forecast['date'].min().date()} "
          f"to {forecast['date'].max().date()}")
    print("\nSample forecast (first 5 days):")
    print(forecast.head().to_string(index=False))

    print("\nSaving forecast to CSV...")
    os.makedirs("data/processed", exist_ok=True)
    forecast.to_csv(OUT_PATH, index=False)
    print(f"  Saved to {OUT_PATH}")

    print("\nWriting to Neo4j...")
    driver = GraphDatabase.driver(URI, auth=(USER, PASSWORD))
    write_to_neo4j(driver, forecast)
    driver.close()

    print("\nDone.")


if __name__ == "__main__":
    main()
