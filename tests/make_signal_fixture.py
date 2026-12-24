"""
make_signal_fixture.py
Saves the disruption signal's inputs, up to CUTOFF, from Neo4j to
tests/fixtures/, so test_disruption_signal.py runs without the database.
Run again only to move the cutoff (then check the test's expected dates).

Run from project root:  python tests/make_signal_fixture.py
"""
import importlib.util
from pathlib import Path

from neo4j import GraphDatabase

CUTOFF = "2026-04-30"   # covers every tested event and the calm period
ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "tests" / "fixtures"

spec = importlib.util.spec_from_file_location("signal", ROOT / "scripts" / "compute_disruption_signal.py")
signal = importlib.util.module_from_spec(spec)
spec.loader.exec_module(signal)

driver = GraphDatabase.driver(signal.URI, auth=(signal.USER, signal.PASSWORD))
try:
    events, traffic, market = signal.load(driver)
finally:
    driver.close()

OUT.mkdir(parents=True, exist_ok=True)
events[events["date"] <= CUTOFF].sort_values(["cp", "date"]).to_csv(OUT / "signal_events.csv.gz", index=False)
traffic[traffic["week_start"] <= CUTOFF].sort_values(["cp", "week_start"]).to_csv(OUT / "signal_traffic.csv.gz", index=False)
market[market["date"] <= CUTOFF].sort_values(["symbol", "date"]).to_csv(OUT / "signal_market.csv.gz", index=False)
print("Saved to", OUT)
