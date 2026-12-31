"""
Backtest as a test: the disruption signal, run on saved inputs
(tests/fixtures, made by make_signal_fixture.py), must still give the
results published on the About page and in the README.
If a change to weights or thresholds moves these dates, update the
published text too.

Run from project root:  pytest tests
"""
import importlib.util
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
FIX = ROOT / "tests" / "fixtures"


def load_module():
    spec = importlib.util.spec_from_file_location("signal", ROOT / "scripts" / "compute_disruption_signal.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="module")
def signal():
    mod = load_module()
    events = pd.read_csv(FIX / "signal_events.csv.gz", parse_dates=["date"])
    traffic = pd.read_csv(FIX / "signal_traffic.csv.gz", parse_dates=["week_start"])
    market = pd.read_csv(FIX / "signal_market.csv.gz", parse_dates=["date"])
    return mod.compute(events, traffic, market)


def first(sig, cp, status, start, end):
    s = sig[(sig.chokepoint_id == cp) & sig.date.between(start, end) & (sig.status == status)]
    return s.date.min().strftime("%Y-%m-%d") if len(s) else None


# chokepoint, status, window searched, first day it must appear
EVENTS = [
    ("chk_hormuz", "elevated",  "2026-01-15", "2026-04-15", "2026-01-20"),  # Iran war: traffic dip, then the news
    ("chk_hormuz", "elevated",  "2026-01-27", "2026-04-15", "2026-01-29"),  # conflict news rising
    ("chk_hormuz", "disrupted", "2026-01-15", "2026-04-15", "2026-03-10"),  # when traffic fell
    ("chk_bab",    "elevated",  "2023-11-05", "2024-01-31", "2023-12-04"),  # Red Sea attacks
    ("chk_bab",    "disrupted", "2023-11-05", "2024-01-31", "2024-01-30"),
    ("chk_suez",   "elevated",  "2023-11-05", "2024-01-31", "2023-12-17"),
    ("chk_panama", "elevated",  "2023-08-01", "2024-03-31", "2023-10-27"),  # drought: traffic fell slowly
]


@pytest.mark.parametrize("cp,status,start,end,expected", EVENTS)
def test_known_events_are_caught(signal, cp, status, start, end, expected):
    assert first(signal, cp, status, start, end) == expected


CALM_START, CALM_END = "2024-03-01", "2026-01-31"


@pytest.mark.parametrize("cp", ["chk_malacca", "chk_gibraltar", "chk_cape", "chk_lombok", "chk_bosphorus"])
def test_few_false_alarms_in_calm_period(signal, cp):
    s = signal[(signal.chokepoint_id == cp) & signal.date.between(CALM_START, CALM_END)]
    assert (s.status != "normal").mean() <= 0.05


def test_hormuz_normal_just_before_the_strikes(signal):
    # Published as a miss: the five days before the strikes were normal
    s = signal[(signal.chokepoint_id == "chk_hormuz") & signal.date.between("2026-02-24", "2026-02-28")]
    assert (s.status == "normal").all()


def test_red_sea_stays_flagged_while_the_crisis_continues(signal):
    s = signal[signal.chokepoint_id.isin(["chk_bab", "chk_suez"]) & signal.date.between(CALM_START, CALM_END)]
    assert (s.status != "normal").all()


def test_long_crisis_never_loses_its_baseline():
    # Traffic drops for good in December 2023: years later it must still be compared with
    # the last normal years, not fall back to "no traffic data" (and so to normal)
    weeks = pd.date_range("2019-01-07", "2029-12-31", freq="W-MON")
    tw = pd.DataFrame({"week_start": weeks, "n_tanker": [180 + i % 5 if w < pd.Timestamp("2023-12-18") else 60
                                                         for i, w in enumerate(weeks)]})
    out = load_module().traffic_components(tw, pd.date_range("2024-02-01", "2029-12-31", freq="7D"))
    assert (out.traffic_ratio <= 0.5).all()      # also fails on a missing ratio


def test_uses_only_data_public_on_the_day(signal):
    # PortWatch publishes on Tuesdays, through the Sunday before: no week used may end after that
    d = signal.dropna(subset=["traffic_asof"])
    last_tuesday = d.date - pd.to_timedelta((d.date.dt.weekday - 1) % 7, unit="D")
    assert (d.traffic_asof <= last_tuesday - pd.Timedelta(days=2)).all()
