"""
compute_disruption_signal.py
Daily disruption signal per chokepoint: fast indicators flag, traffic confirms.

Components (each compared with the chokepoint's OWN history, robust z-score:
median / MAD, so one extreme day does not distort the baseline):

    events    7-day share of world conflict events inside the chokepoint box
              (GDELT). Baseline: previous 365 days, excluding the last 30.
    severity  7-day mean Goldstein score in the box (lower = more hostile).
              Only used with >= MIN_EVENTS events in the window.
    traffic   latest PUBLISHED week of tanker transits vs the median of the
              same weeks (±4) of the previous year (year-over-year; earlier years if last year was a crisis), using only normal weeks (PortWatch). Weeks already at or below
              ELEVATED_DROP are left out of the baseline, so a long crisis does
              not become the new normal. Uses only data that was public on that
              day (weekly Tuesday release, data through Sunday), so backtests
              do not peek into the future.
    market    global context, same for all chokepoints: 20-day change of a
              tanker-equity basket (FRO, DHT, INSW) and the Brent–WTI spread.
    sentiment NewsData/VADER — weight 0 until 90 days of history exist.

Score = weighted mean of available component z-scores (positive = stress).

Status:
    disrupted  traffic at or below DISRUPTED_DROP of baseline (measured)
    elevated   traffic at or below ELEVATED_DROP of baseline, or
               score >= ELEVATED_SCORE, or
               events z >= EVENTS_ALERT with hostile severity (z >= SEVERITY_ALERT)
    normal     otherwise

Writes to Neo4j:
    (Chokepoint)-[:SIGNAL]->(Disruption {date, ...components, score, status})

Run from project root:
    python scripts/compute_disruption_signal.py              # compute + write
    python scripts/compute_disruption_signal.py --backtest   # report only, no writes
"""

import os
import sys
from datetime import datetime, timedelta, UTC

import numpy as np
import pandas as pd
from dotenv import load_dotenv
from neo4j import GraphDatabase

load_dotenv()

URI      = os.getenv("NEO4J_URI")
USER     = os.getenv("NEO4J_USERNAME")
PASSWORD = os.getenv("NEO4J_PASSWORD")

# ── Parameters (documented, tuned by backtest) ────────────────────────────────
WEIGHTS = {"events": 0.35, "severity": 0.15, "traffic": 0.35, "market": 0.15}
EVENT_WINDOW     = 7      # days
EVENT_BASELINE   = 365    # days
EVENT_GAP        = 30     # most recent days excluded from the baseline
MIN_BASELINE     = 180    # days of baseline needed before a z-score is valid
MIN_EVENTS       = 20     # events in window needed to use severity
SEASON_YEARS     = 3      # traffic baseline: same weeks last year (falls back up to 3 years)
SEASON_WEEKS     = 4      # ± weeks around the same calendar week
MIN_SEASON_WEEKS = 6      # normal weeks (of 9) needed for a valid traffic baseline
MARKET_WINDOW    = 20     # trading days
ELEVATED_SCORE   = 2.0
EVENTS_ALERT     = 3.0
SEVERITY_ALERT   = 0.5    # events alert also needs more hostile than usual
ELEVATED_DROP    = 0.75   # traffic at or below 75% of baseline
DISRUPTED_DROP   = 0.50   # traffic at or below 50% of baseline
START            = "2023-08-01"   # first date with a full event baseline

# Event boxes that measure city news rather than the chokepoint itself.
# Bosphorus: the box is Istanbul (e.g. the 2025 protests). Black Sea attacks
# hit ports, not the strait — they reach the strait via Port→Chokepoint links
# (step 6), and show up here through traffic.
EVENTS_DISABLED  = {"chk_bosphorus"}


def robust_z(value, history):
    h = history.dropna()
    if len(h) < 10 or pd.isna(value):
        return np.nan
    med = h.median()
    mad = (h - med).abs().median() * 1.4826
    if mad == 0:
        mad = h.std() or 1.0
    return (value - med) / mad


# ── Load ──────────────────────────────────────────────────────────────────────
def load(driver):
    with driver.session() as s:
        events = pd.DataFrame(s.run("""
            MATCH (e:EventDay) RETURN e.chokepoint_id AS cp, toString(e.date) AS date,
                   e.events AS events, e.conflict_events AS conflict,
                   e.global_events AS global, e.avg_goldstein AS goldstein
        """).data())
        # Danish Straits: PortWatch sees only the Øresund → use the Baltic-port
        # estimate (build_danish_estimate.py); the ratio logic is unit-free.
        traffic = pd.DataFrame(s.run("""
            MATCH (w:TransitWeek) WHERE w.chokepoint_id <> 'chk_danish'
            RETURN w.chokepoint_id AS cp, toString(w.week_start) AS week_start,
                   w.n_tanker AS n_tanker
            UNION ALL
            MATCH (t:TransitEstimateWeek {chokepoint_id: 'chk_danish'})
            RETURN t.chokepoint_id AS cp, toString(t.week_start) AS week_start,
                   t.cargo_tanker_t AS n_tanker
        """).data())
        market = pd.DataFrame(s.run("""
            MATCH (m:MarketDay) RETURN m.symbol AS symbol, toString(m.date) AS date,
                   m.close AS close
        """).data())
    events["date"] = pd.to_datetime(events["date"])
    traffic["week_start"] = pd.to_datetime(traffic["week_start"])
    market["date"] = pd.to_datetime(market["date"])
    return events, traffic, market


# ── Components ────────────────────────────────────────────────────────────────
def event_components(ev, days):
    """ev: one chokepoint's EventDay rows. Missing GDELT days stay NaN (gaps)."""
    ev = ev.set_index("date").reindex(pd.date_range(ev["date"].min(), days[-1]))
    conflict = ev["conflict"].rolling(EVENT_WINDOW, min_periods=5).sum()
    world    = ev["global"].rolling(EVENT_WINDOW, min_periods=5).sum()
    share    = np.log((conflict + 1) / world)
    n_ev     = ev["events"].rolling(EVENT_WINDOW, min_periods=5).sum()
    gold     = (ev["goldstein"] * ev["events"]).rolling(EVENT_WINDOW, min_periods=5).sum() / n_ev
    gold     = gold.where(n_ev >= MIN_EVENTS)

    out = []
    for d in days:
        base = slice(d - timedelta(days=EVENT_GAP + EVENT_BASELINE),
                     d - timedelta(days=EVENT_GAP + 1))
        hs, hg = share[base], gold[base]
        ez = robust_z(share.get(d), hs) if hs.notna().sum() >= MIN_BASELINE else np.nan
        sz = -robust_z(gold.get(d), hg) if hg.notna().sum() >= 60 else np.nan  # hostile → positive
        out.append((ez, sz, n_ev.get(d)))
    return pd.DataFrame(out, index=days, columns=["events_z", "severity_z", "events_7d"])


def published_through(d):
    """Last Sunday covered by the PortWatch release that was public on day d."""
    last_tuesday = d - timedelta(days=(d.weekday() - 1) % 7)
    return last_tuesday - timedelta(days=2)


def traffic_components(tw, days):
    tw = tw.sort_values("week_start").set_index("week_start")["n_tanker"]

    # Walk forward week by week; a week joins the baseline only if it was normal.
    # Seasonal: compare with the same time of year (± SEASON_WEEKS) in the
    # previous SEASON_YEARS years — tanker traffic has strong seasonality.
    normal = pd.Series(True, index=tw.index)
    ratio_w, z_w = pd.Series(np.nan, index=tw.index), pd.Series(np.nan, index=tw.index)
    for wk in tw.index:
        # Year-over-year: nearest previous year with enough normal weeks
        hist = pd.Series(dtype=float)
        for y in range(1, SEASON_YEARS + 1):
            centre = wk - pd.DateOffset(years=y)
            idx = tw.index[(tw.index >= centre - timedelta(weeks=SEASON_WEEKS)) &
                           (tw.index <= centre + timedelta(weeks=SEASON_WEEKS))]
            cand = tw[idx][normal[idx]]
            if len(cand) >= MIN_SEASON_WEEKS:
                hist = cand
                break
        if len(hist) < MIN_SEASON_WEEKS:
            continue
        med = hist.median()
        ratio_w[wk] = tw[wk] / med if med > 0 else np.nan
        z_w[wk] = -robust_z(np.log(tw[wk] + 1), np.log(hist + 1))   # drop → positive
        normal[wk] = not (ratio_w[wk] <= ELEVATED_DROP)

    out = []
    for d in days:
        avail = tw.index[tw.index + timedelta(days=6) <= published_through(d)]
        if len(avail) == 0 or pd.isna(ratio_w[avail[-1]]):
            out.append((np.nan, np.nan, pd.NaT))
            continue
        wk = avail[-1]
        out.append((ratio_w[wk], z_w[wk], wk + timedelta(days=6)))
    return pd.DataFrame(out, index=days, columns=["traffic_ratio", "traffic_z", "traffic_asof"])


def market_component(mk, days):
    px = mk.pivot_table(index="date", columns="symbol", values="close").sort_index().ffill()
    basket = np.log(px[["FRO", "DHT", "INSW"]]).mean(axis=1)
    chg = basket.diff(MARKET_WINDOW)
    spread = px["BZ=F"] - px["CL=F"]
    out = []
    for d in days:
        c, s = chg[:d], spread[:d]
        if len(c) < 260:
            out.append(np.nan)
            continue
        zc = robust_z(c.iloc[-1], c.iloc[-260:-1])
        zs = robust_z(s.iloc[-1], s.iloc[-260:-1])
        out.append(np.nanmean([zc, zs]))
    return pd.Series(out, index=days, name="market_z")


def combine(df):
    comps = {"events": "events_z", "severity": "severity_z",
             "traffic": "traffic_z", "market": "market_z"}
    num = sum(df[c].clip(-6, 6).fillna(0) * WEIGHTS[k] for k, c in comps.items())
    den = sum(df[c].notna() * WEIGHTS[k] for k, c in comps.items())
    df["score"] = (num / den).where(den > 0)
    events_alert = (df["events_z"] >= EVENTS_ALERT) & (df["severity_z"] >= SEVERITY_ALERT)
    df["status"] = np.select(
        [df["traffic_ratio"] <= DISRUPTED_DROP,
         (df["traffic_ratio"] <= ELEVATED_DROP) | (df["score"] >= ELEVATED_SCORE) | events_alert],
        ["disrupted", "elevated"], default="normal")
    return df


def compute(events, traffic, market, start=START):
    end = events["date"].max()
    days = pd.date_range(start, end)
    mkt = market_component(market, days)
    frames = []
    for cp in sorted(events["cp"].unique()):
        e = event_components(events[events["cp"] == cp], days)
        if cp in EVENTS_DISABLED:
            e[["events_z", "severity_z"]] = np.nan
        t = traffic_components(traffic[traffic["cp"] == cp], days)
        df = e.join(t).join(mkt)
        df["chokepoint_id"] = cp
        frames.append(combine(df))
    return pd.concat(frames).rename_axis("date").reset_index()


# ── Backtest report ───────────────────────────────────────────────────────────
EPISODES = [
    ("chk_bab",    "Red Sea attacks begin (Galaxy Leader, 19 Nov 2023)", "2023-11-05", "2024-01-31"),
    ("chk_suez",   "Suez diversions follow Red Sea attacks",             "2023-11-05", "2024-01-31"),
    ("chk_hormuz", "Iran war: US-Israeli strikes from 28 Feb 2026",      "2026-02-15", "2026-04-15"),
    ("chk_panama", "Panama drought restrictions (2023–24)",              "2023-08-01", "2024-03-31"),
]
CALM = ["chk_malacca", "chk_gibraltar", "chk_lombok", "chk_cape", "chk_danish", "chk_bosphorus"]


def backtest(sig):
    pd.set_option("display.width", 160)
    for cp, label, a, b in EPISODES:
        s = sig[(sig.chokepoint_id == cp) & sig.date.between(a, b)].set_index("date")
        print(f"\n=== {label} [{cp}]")
        first = {st: s.index[s.status == st].min() for st in ("elevated", "disrupted")}
        print(f"  first elevated: {first['elevated'].date() if pd.notna(first['elevated']) else '—'}"
              f"   first disrupted: {first['disrupted'].date() if pd.notna(first['disrupted']) else '—'}")
        weekly = s.resample("W-SUN").last()[
            ["events_z", "severity_z", "traffic_ratio", "traffic_asof", "market_z", "score", "status"]]
        print(weekly.round(2).to_string())

    print("\n=== Calm-period false alarms (share of days not 'normal', 2024-03 → 2026-01)")
    calm = sig[sig.date.between("2024-03-01", "2026-01-31")]
    for cp in sorted(sig.chokepoint_id.unique()):
        c = calm[calm.chokepoint_id == cp]
        print(f"  {cp:15} elevated {(c.status == 'elevated').mean():5.1%}   "
              f"disrupted {(c.status == 'disrupted').mean():5.1%}")


# ── Write ─────────────────────────────────────────────────────────────────────
def write_to_neo4j(driver, sig):
    loaded_at = datetime.now(UTC).isoformat()
    cols = ["chokepoint_id", "date", "events_z", "severity_z", "events_7d",
            "traffic_ratio", "traffic_z", "traffic_asof", "market_z", "score", "status"]
    df = sig[cols].copy()
    df["date"] = df["date"].dt.strftime("%Y-%m-%d")
    df["traffic_asof"] = df["traffic_asof"].dt.strftime("%Y-%m-%d")
    df = df.astype(object).where(df.notna(), None)
    with driver.session() as session:
        session.run("""
            CREATE CONSTRAINT disruption_key IF NOT EXISTS
            FOR (n:Disruption) REQUIRE (n.chokepoint_id, n.date) IS UNIQUE
        """)
        session.execute_write(lambda tx: tx.run("""
            UNWIND $rows AS row
            MATCH (c:Chokepoint {id: row.chokepoint_id})
            MERGE (s:Disruption {chokepoint_id: row.chokepoint_id, date: date(row.date)})
            MERGE (c)-[:SIGNAL]->(s)
            SET s.events_z      = row.events_z,
                s.severity_z    = row.severity_z,
                s.events_7d     = row.events_7d,
                s.traffic_ratio = row.traffic_ratio,
                s.traffic_z     = row.traffic_z,
                s.traffic_asof  = CASE WHEN row.traffic_asof IS NULL THEN NULL
                                       ELSE date(row.traffic_asof) END,
                s.market_z      = row.market_z,
                s.score         = row.score,
                s.status        = row.status,
                s.loaded_at     = $loaded_at
        """, rows=df.to_dict("records"), loaded_at=loaded_at))
    print(f"  {len(df)} Disruption nodes upserted")


def main():
    driver = GraphDatabase.driver(URI, auth=(USER, PASSWORD))
    try:
        print("Loading inputs from Neo4j...")
        events, traffic, market = load(driver)
        sig = compute(events, traffic, market)
        if "--backtest" in sys.argv:
            backtest(sig)
            return
        write_to_neo4j(driver, sig)
        latest = sig[sig.date == sig.date.max()]
        print(latest[["chokepoint_id", "score", "status"]].round(2).to_string(index=False))
    finally:
        driver.close()


if __name__ == "__main__":
    main()
