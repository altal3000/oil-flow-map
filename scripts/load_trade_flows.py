"""
load_trade_flows.py
Country-to-country crude oil trade (HS 2709), yearly, with a fixed source
hierarchy and provenance on every value (see docs/data_plan.md §1a).

Source hierarchy (applied mechanically):
    1. Imports into the US  → EIA crude imports by origin (official US energy
                               statistics; barrels converted to tonnes)
    2. Other imports        → importer's own customs report (UN Comtrade)
    3. Importer silent      → exporter's report of exports to it
                               (UN Comtrade "mirror" flow)
Sources are never averaged.

Conversion: 7.33 barrels per tonne (standard average for crude; actual
varies ~±3% by grade).

Which countries are asked: each year, two calls get every reporter's total
crude imports and exports; the TOP_REPORTERS largest traders are then asked
for their partner detail, BATCH reporters per call. Their reports name all
partners, so smaller countries are still covered (2024 check: top 40 = 99%
of reported volume, top 60 = 100%). Keeps the keyless quota far away.

Raw layer (as received, gitignored):
    data/raw/comtrade/{year}/{M|X}_world.json      totals per reporter
    data/raw/comtrade/{year}/{M|X}_partners.json   partner detail, top reporters
    data/raw/eia/us_crude_imports_{year}.json

Writes to Neo4j:
    (Country)-[:TRADES {year, volume_t, value_usd, source, method}]->(Country)
    Missing Country nodes are created (iso3 + name from Comtrade reference).

Modes:
    (default)                 latest 2 years (Comtrade revises recent data)
    --years 2019-2025         explicit range (one-time history load)
    --dry-run                 fetch + build, print summary, no Neo4j writes

Run from project root:
    python scripts/load_trade_flows.py [--years 2019-2025] [--dry-run]
"""

import json
import os
import random
import re
import sys
import time
from collections import defaultdict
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

COMTRADE_URL = "https://comtradeapi.un.org/public/v1/preview/C/A/HS"
REPORTERS_URL = "https://comtradeapi.un.org/files/v1/app/reference/Reporters.json"
PARTNERS_URL = "https://comtradeapi.un.org/files/v1/app/reference/partnerAreas.json"
EIA_URL      = "https://api.eia.gov/v2/crude-oil-imports/data/"
RAW_DIR      = Path("data/raw")

HS_CRUDE      = "2709"
BBL_PER_TONNE = 7.33
USA           = "USA"
PAUSE         = 2.0      # seconds between Comtrade calls (keyless preview throttles hard)
MAX_RETRIES   = 8
ROW_CAP       = 500      # preview returns at most 500 rows per call
TOP_REPORTERS = 60
# EIA origin names that differ from Comtrade's names
EIA_NAME_FIX  = {"united kingdom": "GBR", "united states": "USA", "russia": "RUS",
                 "venezuela": "VEN", "congo (brazzaville)": "COG",
                 "congo (kinshasa)": "COD", "south korea": "KOR", "vietnam": "VNM",
                 "turkey": "TUR", "brunei": "BRN", "cote d'ivoire (ivory coast)": "CIV",
                 "equatorial guinea": "GNQ", "bolivia": "BOL", "iran": "IRN",
                 "congo-brazzaville": "COG", "congo-kinshasa": "COD",
                 "the bahamas": "BHS", "cote d'ivoire": "CIV"}
BATCH         = 10       # reporters per call (split further if a call hits ROW_CAP)


# ── Fetch helpers ─────────────────────────────────────────────────────────────
QUOTA_WAITS = 12         # max quota pauses per call (keyless quota refills in minutes)


def get_json(url, params, label):
    quota_waits = 0
    attempt = 0
    while attempt < MAX_RETRIES:
        try:
            resp = requests.get(url, params=params, timeout=(10, 90))
            m = re.search(r"replenished in (\d+):(\d+):(\d+)", resp.text) \
                if resp.status_code == 403 else None
            if m and quota_waits < QUOTA_WAITS:      # call-volume quota: wait it out
                h, mi, se = map(int, m.groups())
                wait = h * 3600 + mi * 60 + se + 5
                quota_waits += 1
                print(f"    {label}: quota pause {wait}s ({quota_waits}/{QUOTA_WAITS})")
                time.sleep(wait)
                continue
            if resp.status_code in (429, 500, 502, 503, 504):
                raise requests.HTTPError(f"HTTP {resp.status_code}")
            resp.raise_for_status()
            return resp.json()
        except (requests.RequestException, ValueError) as e:
            wait = min(300, 10 * 2 ** attempt) + random.uniform(0, 5)
            attempt += 1
            print(f"    {label}: attempt {attempt}/{MAX_RETRIES} failed ({e}), "
                  f"retrying in {wait:.0f}s")
            time.sleep(wait)
    raise RuntimeError(f"{label}: retries exhausted")


def cached(path, fetch):
    """Raw layer: reuse a saved response if present, else fetch and save."""
    if path.exists():
        return json.loads(path.read_text())
    data = fetch()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data))
    return data


def reference():
    rep = requests.get(REPORTERS_URL, timeout=60).json()["results"]
    par = requests.get(PARTNERS_URL, timeout=60).json()["results"]
    reporters = {r["reporterCode"]: r["reporterCodeIsoAlpha3"] for r in rep
                 if not r.get("isGroup") and r.get("reporterCodeIsoAlpha3")}
    # Real countries only: skips groups and placeholders such as "Areas, nes" (_X)
    partners = {p["PartnerCode"]: (p.get("PartnerCodeIsoAlpha3"), p["PartnerDesc"],
                                   p.get("PartnerCodeIsoAlpha2"))
                for p in par if not p.get("isGroup")
                and re.fullmatch(r"[A-Z]{3}", p.get("PartnerCodeIsoAlpha3") or "")}
    return reporters, partners


def comtrade_call(year, flow, label, **filters):
    time.sleep(PAUSE)
    data = get_json(COMTRADE_URL, {"cmdCode": HS_CRUDE, "flowCode": flow,
                                   "period": year, **filters}, label)
    if data.get("error"):
        raise RuntimeError(f"Comtrade error: {data['error']}")
    return data.get("data") or []


def comtrade_partners(year, flow, codes):
    """Partner detail for many reporters; batches split in half if they hit the cap."""
    rows, queue = [], [codes[i:i + BATCH] for i in range(0, len(codes), BATCH)]
    while queue:
        batch = queue.pop(0)
        got = comtrade_call(year, flow, f"Comtrade {flow} {year} {batch[0]}+{len(batch) - 1}",
                            reporterCode=",".join(map(str, batch)))
        if len(got) >= ROW_CAP:
            if len(batch) == 1:
                raise RuntimeError(f"{flow} {batch[0]} {year}: single reporter hit row cap")
            queue += [batch[:len(batch) // 2], batch[len(batch) // 2:]]
            continue
        rows += got
    return rows


def comtrade_year(year, reporters, refresh):
    """Pick the largest traders from world totals, then fetch their partner detail."""
    d = RAW_DIR / "comtrade" / str(year)
    if refresh:
        for f in d.glob("*.json"):
            f.unlink()
    size = defaultdict(float)
    for flow in ("M", "X"):
        for r in cached(d / f"{flow}_world.json",
                        lambda: comtrade_call(year, flow, f"Comtrade {flow} {year} totals",
                                              partnerCode=0)):
            if r["reporterCode"] in reporters:
                size[r["reporterCode"]] += r.get("netWgt") or 0
    top = sorted(size, key=lambda c: -size[c])[:TOP_REPORTERS]
    if not top:
        return [], []
    m = cached(d / "M_partners.json", lambda: comtrade_partners(year, "M", top))
    x = cached(d / "X_partners.json", lambda: comtrade_partners(year, "X", top))
    return m, x


def eia_us_imports(year, refresh):
    path = RAW_DIR / "eia" / f"us_crude_imports_{year}.json"
    if refresh and path.exists():
        path.unlink()

    def fetch():
        rows, offset = [], 0
        while True:
            data = get_json(EIA_URL, [("api_key", EIA_KEY), ("frequency", "annual"),
                                      ("data[0]", "quantity"), ("start", str(year)),
                                      ("end", str(year)), ("facets[destinationType][]", "US"),
                                      ("facets[originType][]", "CTY"),
                                      ("offset", offset), ("length", 5000)], f"EIA {year}")
            batch = data["response"]["data"]
            rows += batch
            offset += len(batch)
            if len(batch) < 5000:
                return rows
    return cached(path, fetch)


def volume_t(row):
    """Net weight in tonnes; falls back to quantity when it is in kg."""
    if row.get("netWgt"):
        return row["netWgt"] / 1000
    if row.get("qtyUnitCode") == 8 and row.get("qty"):
        return row["qty"] / 1000
    return None


# ── Build one year ────────────────────────────────────────────────────────────
def build_year(year, reporters, partners, refresh):
    iso_of = {code: iso for code, (iso, _, _) in partners.items()}
    flows = {}                       # (exporter, importer) → record
    importer_reported = set()

    m_rows, x_rows = comtrade_year(year, reporters, refresh)

    # 2. Importer reports
    for r in m_rows:
        iso, exp = reporters.get(r["reporterCode"]), iso_of.get(r["partnerCode"])
        if not iso or not exp or exp == iso:
            continue
        importer_reported.add(iso)
        flows[(exp, iso)] = {"volume_t": volume_t(r), "value_usd": r.get("primaryValue"),
                             "source": "UN Comtrade", "method": "importer_report"}

    # 3. Mirror: exporter reports, only for importers that reported nothing
    for r in x_rows:
        iso, imp = reporters.get(r["reporterCode"]), iso_of.get(r["partnerCode"])
        if not iso or not imp or imp == iso or imp in importer_reported or (iso, imp) in flows:
            continue
        flows[(iso, imp)] = {"volume_t": volume_t(r), "value_usd": r.get("primaryValue"),
                             "source": "UN Comtrade", "method": "mirror_exporter_report"}

    # 1. US: replace with EIA (official national energy statistics)
    for k in [k for k in flows if k[1] == USA]:
        del flows[k]
    by_origin = defaultdict(float)
    # EIA ids are FIPS codes (CTY_NI = Nigeria, not Nicaragua) → match by name
    name_to_iso3 = {name.lower(): iso3 for iso3, name, _ in partners.values()}
    name_to_iso3.update(EIA_NAME_FIX)
    unmatched = set()
    for r in eia_us_imports(year, refresh):
        iso = name_to_iso3.get(r["originName"].lower())
        if not iso:
            unmatched.add(r["originName"])
            continue
        by_origin[iso] += float(r["quantity"] or 0) * 1000        # thousand bbl → bbl
    for exp, bbl in by_origin.items():
        flows[(exp, USA)] = {"volume_t": bbl / BBL_PER_TONNE, "value_usd": None,
                             "source": "EIA", "method": "national_statistics_converted"}
    if unmatched:
        print(f"  {year}: EIA origins not matched to ISO3: {sorted(unmatched)}")

    df = pd.DataFrame([{"year": year, "exporter": e, "importer": i, **v}
                       for (e, i), v in flows.items()])
    print(f"  {year}: {len(df)} flows | importers reporting: {len(importer_reported)} | "
          f"methods: {df['method'].value_counts().to_dict()}")
    return df


# ── Load ──────────────────────────────────────────────────────────────────────
def write_to_neo4j(driver, df, partners):
    names = {iso: name for iso, name, _ in partners.values()}
    isos = sorted(set(df["exporter"]) | set(df["importer"]))
    loaded_at = datetime.now(UTC).isoformat()
    rows = df.astype(object).where(df.notna(), None).to_dict("records")
    with driver.session() as s:
        s.run("""
            UNWIND $rows AS r
            MERGE (c:Country {iso3: r.iso3})
            ON CREATE SET c.id = r.iso3, c.name = r.name, c.source = 'UN Comtrade reference'
        """, rows=[{"iso3": i, "name": names.get(i, i)} for i in isos])
        s.execute_write(lambda tx: tx.run("""
            UNWIND $rows AS r
            MATCH (a:Country {iso3: r.exporter}), (b:Country {iso3: r.importer})
            MERGE (a)-[t:TRADES {year: r.year}]->(b)
            SET t.volume_t = r.volume_t, t.value_usd = r.value_usd,
                t.source = r.source, t.method = r.method,
                t.commodity = 'crude oil (HS 2709)', t.loaded_at = $loaded_at
        """, rows=rows, loaded_at=loaded_at))
    print(f"  {len(rows)} TRADES relationships upserted ({len(isos)} countries)")


def parse_years():
    if "--years" in sys.argv:
        a, b = sys.argv[sys.argv.index("--years") + 1].split("-")
        return list(range(int(a), int(b) + 1))
    y = datetime.now(UTC).year
    return [y - 2, y - 1]


def main():
    years = parse_years()
    dry = "--dry-run" in sys.argv
    refresh = "--years" not in sys.argv      # default run re-pulls recent years
    print(f"Trade flows {years[0]}–{years[-1]}{' (dry run)' if dry else ''}")
    reporters, partners = reference()
    df = pd.concat([build_year(y, reporters, partners, refresh) for y in years])
    if dry:
        return df
    driver = GraphDatabase.driver(URI, auth=(USER, PASSWORD))
    try:
        write_to_neo4j(driver, df, partners)
    finally:
        driver.close()
    print("Done.")


if __name__ == "__main__":
    try:
        main()
    except RuntimeError as e:
        print(f"ERROR: {e}")
        sys.exit(1)
