"""
build_routes.py
Which chokepoints a country-to-country crude flow can pass — stated only as
far as geography makes it certain.

Free data cannot tell which way a given tanker goes on the open sea (that
needs commercial cargo tracking). So each flow gets its set of realistic
route OPTIONS, and from them:
    route_certain[]   chokepoints on every option   (e.g. Kuwait → India: Hormuz)
    route_possible[]  chokepoints on some option    (e.g. Gulf → Europe: Suez or Cape)
No percentages are claimed.

How options are found:
  - Where crude leaves: exporters that ship from more than one coast use a
    sourced list of their crude export terminals (EXPORT_TERMINALS, with the
    source of each). Every other exporter ships from one coast, so its main
    tanker export port (PortWatch) stands for it.
  - Where crude arrives: crude goes to refineries, so the importer's refinery
    ports (Refinery-[:SUPPLIED_VIA]->Port, refineries ≥ MIN_REFINERY_BPD,
    largest MAX_PORTS); if none, its main tanker import port.
  - For each exporter-port → importer-port pair: the shortest sea route
    (searoute, Apache-2.0, Eurostat MARNET network), plus the route avoiding
    Suez (round the Cape) when the shortest uses Suez and the detour is no
    longer than MAX_DETOUR × the shortest — the one open-sea alternative
    tankers really use at scale (ship size, Red Sea risk).
  - Malacca ↔ Lombok are interchangeable for East Asia (very large tankers
    use Lombok), so any option through Malacca also appears via Lombok.
  - Pipeline pairs (PIPELINE_PAIRS) have no sea route.

Current status of a chokepoint (e.g. the Red Sea since 2023) is not decided
here: it comes from measured traffic in the disruption signal and returns to
normal automatically when traffic does.

Writes to Neo4j, on every (Country)-[:TRADES]->(Country):
    route_options[]   one string per option, chokepoint ids joined by '|'
    route_certain[], route_possible[], route_method, route_inferred = true

Run from project root (after load_ports.py and load_trade_flows.py):
    python scripts/build_routes.py [--dry-run]
"""

import glob
import os
import sys
from datetime import datetime, UTC
from functools import lru_cache

import pandas as pd
import searoute as sr
from dotenv import load_dotenv
from neo4j import GraphDatabase

sys.path.insert(0, os.path.dirname(__file__))
from build_links import sea_exit  # noqa: E402

load_dotenv()

URI      = os.getenv("NEO4J_URI")
USER     = os.getenv("NEO4J_USERNAME")
PASSWORD = os.getenv("NEO4J_PASSWORD")

RAW_PORTS  = "data/raw/portwatch/ports"           # full per-country HDX files (load_ports.py)
PORTS_DB   = "data/raw/portwatch/ports_db.csv"
MIN_REFINERY_BPD = 100_000
MAX_PORTS  = 8
MAX_DETOUR = 2.0

PASSAGES = {"ormuz": "chk_hormuz", "malacca": "chk_malacca", "suez": "chk_suez",
            "babalmandab": "chk_bab", "gibraltar": "chk_gibraltar", "panama": "chk_panama",
            "bosporus": "chk_bosphorus", "south_africa": "chk_cape"}
LOMBOK = (-9.2, -8.0, 115.5, 116.2)                 # lat/lon box
BASE   = ["northwest"]                              # searoute default restriction
DETOURS = [["suez"]]

# Crude export terminals of exporters with more than one coast (or that export
# through another country). years = (first, last) the terminal served crude exports.
EIA = "https://www.eia.gov/international/analysis/country/"
EXPORT_TERMINALS = {
    "RUS": [("Primorsk", 60.337, 28.731, None, EIA + "RUS"),
            ("Ust-Luga", 59.683, 28.406, None, EIA + "RUS"),
            ("Novorossiysk", 44.723, 37.809, None, EIA + "RUS"),
            ("Kozmino", 42.730, 133.080, None, EIA + "RUS")],
    "SAU": [("Ras Tanura", 26.672, 50.123, None, "https://en.wikipedia.org/wiki/Ras_Tanura"),
            ("Juaymah", 26.803, 49.977, None, "https://en.wikipedia.org/wiki/Ras_Tanura"),
            ("Yanbu", 23.951, 38.272, None, EIA + "SAU")],
    "ARE": [("Jebel Dhanna", 24.127, 52.710, None, EIA + "ARE"),
            ("Fujairah", 25.200, 56.359, None, EIA + "ARE")],
    "IRQ": [("Al Basrah Oil Terminal", 29.680, 48.810, None, EIA + "IRQ"),
            ("Ceyhan (Kirkuk–Ceyhan pipeline)", 36.880, 35.930, (2019, 2023), EIA + "IRQ")],
    "IRN": [("Kharg Island", 29.243, 50.335, None, EIA + "IRN")],
    "USA": [("Corpus Christi", 27.841, -97.380, None, "https://www.eia.gov/todayinenergy/detail.php?id=36932"),
            ("Houston", 29.720, -95.140, None, "https://www.eia.gov/todayinenergy/detail.php?id=36932")],
    "CAN": [("Westridge (Vancouver)", 49.290, -123.029, None,
             "https://www.cer-rec.gc.ca/en/data-analysis/energy-markets/market-snapshots/2025/"
             "market-snapshot-trans-mountain-expansion-eases-pipeline-constraints-and-increases-"
             "exports-to-overseas-markets.html"),
            ("Whiffen Head (Newfoundland)", 47.789, -54.000, None,
             "https://www.gov.nl.ca/em/energy/petroleum/processing-and-transportation/")],
    "KAZ": [("CPC terminal, Novorossiysk", 44.650, 37.750, None,
             "https://en.wikipedia.org/wiki/Caspian_Pipeline_Consortium")],
    "AZE": [("Ceyhan (BTC pipeline)", 36.880, 35.930, None, EIA + "AZE")],
}
PIPELINE_PAIRS = {("CAN", "USA"), ("USA", "CAN"), ("KAZ", "CHN"), ("RUS", "BLR"),
                  ("RUS", "HUN"), ("RUS", "SVK"), ("RUS", "CZE"), ("KAZ", "RUS")}

FAILED = []


def all_ports(year):
    """Tanker export/import tonnes for every port in the downloaded country files."""
    frames = []
    for f in glob.glob(f"{RAW_PORTS}/*.csv"):
        d = pd.read_csv(f, usecols=["date", "portid", "export_tanker", "import_tanker"])
        d = d[d["date"].astype(str).str.startswith(str(year))]
        frames.append(d.groupby("portid")[["export_tanker", "import_tanker"]].sum())
    t = pd.concat(frames).rename(columns={"export_tanker": "exp_t", "import_tanker": "imp_t"})
    db = pd.read_csv(PORTS_DB, encoding="utf-8-sig")[["portid", "portname", "ISO3", "lat", "lon"]]
    return (db.merge(t, left_on="portid", right_index=True)
              .rename(columns={"portid": "pid", "portname": "name", "ISO3": "iso3"}))


def export_points(ports, iso3, year):
    if iso3 in EXPORT_TERMINALS:
        return [(round(lon, 3), round(lat, 3)) for _, lat, lon, years, _ in EXPORT_TERMINALS[iso3]
                if years is None or years[0] <= year <= years[1]]
    p = ports[(ports["iso3"] == iso3) & (ports["exp_t"] > 0)].nlargest(1, "exp_t")
    return [(round(r.lon, 3), round(r.lat, 3)) for r in p.itertuples()]


def import_points(ports, refinery_ports, iso3):
    r = refinery_ports[refinery_ports["iso3"] == iso3].nlargest(MAX_PORTS, "cap")
    if r.empty:
        r = ports[(ports["iso3"] == iso3) & (ports["imp_t"] > 0)].nlargest(1, "imp_t")
    return [(round(x.lon, 3), round(x.lat, 3)) for x in r.itertuples()]


@lru_cache(maxsize=None)
def route(origin, dest, avoid=()):
    """(length, frozenset of chokepoints) of the shortest route, or None."""
    try:
        r = sr.searoute(list(origin), list(dest), return_passages=True,
                        restrictions=BASE + list(avoid))
    except Exception as e:                       # rare searoute edge cases
        FAILED.append((origin, dest, avoid, repr(e)[:60]))
        return None
    hits = {PASSAGES[p] for p in r.properties.get("traversed_passages", []) if p in PASSAGES}
    coords = r.geometry["coordinates"]
    if any(LOMBOK[0] <= lat <= LOMBOK[1] and LOMBOK[2] <= lon <= LOMBOK[3] for lon, lat in coords):
        hits.add("chk_lombok")
    baltic = [(sea_exit(lon, lat, "DNK") or ("",))[0] == "chk_danish" for lon, lat in coords]
    if any(baltic) and not all(baltic):
        hits.add("chk_danish")
    return r.properties.get("length", 0), frozenset(hits)


def pair_options(o, d):
    if o == d:
        return {frozenset()}
    best = route(o, d)
    if best is None:
        return set()
    options = {best[1]}
    for avoid in DETOURS:
        if any(PASSAGES[a] in best[1] for a in avoid):
            alt = route(o, d, tuple(avoid))
            if alt and alt[0] <= MAX_DETOUR * best[0]:
                options.add(alt[1])
    for opt in list(options):                    # Malacca ↔ Lombok
        if "chk_malacca" in opt:
            options.add((opt - {"chk_malacca"}) | {"chk_lombok"})
    return options


def flow_options(ports, refinery_ports, exp, imp, year):
    if (exp, imp) in PIPELINE_PAIRS:
        return None, "pipeline"
    a, b = export_points(ports, exp, year), import_points(ports, refinery_ports, imp)
    if not a or not b:
        return None, "no port data"
    options = set()
    for o in a:
        for d in b:
            options |= pair_options(o, d)
    if not options:
        return None, "no route found"
    return options, "sea route options (geography)"


def summarise(options):
    certain = set.intersection(*[set(o) for o in options])
    possible = set.union(*[set(o) for o in options]) - certain
    opts = sorted("|".join(sorted(o)) for o in options)
    return opts, sorted(certain), sorted(possible)


def load(driver):
    ports = all_ports(datetime.now(UTC).year - 1)
    with driver.session() as s:
        flows = pd.DataFrame(s.run("""
            MATCH (a:Country)-[t:TRADES]->(b:Country)
            RETURN a.iso3 AS exp, b.iso3 AS imp, t.year AS year
        """).data())
        refinery_ports = pd.DataFrame(s.run("""
            MATCH (f:Refinery)-[:SUPPLIED_VIA]->(p:Port)
            WHERE f.capacity_bpd >= $min
            RETURN p.portid AS pid, p.iso3 AS iso3, p.lat AS lat, p.lon AS lon,
                   sum(f.capacity_bpd) AS cap
        """, min=MIN_REFINERY_BPD).data())
    return ports, flows, refinery_ports


def build(ports, flows, refinery_ports):
    rows, cache = [], {}
    for f in flows.itertuples():
        key = (f.exp, f.imp, tuple(export_points(ports, f.exp, f.year)))
        if key not in cache:
            options, method = flow_options(ports, refinery_ports, f.exp, f.imp, f.year)
            cache[key] = (summarise(options) if options else ([], [], [])), method
        (opts, certain, possible), method = cache[key]
        rows.append({"exp": f.exp, "imp": f.imp, "year": int(f.year), "options": opts,
                     "certain": certain, "possible": possible, "method": method})
    return pd.DataFrame(rows)


def write_to_neo4j(driver, routes):
    now = datetime.now(UTC).isoformat()
    with driver.session() as s:
        s.execute_write(lambda tx: tx.run("""
            UNWIND $rows AS r
            MATCH (:Country {iso3: r.exp})-[t:TRADES {year: r.year}]->(:Country {iso3: r.imp})
            SET t.route_options = r.options, t.route_certain = r.certain,
                t.route_possible = r.possible, t.route_method = r.method,
                t.route_inferred = true, t.route_built_at = $now
        """, rows=routes.to_dict("records"), now=now))
    print(f"  route options written for {len(routes)} trade flows")


def main():
    driver = GraphDatabase.driver(URI, auth=(USER, PASSWORD))
    try:
        ports, flows, refinery_ports = load(driver)
        routes = build(ports, flows, refinery_ports)
        print(f"{len(routes)} trade flows: {routes['method'].value_counts().to_dict()}")
        if FAILED:
            print(f"  {len(FAILED)} port-to-port routes could not be computed (skipped)")
        if "--dry-run" in sys.argv:
            return routes
        write_to_neo4j(driver, routes)
    finally:
        driver.close()
    print("Done.")


if __name__ == "__main__":
    main()
