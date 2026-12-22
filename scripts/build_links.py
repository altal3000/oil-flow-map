"""
build_links.py
Inferred links between infrastructure nodes. Every link carries
inferred = true, a method description and the evidence used, so the app
never presents an estimate as a fact.

Links built:
    (Refinery)-[:SUPPLIED_VIA {inferred, method, distance_km, port_tanker_calls_2y}]->(Port)
        nearest port in the same country within MAX_KM that has real tanker
        traffic (≥ MIN_TANKER_CALLS tanker calls, in or out, over the last
        104 weeks). Refineries without such a port get has_port_link = false:
        mostly pipeline-fed inland plants, but also coastal plants whose port
        shows no tracked tanker traffic (e.g. Iran, where ships switch off AIS).

Every run deletes and rebuilds the links it owns, so rule changes apply cleanly.

Run from project root (after load_refineries.py and load_ports.py):
    python scripts/build_links.py [--dry-run]
"""

import os
import sys
from datetime import datetime, UTC

import numpy as np
import pandas as pd
from dotenv import load_dotenv
from neo4j import GraphDatabase

load_dotenv()

URI      = os.getenv("NEO4J_URI")
USER     = os.getenv("NEO4J_USERNAME")
PASSWORD = os.getenv("NEO4J_PASSWORD")

MAX_KM           = 50
MIN_TANKER_CALLS = 26      # ≈ one tanker every 4 weeks over two years
RECENT_WEEKS     = 104
METHOD = (f"nearest same-country port within {MAX_KM} km with ≥{MIN_TANKER_CALLS} "
          f"tanker calls in the last {RECENT_WEEKS} weeks (PortWatch)")


def haversine_km(lat1, lon1, lat2, lon2):
    lat1, lon1, lat2, lon2 = map(np.radians, (lat1, lon1, lat2, lon2))
    a = np.sin((lat2 - lat1) / 2) ** 2 + np.cos(lat1) * np.cos(lat2) * np.sin((lon2 - lon1) / 2) ** 2
    return 6371 * 2 * np.arcsin(np.sqrt(a))


def load(driver):
    with driver.session() as s:
        ref = pd.DataFrame(s.run("""
            MATCH (f:Refinery)
            RETURN f.refinery_id AS rid, f.name AS name, f.iso3 AS iso3,
                   f.lat AS lat, f.lon AS lon, coalesce(f.capacity_bpd, 0) AS cap
        """).data())
        ports = pd.DataFrame(s.run("""
            MATCH (p:Port)
            OPTIONAL MATCH (p)-[:YEARLY]->(y:PortYear)
            WITH p, y ORDER BY y.year
            WITH p, reduce(c = [], x IN collect(y.tanker_calls) | c + x) AS calls
            RETURN p.portid AS pid, p.name AS pname, p.iso3 AS iso3, p.lat AS lat, p.lon AS lon,
                   reduce(t = 0, v IN calls[-$weeks..] | t + v) AS calls_2y
        """, weeks=RECENT_WEEKS).data())
    return ref, ports


def refinery_links(ref, ports):
    active = ports[ports["calls_2y"] >= MIN_TANKER_CALLS].reset_index(drop=True)
    d = haversine_km(ref.lat.values[:, None], ref.lon.values[:, None],
                     active.lat.values[None, :], active.lon.values[None, :])
    d = np.where(ref.iso3.values[:, None] == active.iso3.values[None, :], d, np.inf)
    best = d.argmin(axis=1)
    ref = ref.assign(km=d.min(axis=1), pid=active.pid.values[best],
                     pname=active.pname.values[best], calls_2y=active.calls_2y.values[best])
    ref["coastal"] = ref["km"] <= MAX_KM
    return ref


def write_to_neo4j(driver, links):
    now = datetime.now(UTC).isoformat()
    rows = [{"rid": r.rid, "pid": r.pid if r.coastal else None, "coastal": bool(r.coastal),
             "km": round(float(r.km), 1) if r.coastal else None,
             "calls": int(r.calls_2y) if r.coastal else None}
            for r in links.itertuples()]
    with driver.session() as s:
        def tx(t):
            t.run("MATCH (:Refinery)-[l:SUPPLIED_VIA]->(:Port) DELETE l")
            t.run("""
                UNWIND $rows AS r
                MATCH (f:Refinery {refinery_id: r.rid})
                SET f.has_port_link = r.coastal
                WITH f, r WHERE r.pid IS NOT NULL
                MATCH (p:Port {portid: r.pid})
                CREATE (f)-[:SUPPLIED_VIA {inferred: true, method: $method,
                         distance_km: r.km, port_tanker_calls_2y: r.calls, built_at: $now}]->(p)
            """, rows=rows, method=METHOD, now=now)
        s.execute_write(tx)
    print(f"  {sum(r['coastal'] for r in rows)} refinery→port links written")


def main():
    driver = GraphDatabase.driver(URI, auth=(USER, PASSWORD))
    try:
        ref, ports = load(driver)
        links = refinery_links(ref, ports)
        c = links[links.coastal]
        print(f"Refinery→port: {len(c)} of {len(links)} refineries linked, "
              f"{c.cap.sum() / links.cap.sum() * 100:.0f}% of world capacity; "
              f"{len(links) - len(c)} without a port link")
        if "--dry-run" in sys.argv:
            return links
        write_to_neo4j(driver, links)
    finally:
        driver.close()
    print("Done.")


if __name__ == "__main__":
    main()
