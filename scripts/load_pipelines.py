"""
load_pipelines.py
Crude oil pipelines from Global Energy Monitor's Global Oil Infrastructure
Tracker (GOIT), linked to the countries they cross and the sea ports they
reach.

Source:  GOIT Oil/NGL Pipelines, June 2026 release (+ July 2026 corrected map
         file). CC BY 4.0 — credit "Global Energy Monitor, Global Oil
         Infrastructure Tracker". Manual download (form) once per release into
         data/raw/gem/; this script picks the newest files there.

Which pipelines: operating oil (not NGL) pipelines that cross a border or
reach a sea port (an end within PORT_KM of a PortWatch port that has
tanker traffic; nearest port per pipeline end) — the ones that move crude between countries or around chokepoints —
plus the 10 strategic pipelines the app already tracks (always included,
whatever their status). GOIT lists segments; they are grouped by pipeline
name (capacity = largest segment, countries = all segments).

Writes to Neo4j:
    (OilPipeline {pipeline_id, name, status, capacity_bpd, countries[], owner,
                  parent, length_km, start_year, wiki, source, loaded_at})
    (OilPipeline)-[:CROSSES]->(Country)
    (OilPipeline)-[:CONNECTS {inferred, distance_km, method}]->(Port)
        nearest tanker port to a pipeline end, ≤ PORT_KM; plus sourced
        overrides where the terminal is offshore (PORT_OVERRIDES).
        The port ids are also stored on the pipeline (port_ids), so
        load_ports.py includes them without needing the GEM files.

New GEM release (manual, about once a year): download into data/raw/gem/,
then run load_pipelines.py → load_ports.py → load_pipelines.py (the second
run links the ports the first run asked load_ports to add).
    (Pipeline {id: 'pipe_…'})-[:SAME_AS]->(OilPipeline)
        the app's existing strategic pipeline nodes, unchanged otherwise
Separate label so the current app (which reads :Pipeline) is unaffected.

Run from project root:
    python scripts/load_pipelines.py [--dry-run]
"""

import glob
import json
import os
import re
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

GEM_DIR  = "data/raw/gem"
PORT_KM  = 15
LIVE     = {"operating"}

# App's strategic pipelines → GOIT pipeline name (regex, case-insensitive)
STRATEGIC = {
    "pipe_druzhba":          r"^Druzhba Oil Pipeline$",
    "pipe_btc":              r"Baku.Tbilisi.Ceyhan",
    "pipe_kirkuk_ceyhan":    r"^Kirkuk.Ceyhan Oil Pipeline$",
    "pipe_espo":             r"^Eastern Siberia.Pacific Ocean Oil Pipeline$",
    "pipe_sumed":            r"^Sumed",
    "pipe_cpc":              r"^Caspian Pipeline",
    "pipe_petroline":        r"^East.West Crude Oil Pipeline$",
    "pipe_baku_supsa":       r"^Baku.Supsa",
    "pipe_habshan_fujairah": r"Habshan.*Fujairah|Abu Dhabi Crude Oil",
    "pipe_keystone":         r"^Keystone Oil Pipeline$",
}


# Offshore loading terminals more than PORT_KM from PortWatch's port point
PORT_OVERRIDES = {
    "Caspian Pipeline": ("Novorossiysk", "CPC Marine Terminal (offshore buoys near Novorossiysk) — "
                         "https://www.cpc.ru/en/about/Pages/default.aspx"),
}

# GOIT country names that differ from the names on our Country nodes
NAME_FIX = {"bolivia": "BOL", "bosnia and herzegovina": "BIH", "brunei": "BRN",
            "czech republic": "CZE", "ethiopia": "ETH", "north korea": "PRK",
            "palestine": "PSE", "republic of the congo": "COG", "tanzania": "TZA",
            "türkiye": "TUR", "vietnam": "VNM", "yemen": "YEM"}


def newest(pattern):
    files = sorted(glob.glob(os.path.join(GEM_DIR, pattern)))
    if not files:
        raise RuntimeError(f"no {pattern} in {GEM_DIR} — download GOIT from globalenergymonitor.org")
    return files[-1]


def slug(name):
    return "gem_" + re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")


def num(v):
    v = pd.to_numeric(v, errors="coerce")
    return None if pd.isna(v) else float(v)


def endpoints(geom):
    """All line ends of a (Multi)LineString as (lon, lat)."""
    if not geom:
        return []
    lines = [geom["coordinates"]] if geom["type"] == "LineString" else geom["coordinates"]
    return [tuple(line[i][:2]) for line in lines if line for i in (0, -1)]


def haversine_km(lat1, lon1, lat2, lon2):
    lat1, lon1, lat2, lon2 = map(np.radians, (lat1, lon1, lat2, lon2))
    a = np.sin((lat2 - lat1) / 2) ** 2 + np.cos(lat1) * np.cos(lat2) * np.sin((lon2 - lon1) / 2) ** 2
    return 6371 * 2 * np.arcsin(np.sqrt(a))


def load_gem():
    table = pd.read_excel(newest("GEM-GOIT-Oil-NGL-Pipelines-*.xlsx"), sheet_name="Data")
    geo = json.load(open(newest("GEM-GOIT-Oil-NGL-Pipelines-*.geojson")))
    ends = {f["properties"]["ProjectID"]: endpoints(f["geometry"]) for f in geo["features"]}
    table["ends"] = table["ProjectID"].map(ends)
    return table


def load_ports_db():
    return pd.read_csv("data/raw/portwatch/ports_db.csv", encoding="utf-8-sig")


def load_names(driver):
    with driver.session() as s:
        names = {r["name"].lower(): r["iso3"] for r in s.run(
            "MATCH (c:Country) WHERE c.name IS NOT NULL RETURN c.name AS name, c.iso3 AS iso3")}
    names.update(NAME_FIX)
    return names


def group(table, names):
    oil = table[table["Fuel"] == "Oil"].copy()
    strategic_of = {}
    for pid, pat in STRATEGIC.items():
        for n in oil["PipelineName"].dropna().unique():
            if re.search(pat, n, re.I):
                strategic_of[n] = pid
    rows = []
    for name, g in oil.groupby("PipelineName"):
        live = g[g["Status"].isin(LIVE)]
        if live.empty and name not in strategic_of:
            continue
        use = live if not live.empty else g
        countries = sorted({c.strip() for v in use["CountriesOrAreas"].dropna()
                            for c in str(v).split(",") if c.strip()})
        caps = [num(v) for v in use["CapacityBOEd"]]
        caps = [c for c in caps if c]
        rows.append({
            "pipeline_id": slug(name), "name": name,
            "status": "operating" if not live.empty else g["Status"].mode().iat[0],
            "capacity_bpd": max(caps) if caps else None,
            "countries": countries,
            "iso3": sorted({names[c.lower()] for c in countries if c.lower() in names}),
            "owner": "; ".join(sorted({str(v) for v in use["Owner"].dropna()}))[:300] or None,
            "parent": "; ".join(sorted({str(v) for v in use["Parent"].dropna()}))[:300] or None,
            "length_km": num(use["LengthMergedKm"].apply(num).sum()),
            "start_year": num(use["StartYear1"].apply(num).min()),
            "wiki": next((str(v) for v in use["Wiki"].dropna()), None),
            "ends": [e for v in use["ends"].dropna() for e in v],
            "strategic_id": strategic_of.get(name),
        })
    return pd.DataFrame(rows)


def port_links(pipes, db):
    tk = db[db["vessel_count_tanker"] >= 1].reset_index(drop=True)
    by_name = dict(zip(tk["portname"], tk["portid"]))
    links = []
    for r in pipes.itertuples():
        if r.name in PORT_OVERRIDES:
            pname, src = PORT_OVERRIDES[r.name]
            links.append({"pipeline_id": r.pipeline_id, "pid": by_name[pname], "pname": pname,
                          "km": None, "method": f"sourced: {src}"})
        if not r.ends:
            continue
        e = np.array(r.ends)
        d = haversine_km(e[:, 1][:, None], e[:, 0][:, None], tk.lat.values[None, :], tk.lon.values[None, :])
        for i in range(len(e)):
            j = d[i].argmin()
            if d[i, j] <= PORT_KM:
                links.append({"pipeline_id": r.pipeline_id, "pid": tk.portid.iat[j],
                              "pname": tk.portname.iat[j], "km": round(float(d[i, j]), 1),
                              "method": f"nearest tanker port to pipeline end, ≤ {PORT_KM} km "
                                        "(GOIT route geometry)"})
    out = pd.DataFrame(links, columns=["pipeline_id", "pid", "pname", "km", "method"])
    return (out.sort_values("km", na_position="first")
               .drop_duplicates(["pipeline_id", "pid"]).reset_index(drop=True))


def select(pipes, links):
    reaches_sea = set(links["pipeline_id"])
    cross = pipes["countries"].apply(len) > 1
    keep = cross | pipes["pipeline_id"].isin(reaches_sea) | pipes["strategic_id"].notna()
    return pipes[keep].reset_index(drop=True)


def build(names, db):
    pipes = group(load_gem(), names)
    links = port_links(pipes, db)
    pipes = select(pipes, links)
    return pipes, links[links["pipeline_id"].isin(pipes["pipeline_id"])]


def write_to_neo4j(driver, pipes, links):
    now = datetime.now(UTC).isoformat()
    pipes = pipes.assign(port_ids=pipes["pipeline_id"].map(
        links.groupby("pipeline_id")["pid"].apply(list)).apply(lambda v: v if isinstance(v, list) else []))
    rows = pipes.drop(columns=["ends"]).astype(object).where(pipes.drop(columns=["ends"]).notna(), None)
    with driver.session() as s:
        s.run("CREATE CONSTRAINT oilpipeline_id IF NOT EXISTS "
              "FOR (p:OilPipeline) REQUIRE p.pipeline_id IS UNIQUE")
        def tx(t):
            t.run("MATCH (p:OilPipeline) DETACH DELETE p")      # full refresh per release
            t.run("""
                UNWIND $rows AS r
                CREATE (p:OilPipeline {pipeline_id: r.pipeline_id})
                SET p.name = r.name, p.status = r.status, p.capacity_bpd = r.capacity_bpd,
                    p.countries = r.countries, p.owner = r.owner, p.parent = r.parent,
                    p.length_km = r.length_km, p.start_year = r.start_year, p.wiki = r.wiki,
                    p.port_ids = r.port_ids,
                    p.source = 'Global Energy Monitor GOIT', p.loaded_at = $now
                WITH p, r
                UNWIND r.iso3 AS iso3
                MATCH (c:Country {iso3: iso3})
                MERGE (p)-[:CROSSES]->(c)
            """, rows=rows.to_dict("records"), now=now)
            t.run("""
                UNWIND $rows AS r
                MATCH (p:OilPipeline {pipeline_id: r.pipeline_id}), (o:Port {portid: r.pid})
                MERGE (p)-[l:CONNECTS]->(o)
                SET l.inferred = true, l.distance_km = r.km, l.method = r.method
            """, rows=links.astype(object).where(links.notna(), None).to_dict("records"))
            t.run("""
                UNWIND $rows AS r
                MATCH (a:Pipeline {id: r.sid}), (p:OilPipeline {pipeline_id: r.pipeline_id})
                MERGE (a)-[:SAME_AS]->(p)
            """, rows=[{"sid": r.strategic_id, "pipeline_id": r.pipeline_id}
                       for r in pipes.itertuples() if r.strategic_id])
        s.execute_write(tx)
    print(f"  {len(pipes)} pipelines, {len(links)} port links written")


def main():
    driver = GraphDatabase.driver(URI, auth=(USER, PASSWORD))
    try:
        pipes, links = build(load_names(driver), load_ports_db())
        with driver.session() as s:
            have = {r["pid"] for r in s.run("MATCH (p:Port) RETURN p.portid AS pid")}
        missing = set(links["pid"]) - have
        print(f"{len(pipes)} pipelines kept ({(pipes['countries'].apply(len) > 1).sum()} cross-border, "
              f"{links['pipeline_id'].nunique()} reach a port), "
              f"{pipes['strategic_id'].notna().sum()}/10 strategic matched")
        if missing:
            print(f"  WARNING: {len(missing)} linked ports are not Port nodes yet — run load_ports.py")
        if "--dry-run" in sys.argv:
            return pipes, links
        write_to_neo4j(driver, pipes, links)
    finally:
        driver.close()
    print("Done.")


if __name__ == "__main__":
    try:
        main()
    except RuntimeError as e:
        print(f"ERROR: {e}")
        sys.exit(1)
