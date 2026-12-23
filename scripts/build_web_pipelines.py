"""
build_web_pipelines.py
Pipeline routes for the web map: the crude pipelines that are in the graph
(OilPipeline, load_pipelines.py), with their route lines from Global Energy
Monitor's Global Oil Infrastructure Tracker (CC BY 4.0).

Writes web/public/geo/pipelines.geojson — one feature per pipeline segment,
coordinates rounded to 0.01° and thinned to ~5 km steps (plenty for a world map), with:
    id, name, capacity_bpd, countries (iso3), ports (names it connects to),
    accuracy (GEM RouteAccuracy of the segment),
    schematic (GEM gives only the end points: a straight line, drawn dashed),
    offshore (one end lies out at sea, at an oil field platform)

Run from project root after load_pipelines.py (needs the GEM geojson in
data/raw/gem/, which is not committed):
    python scripts/build_web_pipelines.py
"""

import glob
import json
import math
import os
from pathlib import Path

import requests
from dotenv import load_dotenv
from neo4j import GraphDatabase
from shapely.geometry import Point, shape
from shapely.ops import unary_union

load_dotenv()

GEM = "data/raw/gem/GEM-GOIT-Oil-NGL-Pipelines-*.geojson"
OUT = Path("web/public/geo/pipelines.geojson")
# Detailed coastline (Natural Earth 1:10m, public domain): the 1:110m shapes miss small islands
LAND = "https://raw.githubusercontent.com/nvkelso/natural-earth-vector/master/geojson/ne_10m_land.geojson"
OFFSHORE_DEG = 0.3      # an end this far from any coast is at sea


def schematic(line):
    """GEM knows only the end points: two or three points spanning over half a degree."""
    return len(line) <= 3 and math.dist(line[0][:2], line[-1][:2]) > 0.5


def rounded(line, step=0.05):
    """Round to 0.01° and drop points closer than `step` degrees to the last kept one."""
    out = []
    for lon, lat, *_ in line:
        p = [round(lon, 2), round(lat, 2)]
        if not out or abs(p[0] - out[-1][0]) + abs(p[1] - out[-1][1]) >= step:
            out.append(p)
    last = [round(line[-1][0], 2), round(line[-1][1], 2)]
    if out and out[-1] != last:
        out.append(last)                       # keep the true end point
    return out


def main():
    driver = GraphDatabase.driver(os.getenv("NEO4J_URI"),
                                  auth=(os.getenv("NEO4J_USERNAME"), os.getenv("NEO4J_PASSWORD")))
    with driver.session() as s:
        pipes = {r["name"]: r.data() for r in s.run("""
            MATCH (p:OilPipeline)
            OPTIONAL MATCH (p)-[:CROSSES]->(c:Country)
            OPTIONAL MATCH (p)-[:CONNECTS]->(q:Port)
            RETURN p.name AS name, p.pipeline_id AS id, p.capacity_bpd AS capacity_bpd,
                   p.status AS status, collect(DISTINCT c.iso3) AS countries,
                   collect(DISTINCT q.name) AS ports
        """)}
    driver.close()

    r = requests.get(LAND, timeout=120)
    r.raise_for_status()
    land = unary_union([shape(f["geometry"]).buffer(0) for f in r.json()["features"]])
    geo = json.load(open(sorted(glob.glob(GEM))[-1]))
    # Same segments load_pipelines.py uses: the operating ones, or all if none operate
    live = {f["properties"]["PipelineName"] for f in geo["features"]
            if f["properties"]["Status"] == "operating"}
    features = []
    for f in geo["features"]:
        p, g = f["properties"], f["geometry"]
        info = pipes.get(p["PipelineName"])
        if not info or not g:
            continue
        if p["PipelineName"] in live and p["Status"] != "operating":
            continue
        lines = [g["coordinates"]] if g["type"] == "LineString" else g["coordinates"]
        for dashed in (False, True):
            part = [l for l in (rounded(x) for x in lines if schematic(x) == dashed) if len(l) > 1]
            if part:
                features.append({
                    "type": "Feature",
                    "geometry": {"type": "MultiLineString", "coordinates": part},
                    "properties": {"id": info["id"], "name": info["name"],
                                   "capacity_bpd": info["capacity_bpd"], "status": info["status"],
                                   "countries": info["countries"], "ports": info["ports"],
                                   "accuracy": p.get("RouteAccuracy"), "schematic": dashed},
                })

    # A pipeline is offshore if any of its ends lies out at sea
    offshore = {f["properties"]["id"] for f in features
                for l in f["geometry"]["coordinates"] for end in (l[0], l[-1])
                if land.distance(Point(end)) > OFFSHORE_DEG}
    for f in features:
        f["properties"]["offshore"] = f["properties"]["id"] in offshore

    OUT.write_text(json.dumps({"type": "FeatureCollection", "features": features},
                              separators=(",", ":"), ensure_ascii=False))
    drawn = len({f["properties"]["id"] for f in features})
    dashed = sum(f["properties"]["schematic"] for f in features)
    print(f"{len(features)} features ({dashed} straight, dashed) of {drawn}/{len(pipes)} pipelines, "
          f"{len(offshore)} offshore → {OUT} ({OUT.stat().st_size // 1024} KB)")


if __name__ == "__main__":
    main()
