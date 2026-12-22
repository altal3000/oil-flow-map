"""
build_web_geo.py
Country points and shapes for the web app, from Natural Earth (public domain).

Writes:
    web/lib/country-points.json         {iso3: [lon, lat]} — label points (inside the
                                         country, unlike centroids), 1:50m so small
                                         states are included
    web/public/geo/countries.geojson    1:110m shapes, iso3 + name only, rounded

Run from project root when Natural Earth releases a new version:
    python scripts/build_web_geo.py
"""

import json
from pathlib import Path

import requests

BASE   = "https://raw.githubusercontent.com/nvkelso/natural-earth-vector/master/geojson/"
EXTRA  = {"GIB": [-5.353, 36.140], "BES": [-68.265, 12.150]}   # not separate in Natural Earth


def fetch(scale):
    r = requests.get(f"{BASE}ne_{scale}_admin_0_countries.geojson", timeout=120)
    r.raise_for_status()
    return r.json()["features"]


def iso3(p):
    for k in ("ISO_A3", "ISO_A3_EH", "ADM0_A3"):        # France/Norway have ISO_A3 = -99
        if p.get(k) and p[k] != "-99":
            return p[k]


def rounded(coords):
    if isinstance(coords[0], (int, float)):
        return [round(coords[0], 2), round(coords[1], 2)]
    return [rounded(c) for c in coords]


def main():
    points = {iso3(f["properties"]): [round(f["properties"]["LABEL_X"], 3),
                                      round(f["properties"]["LABEL_Y"], 3)]
              for f in fetch("50m")}
    points.update(EXTRA)
    Path("web/lib/country-points.json").write_text(json.dumps(points, sort_keys=True))

    shapes = [{"type": "Feature",
               "properties": {"iso3": iso3(f["properties"]), "name": f["properties"]["NAME"]},
               "geometry": {"type": f["geometry"]["type"],
                            "coordinates": rounded(f["geometry"]["coordinates"])}}
              for f in fetch("110m")]
    out = Path("web/public/geo/countries.geojson")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps({"type": "FeatureCollection", "features": shapes}, separators=(",", ":")))
    print(f"{len(points)} country points, {len(shapes)} shapes ({out.stat().st_size // 1024} KB)")


if __name__ == "__main__":
    main()
