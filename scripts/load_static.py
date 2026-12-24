"""
load_static.py
One-off seed: the 9 chokepoints (id, name, position, controlling countries)
and the country list (ISO3 code and name). Everything else on these nodes
comes from the measured-data scripts.

Run from project root (only needed for a fresh database):
    python scripts/load_static.py
"""

import json
import os
from neo4j import GraphDatabase
from dotenv import load_dotenv

load_dotenv()

URI = os.getenv("NEO4J_URI")
USERNAME = os.getenv("NEO4J_USERNAME")
PASSWORD = os.getenv("NEO4J_PASSWORD")


def load_json(filename):
    with open(f"data/static/{filename}") as f:
        return json.load(f)


def load_chokepoints(tx, chokepoints):
    tx.run("""
        UNWIND $rows AS c
        MERGE (chk:Chokepoint {id: c.id})
        SET chk.name = c.name, chk.lat = c.lat, chk.lon = c.lon,
            chk.controlling_countries = c.controlling_countries
    """, rows=chokepoints)


def load_countries(tx, countries):
    tx.run("""
        UNWIND $rows AS c
        MERGE (n:Country {iso3: c.iso3})
        SET n.id = c.id, n.name = c.name
    """, rows=countries)


def main():
    driver = GraphDatabase.driver(URI, auth=(USERNAME, PASSWORD))
    try:
        with driver.session() as session:
            session.execute_write(load_chokepoints, load_json("chokepoints.json")["chokepoints"])
            session.execute_write(load_countries, load_json("countries.json")["countries"])
    finally:
        driver.close()
    print("Done: chokepoints and countries seeded.")


if __name__ == "__main__":
    main()
