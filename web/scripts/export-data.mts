// Writes everything the site shows to public/data as static JSON files.
// Run by the daily GitHub job after the pipeline (or by hand):  node scripts/export-data.mts
// Needs NEO4J_URI, NEO4J_USERNAME, NEO4J_PASSWORD in the environment.
//
// Big histories are split so that old files never change (small daily commits):
// port and strait traffic are stored per item with whole-number values.

import { mkdir, rename, rm, writeFile } from "node:fs/promises";
import path from "node:path";
import { getDriver } from "../lib/neo4j.ts";
import * as q from "../lib/queries.ts";

const FINAL = path.join(import.meta.dirname, "..", "public", "data");
const OUT = FINAL + ".tmp";      // written here first, swapped in only when everything succeeded

async function write(file: string, data: unknown) {
  const p = path.join(OUT, file);
  await mkdir(path.dirname(p), { recursive: true });
  await writeFile(p, JSON.stringify(data));
}

// Run many small queries a few at a time
async function pool<T, R>(items: T[], n: number, fn: (x: T) => Promise<R>): Promise<R[]> {
  const out: R[] = new Array(items.length);
  let i = 0;
  await Promise.all(Array.from({ length: n }, async () => {
    while (i < items.length) { const k = i++; out[k] = await fn(items[k]); }
  }));
  return out;
}

async function main() {
  const t0 = Date.now();
  await rm(OUT, { recursive: true, force: true });

  const [chokepoints, countries, years, market, outlook, refineries, totals] = await Promise.all([
    q.getChokepoints(), q.getCountries(), q.getFlowYears(), q.getMarket(), q.getOutlook(),
    q.getRefineries(), q.getTradeTotals(),
  ]);
  if (!chokepoints.length || !countries.length || !years.length) throw new Error("empty core data");
  await Promise.all([
    write("chokepoints.json", chokepoints), write("countries.json", countries), write("years.json", years),
    write("market.json", market), write("outlook.json", outlook), write("refineries.json", refineries),
    write("trade-totals.json", totals),
  ]);

  // Per year: trade flows, ports, countries behind each chokepoint
  await pool(years, 4, async (y) => {
    const [flows, ports, deps] = await Promise.all([
      q.getFlows(y), q.getPorts(y),
      Promise.all(chokepoints.map(async (c) => [c.id, await q.getDependents(c.id, y)] as const)),
    ]);
    await Promise.all([
      write(`flows/${y}.json`, flows), write(`ports/${y}.json`, ports),
      write(`dependents/${y}.json`, Object.fromEntries(deps)),
    ]);
  });

  // Per chokepoint: weekly traffic
  await pool(chokepoints, 4, async (c) => write(`traffic/${c.id}.json`, await q.getTraffic(c.id)));

  // Per country: production, consumption and trade by year (one file, small)
  const history = await pool(countries, 8, async (c) => [c.iso3, await q.getCountryHistory(c.iso3)] as const);
  await write("country-history.json", Object.fromEntries(history));

  // Per port: weekly cargo, rounded to whole thousand tonnes
  const ports = await q.getPorts(years[years.length - 1]);
  await pool(ports, 8, async (p) => {
    const d = await q.getPortDetail(p.id);
    // Compact: first week + one number per week (weeks are consecutive; checked here)
    d.weeks.forEach((w, i) => {
      if (i && Date.parse(w.week) - Date.parse(d.weeks[i - 1].week) !== 7 * 86_400_000) throw new Error(`week gap at ${p.id} ${w.week}`);
    });
    const file: q.PortFile = {
      start: d.weeks[0]?.week ?? null,
      loadedKt: d.weeks.map((w) => Math.round(w.loadedKt)),
      unloadedKt: d.weeks.map((w) => Math.round(w.unloadedKt)),
      refineries: d.refineries,
    };
    await write(`port/${p.id}.json`, file);
  });

  await rm(FINAL, { recursive: true, force: true });
  await rename(OUT, FINAL);
  console.log(`Exported ${years.length} years, ${countries.length} countries, ${ports.length} ports in ${((Date.now() - t0) / 1000).toFixed(0)} s`);
  await getDriver().close();
}

main().catch(async (e) => { console.error(e); await getDriver().close(); process.exit(1); });
