import "server-only";
import { readFile } from "node:fs/promises";
import path from "node:path";
import type { Chokepoint, Country, Flow, MarketDay, OutlookMonth } from "./queries.ts";

// The site reads the files the daily job writes to public/data (scripts/export-data.mts);
// it never queries the database. Pages read them at build time; the browser fetches the rest
// from /data/… directly.
export type {
  Status, Chokepoint, Country, Flow, TrafficWeek, Traffic, Dependent, Port, MarketDay, Refinery,
  CountryYear, OutlookMonth, TradeTotals, PortDetail, PortFile,
} from "./queries.ts";

// Cached: the files change only with a new deploy, so pages are built once, at build time
async function file<T>(name: string): Promise<T> {
  "use cache";
  return JSON.parse(await readFile(path.join(process.cwd(), "public", "data", name), "utf8")) as T;
}

export const getChokepoints = () => file<Chokepoint[]>("chokepoints.json");
export const getCountries = () => file<Country[]>("countries.json");
export const getFlowYears = () => file<number[]>("years.json");
export const getFlows = (year: number) => file<Flow[]>(`flows/${year}.json`);
export const getMarket = () => file<MarketDay[]>("market.json");
export const getOutlook = () => file<OutlookMonth[]>("outlook.json");
