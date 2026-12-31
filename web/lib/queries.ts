// Database queries. Run only by scripts/export-data.ts (daily job), which writes their
// results to public/data; the site itself reads those files (lib/data.ts), never the database.
import { read } from "./neo4j.ts";
import points from "./country-points.json" with { type: "json" };

export type Status = "normal" | "elevated" | "disrupted";

export type Chokepoint = {
  id: string;
  name: string;
  lat: number;
  lon: number;
  vulnerability: number | null;   // static Strategic Vulnerability Index, 0–1
  coverage: string | null;        // 'full' | 'estimated'
  status: Status | null;          // latest disruption signal, of statusDate
  statusDate: string | null;
  trafficRatio: number | null;    // latest week's tanker traffic vs same season
  trafficAsOf: string | null;
};

export async function getChokepoints(): Promise<Chokepoint[]> {
  return read<Chokepoint>(`
    MATCH (c:Chokepoint)
    OPTIONAL CALL (c) {
      MATCH (c)-[:SIGNAL]->(x:Disruption)
      RETURN x ORDER BY x.date DESC LIMIT 1
    }
    RETURN c.id AS id, c.name AS name, c.lat AS lat, c.lon AS lon,
           c.static_vulnerability_score AS vulnerability, c.coverage AS coverage,
           x.status AS status, x.date AS statusDate,
           x.traffic_ratio AS trafficRatio, x.traffic_asof AS trafficAsOf
    ORDER BY vulnerability DESC
  `);
}

// ── Trade flows ───────────────────────────────────────────────────────────────
const POINTS = points as unknown as Record<string, [number, number]>;

export type Country = { iso3: string; name: string };

export type Flow = {
  from: string;
  to: string;
  source: [number, number];      // exporter [lon, lat]
  target: [number, number];      // importer [lon, lat]
  volumeMt: number;
  reportedBy: "importer" | "exporter" | "us_statistics";
  weightEstimated: boolean;      // report gave value only → tonnes from the year's average price
};

const REPORTED_BY: Record<string, Flow["reportedBy"]> = {
  importer_report: "importer",
  mirror_exporter_report: "exporter",
  national_statistics_converted: "us_statistics",
};

export async function getFlowYears(): Promise<number[]> {
  const rows = await read<{ year: number }>(
    "MATCH ()-[t:TRADES]->() RETURN DISTINCT t.year AS year ORDER BY year",
  );
  return rows.map((r) => r.year);
}

export async function getCountries(): Promise<Country[]> {
  return read<Country>(`
    MATCH (c:Country) WHERE (c)-[:TRADES]-()
    RETURN c.iso3 AS iso3, c.name AS name ORDER BY name
  `);
}

export async function getFlows(year: number): Promise<Flow[]> {
  const rows = await read<{
    from: string; to: string; volume_t: number; method: string;
  }>(`
    MATCH (a:Country)-[t:TRADES {year: $year}]->(b:Country)
    WHERE t.volume_t > 0          // a few reports give a value but no weight
    RETURN a.iso3 AS from, b.iso3 AS to, t.volume_t AS volume_t, t.method AS method
    ORDER BY volume_t DESC
  `, { year });
  return rows
    .filter((r) => POINTS[r.from] && POINTS[r.to])
    .map((r) => ({
      from: r.from,
      to: r.to,
      source: POINTS[r.from],
      target: POINTS[r.to],
      volumeMt: r.volume_t / 1e6,
      reportedBy: REPORTED_BY[r.method.replace(/_value_converted$/, "")] ?? "importer",
      weightEstimated: r.method.endsWith("_value_converted"),
    }));
}

// ── Weekly chokepoint traffic ─────────────────────────────────────────────────
export type TrafficWeek = {
  week: string;                   // ISO date of the week's Monday
  value: number;                  // tankers per week, or estimated tanker cargo (kt) for estimated chokepoints
  status: Status | null;          // worst daily disruption signal that week, if computed
};
export type Traffic = { unit: string; estimated: boolean; weeks: TrafficWeek[] };

export async function getTraffic(id: string): Promise<Traffic> {
  const [c] = await read<{ coverage: string | null }>(
    "MATCH (c:Chokepoint {id: $id}) RETURN c.coverage AS coverage", { id });
  const estimated = c?.coverage === "estimated";
  const weeks = await read<{ week: string; value: number }>(estimated ? `
      MATCH (:Chokepoint {id: $id})-[:WEEKLY_ESTIMATE]->(w:TransitEstimateWeek)
      RETURN toString(w.week_start) AS week, w.cargo_tanker_t / 1000.0 AS value ORDER BY week
    ` : `
      MATCH (:Chokepoint {id: $id})-[:WEEKLY]->(w:TransitWeek)
      RETURN toString(w.week_start) AS week, w.n_tanker AS value ORDER BY week
    `, { id });
  const rank: Record<Status, number> = { normal: 0, elevated: 1, disrupted: 2 };
  const signals = await read<{ week: string; statuses: Status[] }>(`
    MATCH (:Chokepoint {id: $id})-[:SIGNAL]->(x:Disruption)
    RETURN toString(date.truncate('week', x.date)) AS week, collect(x.status) AS statuses
  `, { id });
  const worst = Object.fromEntries(signals.map((s) =>
    [s.week, s.statuses.reduce((a, b) => (rank[b] > rank[a] ? b : a), "normal" as Status)]));
  return {
    unit: estimated ? "thousand tonnes of tanker cargo per week" : "tankers per week",
    estimated,
    weeks: weeks.map((w) => ({ ...w, status: worst[w.week] ?? null })),
  };
}

// ── Who depends on a chokepoint — geography only, no route guesses ───────────
// Countries with ports behind it (enclosed seas: Gulf, Baltic, Black Sea), or whose
// pipelines end at such ports, with their other ways to the ocean.
export type Dependent = {
  iso3: string;
  name: string;
  feeds: { pipeline: string; port: string }[];    // reaches the ports behind it only by pipeline
  otherPorts: string[];                           // own tanker ports elsewhere (≥ 1 Mt exported that year)
  bypass: { name: string; bpd: number; port: string; domestic: boolean }[];  // pipelines to ports elsewhere
  exportsMt: number | null;                       // crude exports that year (UN Comtrade)
  importsMt: number | null;                       // crude imports that year
};

export async function getDependents(id: string, year: number): Promise<Dependent[]> {
  return read<Dependent>(`
    MATCH (c:Chokepoint {id: $id})
    CALL (c) {
      MATCH (c)<-[:EXITS_VIA]-(:Port)-[:LOCATED_IN]->(k:Country) RETURN k, null AS via
      UNION
      MATCH (c)<-[:EXITS_VIA]-(p:Port)<-[:CONNECTS]-(pl:OilPipeline)-[:CROSSES]->(k:Country)
      WHERE NOT (k)<-[:LOCATED_IN]-(:Port)-[:EXITS_VIA]->(c) AND pl.capacity_bpd > 0
      RETURN k, {pipeline: pl.name, port: p.name} AS via
    }
    WITH c, k, collect(via) AS feeds
    OPTIONAL CALL (c, k) {
      MATCH (k)<-[:LOCATED_IN]-(q:Port)-[:YEARLY]->(y:PortYear {year: $portYear})
      WHERE NOT (q)-[:EXITS_VIA]->(c)
        AND NOT (q.lon > 46 AND q.lon < 55.5 AND q.lat > 36 AND q.lat < 47.5)   // Caspian: no way to the ocean
      WITH q, reduce(s = 0, v IN y.export_tanker_t | s + v) AS t
      WHERE t >= 1e6
      RETURN collect(q.name) AS otherPorts
    }
    OPTIONAL CALL (c, k) {
      MATCH (k)<-[:CROSSES]-(pl:OilPipeline)-[:CONNECTS]->(q:Port)
      WHERE NOT (q)-[:EXITS_VIA]->(c) AND pl.capacity_bpd > 0
        AND NOT (q.lon > 46 AND q.lon < 55.5 AND q.lat > 36 AND q.lat < 47.5)
      RETURN collect(DISTINCT {name: pl.name, bpd: pl.capacity_bpd, port: q.name, domestic: size(pl.countries) = 1}) AS bypass
    }
    OPTIONAL CALL (k) {
      MATCH (k)-[t:TRADES {year: $year}]->()
      RETURN sum(t.volume_t) / 1e6 AS exportsMt
    }
    OPTIONAL CALL (k) {
      MATCH (k)<-[t:TRADES {year: $year}]-()
      RETURN sum(t.volume_t) / 1e6 AS importsMt
    }
    RETURN k.iso3 AS iso3, k.name AS name, feeds, otherPorts, bypass, exportsMt, importsMt
    ORDER BY exportsMt + importsMt DESC
  `, { id, year, portYear: year });
}

// ── Oil ports ────────────────────────────────────────────────────────────────
export type Port = {
  id: string;
  name: string;
  iso3: string;
  lon: number;
  lat: number;
  exportMt: number;               // tanker cargo loaded that year (crude and products, PortWatch)
  importMt: number;               // tanker cargo unloaded
  refineries: number;             // refineries it supplies (inferred link)
  pipelines: string[];            // crude pipelines ending there
  chokepoint: string | null;      // the strait it must pass to reach the ocean, if any
};

export async function getPorts(year: number): Promise<Port[]> {
  return read<Port>(`
    MATCH (p:Port)-[:LOCATED_IN]->(c:Country)
    OPTIONAL MATCH (p)-[:YEARLY]->(y:PortYear {year: $year})
    OPTIONAL CALL (p) { MATCH (p)<-[:SUPPLIED_VIA]-(r:Refinery) RETURN count(r) AS refineries }
    OPTIONAL CALL (p) { MATCH (p)<-[:CONNECTS]-(l:OilPipeline) RETURN collect(l.name) AS pipelines }
    OPTIONAL CALL (p) { MATCH (p)-[:EXITS_VIA]->(k:Chokepoint) RETURN k.id AS chokepoint LIMIT 1 }
    RETURN p.portid AS id, p.name AS name, c.iso3 AS iso3, p.lon AS lon, p.lat AS lat,
           coalesce(reduce(s = 0, v IN y.export_tanker_t | s + v), 0) / 1e6 AS exportMt,
           coalesce(reduce(s = 0, v IN y.import_tanker_t | s + v), 0) / 1e6 AS importMt,
           refineries, pipelines, chokepoint
    ORDER BY exportMt + importMt DESC
  `, { year });
}

// ── Market prices: daily closes from Yahoo Finance (load_market_indicators.py) ──
// Brent and WTI front-month futures in $/barrel; FRO, DHT, INSW tanker shipping shares in $.
export type MarketDay = {
  date: string;
  brent: number | null;
  wti: number | null;
  fro: number | null;
  dht: number | null;
  insw: number | null;
};

export async function getMarket(): Promise<MarketDay[]> {
  const rows = await read<{ date: string; symbol: string; close: number }>(`
    MATCH (m:MarketDay)
    RETURN toString(m.date) AS date, m.symbol AS symbol, m.close AS close
    ORDER BY date
  `);
  const key: Record<string, keyof Omit<MarketDay, "date">> =
    { "BZ=F": "brent", "CL=F": "wti", FRO: "fro", DHT: "dht", INSW: "insw" };
  const days = new Map<string, MarketDay>();
  for (const r of rows) {
    const k = key[r.symbol];
    if (!k) continue;
    const d = days.get(r.date) ?? { date: r.date, brent: null, wti: null, fro: null, dht: null, insw: null };
    d[k] = r.close;
    days.set(r.date, d);
  }
  return [...days.values()];
}

// ── Refineries (Climate TRACE, CC BY 4.0) and the ports that supply them ─────
export type Refinery = {
  id: string;
  name: string;
  iso3: string;
  lon: number;
  lat: number;
  capacityBpd: number | null;     // Climate TRACE estimate; every value is rated "very low" confidence
  owners: string[];
  ports: string[];                // SUPPLIED_VIA: crude arrives through these ports
  dataYear?: number | null;       // year of the Climate TRACE data (missing in files exported before it was added)
};

export async function getRefineries(): Promise<Refinery[]> {
  return read<Refinery>(`
    MATCH (r:Refinery)
    OPTIONAL MATCH (r)-[:SUPPLIED_VIA]->(p:Port)
    RETURN r.refinery_id AS id, r.name AS name, r.iso3 AS iso3, r.lon AS lon, r.lat AS lat,
           r.capacity_bpd AS capacityBpd, coalesce(r.owners, []) AS owners,
           r.data_year AS dataYear,
           collect(DISTINCT p.name) AS ports
  `);
}

// ── One country over the years: oil balance (EIA) and crude trade (UN Comtrade) ──
export type CountryYear = {
  year: number;
  productionMbd: number | null;    // petroleum and other liquids, million barrels a day (EIA)
  productionMonths: number | null; // months averaged; under 12 = year so far
  consumptionMbd: number | null;   // EIA publishes consumption yearly
  exportsMt: number | null;        // crude exports, million tonnes
  importsMt: number | null;        // crude imports, million tonnes
};

export async function getCountryHistory(iso3: string): Promise<CountryYear[]> {
  const [balance, trade] = await Promise.all([
    read<{ year: number; production: number | null; months: number | null; consumption: number | null }>(`
      MATCH (:Country {iso3: $iso3})-[:OIL_BALANCE]->(y:OilYear)
      RETURN y.year AS year, y.production_kbpd AS production, y.production_months AS months,
             y.consumption_kbpd AS consumption
    `, { iso3 }),
    read<{ year: number; exportsT: number; importsT: number }>(`
      MATCH (c:Country {iso3: $iso3})
      MATCH (c)-[t:TRADES]-(:Country)
      WITH t.year AS year, sum(CASE WHEN startNode(t) = c THEN t.volume_t ELSE 0 END) AS exportsT,
                           sum(CASE WHEN endNode(t) = c THEN t.volume_t ELSE 0 END) AS importsT
      RETURN year, exportsT, importsT
    `, { iso3 }),
  ]);
  const years = new Map<number, CountryYear>();
  const get = (year: number) => years.get(year) ?? years.set(year, {
    year, productionMbd: null, productionMonths: null, consumptionMbd: null, exportsMt: null, importsMt: null,
  }).get(year)!;
  for (const b of balance) {
    const y = get(b.year);
    y.productionMbd = b.production != null ? b.production / 1000 : null;
    y.productionMonths = b.months;
    y.consumptionMbd = b.consumption != null ? b.consumption / 1000 : null;
  }
  for (const t of trade) {
    const y = get(t.year);
    y.exportsMt = t.exportsT / 1e6;
    y.importsMt = t.importsT / 1e6;
  }
  return [...years.values()].sort((a, b) => a.year - b.year);
}

// ── EIA Short-Term Energy Outlook: monthly average spot prices, history + forecast ──
export type OutlookMonth = { month: string; brent: number | null; wti: number | null; forecast: boolean };

// Loaded by scripts/load_eia_forecast.py (daily run; EIA releases monthly)
export async function getOutlook(): Promise<OutlookMonth[]> {
  const rows = await read<{ month: string; series: "brent" | "wti"; price: number; forecast: boolean }>(`
    MATCH (o:PriceOutlook) WHERE o.price IS NOT NULL
    RETURN o.month AS month, o.series AS series, o.price AS price, o.forecast AS forecast
    ORDER BY month
  `);
  const months = new Map<string, OutlookMonth>();
  for (const r of rows) {
    const m = months.get(r.month) ?? { month: r.month, brent: null, wti: null, forecast: r.forecast };
    m[r.series] = r.price;
    months.set(r.month, m);
  }
  return [...months.values()];
}

// ── Every country's crude exports and imports per year, for the world-view sparklines ──
export type TradeTotals = Record<string, { year: number; exportsMt: number; importsMt: number; importsReported: boolean }[]>;

export async function getTradeTotals(): Promise<TradeTotals> {
  const years = await getFlowYears();
  const perYear = await Promise.all(years.map((y) => getFlows(y)));
  const out: TradeTotals = {};
  years.forEach((year, i) => {
    const row: Record<string, { year: number; exportsMt: number; importsMt: number; importsReported: boolean }> = {};
    const get = (k: string) => (row[k] ??= { year, exportsMt: 0, importsMt: 0, importsReported: false });
    for (const f of perYear[i]) {
      get(f.from).exportsMt += f.volumeMt;
      const imp = get(f.to);
      imp.importsMt += f.volumeMt;
      if (f.reportedBy !== "exporter") imp.importsReported = true;    // the country filed its own import report
    }
    for (const [k, v] of Object.entries(row)) (out[k] ??= []).push(v);
  });
  return out;
}

// ── One port: weekly tanker cargo since 2019 (PortWatch) and what it connects to ──
export type PortDetail = {
  weeks: { week: string; loadedKt: number; unloadedKt: number }[];   // thousand tonnes, crude and products
  refineries: { name: string; capacityBpd: number | null }[];        // refineries it supplies
};

// As stored in public/data/port/{id}.json: first week, then one value per consecutive week
export type PortFile = {
  start: string | null;
  loadedKt: number[];
  unloadedKt: number[];
  refineries: PortDetail["refineries"];
};

export async function getPortDetail(id: string): Promise<PortDetail> {
  const [years, refineries] = await Promise.all([
    read<{ weeks: string[]; loaded: number[]; unloaded: number[] }>(`
      MATCH (:Port {portid: $id})-[:YEARLY]->(y:PortYear) WHERE y.year >= 2019
      RETURN [w IN y.week_starts | toString(w)] AS weeks, y.export_tanker_t AS loaded, y.import_tanker_t AS unloaded
      ORDER BY y.year
    `, { id }),
    read<{ name: string; capacityBpd: number | null }>(`
      MATCH (:Port {portid: $id})<-[:SUPPLIED_VIA]-(r:Refinery)
      RETURN r.name AS name, r.capacity_bpd AS capacityBpd ORDER BY capacityBpd DESC
    `, { id }),
  ]);
  const weeks = years.flatMap((y) => y.weeks.map((week, i) => ({
    week, loadedKt: (y.loaded[i] ?? 0) / 1000, unloadedKt: (y.unloaded[i] ?? 0) / 1000,
  })));
  return { weeks, refineries };
}
