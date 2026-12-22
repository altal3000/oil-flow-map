import "server-only";
import { cacheLife } from "next/cache";
import { read } from "./neo4j";
import points from "./country-points.json";

export type Status = "normal" | "elevated" | "disrupted";

export type Chokepoint = {
  id: string;
  name: string;
  lat: number;
  lon: number;
  vulnerability: number | null;   // static Strategic Vulnerability Index, 0–1
  coverage: string | null;        // 'full' | 'estimated'
  status: Status | null;          // today's disruption signal
  statusDate: string | null;
  trafficRatio: number | null;    // latest week's tanker traffic vs same season
  trafficAsOf: string | null;
};

// Data changes at most daily; cache for about an hour.
export async function getChokepoints(): Promise<Chokepoint[]> {
  "use cache";
  cacheLife("hours");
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
  route: "sea" | "pipeline" | "unknown";
  certain: string[];             // chokepoint ids every sea route option passes
  possible: string[];            // chokepoint ids some option passes
};

const REPORTED_BY: Record<string, Flow["reportedBy"]> = {
  importer_report: "importer",
  mirror_exporter_report: "exporter",
  national_statistics_converted: "us_statistics",
};
const ROUTE: Record<string, Flow["route"]> = {
  "sea route options (geography)": "sea",
  pipeline: "pipeline",
  "no port data": "unknown",
};

export async function getFlowYears(): Promise<number[]> {
  "use cache";
  cacheLife("hours");
  const rows = await read<{ year: number }>(
    "MATCH ()-[t:TRADES]->() RETURN DISTINCT t.year AS year ORDER BY year",
  );
  return rows.map((r) => r.year);
}

export async function getCountries(): Promise<Country[]> {
  "use cache";
  cacheLife("hours");
  return read<Country>(`
    MATCH (c:Country) WHERE (c)-[:TRADES]-()
    RETURN c.iso3 AS iso3, c.name AS name ORDER BY name
  `);
}

export async function getFlows(year: number): Promise<Flow[]> {
  "use cache";
  cacheLife("hours");
  const rows = await read<{
    from: string; to: string; volume_t: number; method: string;
    route_method: string | null; certain: string[] | null; possible: string[] | null;
  }>(`
    MATCH (a:Country)-[t:TRADES {year: $year}]->(b:Country)
    WHERE t.volume_t > 0          // a few reports give a value but no weight
    RETURN a.iso3 AS from, b.iso3 AS to, t.volume_t AS volume_t, t.method AS method,
           t.route_method AS route_method, t.route_certain AS certain,
           t.route_possible AS possible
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
      route: ROUTE[r.route_method ?? ""] ?? "unknown",
      certain: r.certain ?? [],
      possible: (r.possible ?? []).filter((c) => !(r.certain ?? []).includes(c)),
    }));
}
