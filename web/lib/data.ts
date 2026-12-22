import "server-only";
import { cacheLife } from "next/cache";
import { read } from "./neo4j";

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
