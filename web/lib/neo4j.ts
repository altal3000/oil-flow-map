import "server-only";
import neo4j, { Driver, Integer } from "neo4j-driver";

// One driver per server process; it pools connections itself.
const globalForNeo4j = globalThis as unknown as { neo4jDriver?: Driver };

export function getDriver(): Driver {
  if (!globalForNeo4j.neo4jDriver) {
    const { NEO4J_URI, NEO4J_USERNAME, NEO4J_PASSWORD } = process.env;
    if (!NEO4J_URI || !NEO4J_USERNAME || !NEO4J_PASSWORD) {
      throw new Error("NEO4J_URI, NEO4J_USERNAME and NEO4J_PASSWORD must be set");
    }
    globalForNeo4j.neo4jDriver = neo4j.driver(
      NEO4J_URI,
      neo4j.auth.basic(NEO4J_USERNAME, NEO4J_PASSWORD),
      { maxConnectionPoolSize: 10, connectionAcquisitionTimeout: 20_000 },
    );
  }
  return globalForNeo4j.neo4jDriver;
}

// Neo4j returns integers, dates and other types as objects; make them plain JSON.
function toPlain(v: unknown): unknown {
  if (v === null || v === undefined) return null;
  if (Integer.isInteger(v)) return (v as Integer).toNumber();
  if (Array.isArray(v)) return v.map(toPlain);
  if (typeof v === "object") {
    const o = v as Record<string, unknown>;
    if ("year" in o && "month" in o && "day" in o && typeof o.toString === "function") {
      return o.toString();                       // neo4j Date / DateTime → ISO string
    }
    return Object.fromEntries(Object.entries(o).map(([k, x]) => [k, toPlain(x)]));
  }
  return v;
}

export async function read<T>(cypher: string, params: Record<string, unknown> = {}): Promise<T[]> {
  const { records } = await getDriver().executeQuery(cypher, params, { routing: neo4j.routing.READ });
  return records.map((r) => toPlain(r.toObject()) as T);
}
