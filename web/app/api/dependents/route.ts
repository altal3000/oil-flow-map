import { getChokepoints, getDependents, getFlowYears } from "@/lib/data";

// GET /api/dependents?chokepoint=chk_hormuz&year=2025
export async function GET(request: Request) {
  const q = new URL(request.url).searchParams;
  const id = q.get("chokepoint") ?? "";
  const year = Number(q.get("year"));
  const [cps, years] = await Promise.all([getChokepoints(), getFlowYears()]);
  if (!cps.some((c) => c.id === id) || !years.includes(year)) {
    return Response.json({ error: "unknown chokepoint or year" }, { status: 400 });
  }
  return Response.json(await getDependents(id, year));
}
