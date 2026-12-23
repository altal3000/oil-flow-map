import { getFlowYears, getPorts } from "@/lib/data";

// GET /api/ports?year=2025
export async function GET(request: Request) {
  const year = Number(new URL(request.url).searchParams.get("year"));
  if (!(await getFlowYears()).includes(year)) {
    return Response.json({ error: "unknown year" }, { status: 400 });
  }
  return Response.json(await getPorts(year));
}
