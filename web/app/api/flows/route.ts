import { getFlowYears, getFlows } from "@/lib/data";

// GET /api/flows?year=2024
export async function GET(request: Request) {
  const year = Number(new URL(request.url).searchParams.get("year"));
  const years = await getFlowYears();
  if (!years.includes(year)) {
    return Response.json({ error: `year must be one of ${years.join(", ")}` }, { status: 400 });
  }
  return Response.json(await getFlows(year));
}
