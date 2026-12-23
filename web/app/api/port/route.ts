import { getPortDetail, getPorts, getFlowYears } from "@/lib/data";

// GET /api/port?id=...
export async function GET(request: Request) {
  const id = new URL(request.url).searchParams.get("id") ?? "";
  const years = await getFlowYears();
  if (!(await getPorts(years[years.length - 1])).some((p) => p.id === id)) {
    return Response.json({ error: "unknown port" }, { status: 400 });
  }
  return Response.json(await getPortDetail(id));
}
