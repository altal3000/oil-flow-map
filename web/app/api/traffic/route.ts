import { getChokepoints, getTraffic } from "@/lib/data";

// GET /api/traffic?chokepoint=chk_hormuz
export async function GET(request: Request) {
  const id = new URL(request.url).searchParams.get("chokepoint") ?? "";
  const ids = (await getChokepoints()).map((c) => c.id);
  if (!ids.includes(id)) return Response.json({ error: "unknown chokepoint" }, { status: 400 });
  return Response.json(await getTraffic(id));
}
