import { getRefineries } from "@/lib/data";

// GET /api/refineries
export async function GET() {
  return Response.json(await getRefineries());
}
