import { getTradeTotals } from "@/lib/data";

// GET /api/trade-totals — every country's crude exports and imports per year
export async function GET() {
  return Response.json(await getTradeTotals());
}
