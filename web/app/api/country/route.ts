import { getCountries, getCountryHistory } from "@/lib/data";

// GET /api/country?iso3=CHN
export async function GET(request: Request) {
  const iso3 = new URL(request.url).searchParams.get("iso3") ?? "";
  if (!(await getCountries()).some((c) => c.iso3 === iso3)) {
    return Response.json({ error: "unknown country" }, { status: 400 });
  }
  return Response.json(await getCountryHistory(iso3));
}
