import { Suspense } from "react";
import Explorer from "@/components/Explorer";
import SiteHeader from "@/components/SiteHeader";
import { getChokepoints, getCountries, getFlowYears, getFlows } from "@/lib/data";

async function ExplorerWithData() {
  const [chokepoints, countries, years] = await Promise.all([getChokepoints(), getCountries(), getFlowYears()]);
  const initialYear = years[years.length - 1];
  const initialFlows = await getFlows(initialYear);
  return (
    <Explorer chokepoints={chokepoints} countries={countries} years={years}
              initialYear={initialYear} initialFlows={initialFlows} />
  );
}

export default function Home() {
  return (
    <main className="flex h-dvh flex-col bg-zinc-950 text-zinc-100">
      <SiteHeader>
        Click a country for its profile, a chokepoint for its traffic · Circles: chokepoints, colour = status today, size = vulnerability
      </SiteHeader>
      <div className="flex-1">
        <Suspense fallback={<div className="grid h-full place-items-center text-sm text-zinc-500">Loading map…</div>}>
          <ExplorerWithData />
        </Suspense>
      </div>
    </main>
  );
}
