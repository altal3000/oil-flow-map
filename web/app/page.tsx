import { Suspense } from "react";
import Explorer from "@/components/Explorer";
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
      <header className="flex items-baseline justify-between border-b border-white/10 px-5 py-3">
        <h1 className="text-sm font-semibold tracking-wide">Oil Flow Map</h1>
        <span className="text-xs text-zinc-500">
          Arcs: crude trade, orange = exporter, blue = importer · Circles: chokepoints, colour = status today, size = vulnerability
        </span>
      </header>
      <div className="flex-1">
        <Suspense fallback={<div className="grid h-full place-items-center text-sm text-zinc-500">Loading map…</div>}>
          <ExplorerWithData />
        </Suspense>
      </div>
    </main>
  );
}
