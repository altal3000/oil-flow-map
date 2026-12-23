import { Suspense } from "react";
import SiteHeader from "@/components/SiteHeader";
import TradeView from "@/components/TradeView";
import { getCountries, getFlowYears, getFlows } from "@/lib/data";

async function TradeWithData() {
  const [years, countries] = await Promise.all([getFlowYears(), getCountries()]);
  const initialYear = years[years.length - 1];
  const initialFlows = await getFlows(initialYear);
  return <TradeView years={years} countries={countries} initialYear={initialYear} initialFlows={initialFlows} />;
}

export default function Trade() {
  return (
    <main className="flex min-h-dvh flex-col max-md:h-dvh bg-zinc-950 text-zinc-100">
      <SiteHeader>Crude oil trade by country · UN Comtrade</SiteHeader>
      <Suspense fallback={<div className="grid flex-1 place-items-center text-sm text-dim">Loading trade…</div>}>
        <TradeWithData />
      </Suspense>
    </main>
  );
}
