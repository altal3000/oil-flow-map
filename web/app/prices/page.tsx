import { Suspense } from "react";
import PricesView from "@/components/PricesView";
import SiteHeader from "@/components/SiteHeader";
import { getMarket, getOutlook } from "@/lib/data";

async function PricesWithData() {
  const [days, outlook] = await Promise.all([getMarket(), getOutlook()]);
  return <PricesView days={days} outlook={outlook} />;
}

export default function Prices() {
  return (
    <main className="flex min-h-dvh flex-col bg-zinc-950 text-zinc-100">
      <SiteHeader>Daily closing prices: Yahoo Finance · Forecast: U.S. Energy Information Administration</SiteHeader>
      <Suspense fallback={<div className="grid flex-1 place-items-center text-sm text-zinc-500">Loading prices…</div>}>
        <PricesWithData />
      </Suspense>
    </main>
  );
}
