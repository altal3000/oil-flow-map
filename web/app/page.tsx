import { Suspense } from "react";
import OilMap from "@/components/OilMap";
import { getChokepoints } from "@/lib/data";

async function MapWithData() {
  const chokepoints = await getChokepoints();
  return <OilMap chokepoints={chokepoints} />;
}

export default function Home() {
  return (
    <main className="flex h-dvh flex-col bg-zinc-950 text-zinc-100">
      <header className="flex items-baseline justify-between border-b border-white/10 px-5 py-3">
        <h1 className="text-sm font-semibold tracking-wide">Oil Flow Map</h1>
        <span className="text-xs text-zinc-500">Chokepoint status today — colour; vulnerability — size</span>
      </header>
      <div className="flex-1">
        <Suspense fallback={<div className="grid h-full place-items-center text-sm text-zinc-500">Loading map…</div>}>
          <MapWithData />
        </Suspense>
      </div>
    </main>
  );
}
