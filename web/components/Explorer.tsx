"use client";

import { useEffect, useMemo, useState } from "react";
import OilMap from "@/components/OilMap";
import ChokepointPanel from "@/components/ChokepointPanel";
import CountryPanel from "@/components/CountryPanel";
import PortPanel from "@/components/PortPanel";
import LayerControl from "@/components/LayerControl";
import { ONE_CARGO_MT, rank, type Side } from "@/components/TradeTable";
import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group";
import { Label } from "@/components/ui/label";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { Combobox, ComboboxContent, ComboboxEmpty, ComboboxInput, ComboboxItem, ComboboxList } from "@/components/ui/combobox";
import type { Chokepoint, Country, CountryYear, Dependent, Flow, Port, Refinery, TradeTotals } from "@/lib/data";

const ALL = "all";

type Props = {
  chokepoints: Chokepoint[];
  countries: Country[];
  years: number[];
  initialYear: number;
  initialFlows: Flow[];
};

// Fetch something once per key and keep it
function useFetched<T>(url: string | null): T | null {
  const [store, setStore] = useState<Record<string, T>>({});
  useEffect(() => {
    if (!url || store[url]) return;
    let cancelled = false;
    fetch(url).then((r) => r.json()).then((d: T) => { if (!cancelled) setStore((s) => ({ ...s, [url]: d })); });
    return () => { cancelled = true; };
  }, [url, store]);
  return url ? store[url] ?? null : null;
}

export default function Explorer(p: Props) {
  const [year, setYear] = useState(p.initialYear);
  // One selection at a time: a country (profile panel) or a chokepoint (traffic panel)
  const [country, setCountry] = useState<string>(ALL);
  const [chokepoint, setChokepoint] = useState<string>(ALL);
  // …or a port (tanker panel)
  const [port, setPort] = useState<Port | null>(null);
  const selectCountry = (iso3: string) => { setCountry(iso3); setChokepoint(ALL); setPort(null); };
  const selectChokepoint = (id: string) => { setChokepoint(id); setCountry(ALL); setPort(null); };
  const selectPort = (pt: Port) => { setPort(pt); setCountry(ALL); setChokepoint(ALL); };
  const [showAll, setShowAll] = useState(0);
  const [zoomOut, setZoomOut] = useState(0);       // bumped by a panel's close button: back to the world view
  const [layersOn, setLayersOn] = useState<string[]>(["pipelines", "ports", "chokepoints"]);

  const fetchedFlows = useFetched<Flow[]>(year === p.initialYear ? null : `/api/flows?year=${year}`);
  const flows = useMemo(() => (year === p.initialYear ? p.initialFlows : fetchedFlows ?? []),
    [year, p.initialYear, p.initialFlows, fetchedFlows]);

  const dependents = useFetched<Dependent[]>(chokepoint === ALL ? null : `/api/dependents?chokepoint=${chokepoint}&year=${year}`);
  const history = useFetched<CountryYear[]>(country === ALL ? null : `/api/country?iso3=${country}`);
  const ports = useFetched<Port[]>(layersOn.includes("ports") ? `/api/ports?year=${year}` : null);
  const refineries = useFetched<Refinery[]>(layersOn.includes("refineries") ? "/api/refineries" : null);

  const names = useMemo(() => Object.fromEntries(p.countries.map((c) => [c.iso3, c.name])), [p.countries]);
  const countryIds = useMemo(() => p.countries.map((c) => c.iso3), [p.countries]);

  // Which side of the selected country's trade is shown: its bigger side, until the user switches
  const [sidePick, setSidePick] = useState<{ country: string; side: Side } | null>(null);
  const [worldSide, setWorldSide] = useState<Side>("out");
  const worldOn = layersOn.includes("trade");     // world shading: a layer, off until asked for
  const totals = useFetched<TradeTotals>(worldOn ? "/api/trade-totals" : null);
  const side: Side = country === ALL ? "out" : sidePick?.country === country ? sidePick.side
    : rank(flows, "in", country).reduce((t, r) => t + r.mt, 0) > rank(flows, "out", country).reduce((t, r) => t + r.mt, 0)
      ? "in" : "out";

  // Map shading: the selected country's partners, or the countries behind the selected chokepoint
  // With nothing selected, the world view: every country shaded by its exports or imports
  const partners = useMemo(() => {
    if (country === ALL) {
      if (chokepoint !== ALL || !worldOn) return null;
      // Each country's five biggest partners on that side, for the hover box
      const top: Record<string, { iso3: string; mt: number }[]> = {};
      for (const f of flows) {
        const [k, partner] = worldSide === "out" ? [f.from, f.to] : [f.to, f.from];
        (top[k] ??= []).push({ iso3: partner, mt: f.volumeMt });
      }
      for (const k in top) top[k] = top[k].sort((a, b) => b.mt - a.mt).slice(0, 5);
      // Each country's yearly total on that side, for the hover sparkline (missing years = nothing reported)
      const trend: Record<string, { year: number; mt: number; unreported: boolean }[]> = {};
      for (const [k, rows] of Object.entries(totals ?? {})) {
        trend[k] = p.years.map((y) => {
          const r = rows.find((x) => x.year === y);
          return { year: y, mt: r ? (worldSide === "out" ? r.exportsMt : r.importsMt) : 0,
                   unreported: worldSide === "in" && !r?.importsReported };
        });
      }
      return { side: worldSide, world: true, name: "", year, top, trend,
               volumes: Object.fromEntries(rank(flows, worldSide, null).map((r) => [r.iso3, r.mt])) };
    }
    return {
      side, world: false, name: names[country] ?? country, year,
      // Only partners with at least one tanker cargo are shaded; smaller ones stay grey in the list
      volumes: Object.fromEntries(rank(flows, side, country).filter((r) => r.mt >= ONE_CARGO_MT).map((r) => [r.iso3, r.mt])),
    };
  }, [country, chokepoint, side, worldSide, worldOn, totals, p.years, flows, names, year]);
  const shading = useMemo(() => dependents && Object.fromEntries(dependents.map((d) => [d.iso3,
    d.feeds.length === 0 && d.otherPorts.length === 0 && d.bypass.length === 0 ? "only" : "partly"] as const)),
  [dependents]);
  const selectedCp = p.chokepoints.find((c) => c.id === chokepoint);

  return (
    <div className="relative h-full w-full">
      <OilMap
        chokepoints={p.chokepoints}
        partners={partners}
        showAllPartners={showAll}
        zoomOut={zoomOut}
        shading={shading}
        names={names}
        selectedChokepoint={chokepoint === ALL ? null : chokepoint}
        selectedCountry={country === ALL ? null : country}
        selectedPort={port}
        onPortClick={(pt) => (pt.id === port?.id ? setPort(null) : selectPort(pt))}
        onChokepointClick={(id) => (id === chokepoint ? setChokepoint(ALL) : selectChokepoint(id))}
        showPipelines={layersOn.includes("pipelines")}
        showChokepoints={layersOn.includes("chokepoints")}
        ports={layersOn.includes("ports") ? ports ?? [] : null}
        refineries={layersOn.includes("refineries") ? refineries ?? [] : null}
        onEmptyClick={() => { setCountry(ALL); setChokepoint(ALL); setPort(null); }}
        onCountryClick={(iso3) => (iso3 === country || !names[iso3] ? setCountry(ALL) : selectCountry(iso3))}
      />

      {worldOn && country === ALL && chokepoint === ALL && !port && (
        <div className="absolute bottom-8 left-1/2 z-10 flex -translate-x-1/2 items-center gap-3 rounded-lg border border-white/10 bg-zinc-950/90 px-3 py-2 text-xs text-zinc-300 shadow-xl backdrop-blur">
          <span>World crude trade, {year}</span>
          <span className="flex items-center gap-1 text-zinc-500">
            less
            <span className="h-2 w-20 rounded-full"
                  style={{ background: `linear-gradient(to right, transparent, ${worldSide === "out" ? "#fb923c" : "#38bdf8"})` }} />
            more
          </span>
          <ToggleGroup value={[worldSide]} variant="outline" size="sm"
                       onValueChange={(v) => v[0] && setWorldSide(v[0] as Side)}>
            <ToggleGroupItem value="out">Exports</ToggleGroupItem>
            <ToggleGroupItem value="in">Imports</ToggleGroupItem>
          </ToggleGroup>
        </div>
      )}

      <LayerControl on={layersOn} onChange={(on) => {
        setLayersOn(on);
        if (!on.includes("chokepoints")) setChokepoint(ALL);   // hidden: nothing selected
      }} />

      {/* One column: search on top, then whatever is selected; wider while a profile is open */}
      <aside className={`absolute top-3 left-3 z-10 flex max-h-[calc(100%-1.5rem)] flex-col gap-3 overflow-y-auto rounded-lg border border-white/10 bg-zinc-950/90 p-4 text-sm shadow-xl backdrop-blur transition-[width] duration-200 ${country !== ALL || selectedCp || port ? "w-96" : "w-56"}`}>
        <div className="flex items-center justify-between gap-2">
          <Label>Year</Label>
          <Select items={Object.fromEntries(p.years.map((y) => [y, String(y)]))}
                  value={String(year)} onValueChange={(v) => v && setYear(Number(v))}>
            <SelectTrigger size="sm" className="w-28"><SelectValue /></SelectTrigger>
            <SelectContent>
              {[...p.years].reverse().map((y) => <SelectItem key={y} value={String(y)}>{y}</SelectItem>)}
            </SelectContent>
          </Select>
        </div>

        {country === ALL && !port && (
          <Combobox items={countryIds} value={country === ALL ? null : country}
                    itemToStringLabel={(iso3: string) => names[iso3] ?? iso3}
                    onValueChange={(v) => (v ? selectCountry(v) : setCountry(ALL))}>
            <ComboboxInput placeholder="Select a country" showClear={country !== ALL} className="h-8 w-full" />
            <ComboboxContent>
              <ComboboxEmpty>No country found</ComboboxEmpty>
              <ComboboxList>
                {(iso3: string) => <ComboboxItem key={iso3} value={iso3}>{names[iso3] ?? iso3}</ComboboxItem>}
              </ComboboxList>
            </ComboboxContent>
          </Combobox>
        )}

        {chokepoint !== ALL && (
          <p className="text-xs text-zinc-500">
            Violet: countries behind {selectedCp?.name}. Darker: no other way to the ocean.
          </p>
        )}


        {country !== ALL && (
          <CountryPanel iso3={country} names={names} year={year} flows={flows} history={history}
                        side={side} onSide={(s) => setSidePick({ country, side: s })}
                        onPick={selectCountry} onClose={() => { setCountry(ALL); setZoomOut((n) => n + 1); }}
                        onShowAll={() => setShowAll((n) => n + 1)} />
        )}
        {port && (
          <PortPanel port={port} countryName={names[port.iso3] ?? port.iso3}
                     chokepointName={p.chokepoints.find((c) => c.id === port.chokepoint)?.name ?? null}
                     onCountry={() => selectCountry(port.iso3)}
                     onChokepoint={() => port.chokepoint && selectChokepoint(port.chokepoint)}
                     onClose={() => { setPort(null); setZoomOut((n) => n + 1); }} />
        )}
        {selectedCp && (
          <ChokepointPanel chokepoint={selectedCp} dependents={dependents} year={year}
                           onClose={() => { setChokepoint(ALL); setZoomOut((n) => n + 1); }} />
        )}
      </aside>

    </div>
  );
}
