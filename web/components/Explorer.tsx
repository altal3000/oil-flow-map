"use client";

import { useEffect, useMemo, useState } from "react";
import OilMap from "@/components/OilMap";
import ChokepointPanel from "@/components/ChokepointPanel";
import CountryHistory from "@/components/CountryHistory";
import LayerControl from "@/components/LayerControl";
import TradeTable from "@/components/TradeTable";
import { formatVolume } from "@/lib/format";
import { Label } from "@/components/ui/label";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { Slider } from "@/components/ui/slider";
import { Combobox, ComboboxContent, ComboboxEmpty, ComboboxInput, ComboboxItem, ComboboxList } from "@/components/ui/combobox";
import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group";
import type { Chokepoint, Country, CountryYear, Dependent, Flow, Port, Refinery } from "@/lib/data";

type Direction = "both" | "exports" | "imports";
const ALL = "all";

type Props = {
  chokepoints: Chokepoint[];
  countries: Country[];
  years: number[];
  initialYear: number;
  initialFlows: Flow[];
};

const MIN_STOPS = [0, 0.1, 0.5, 1, 2, 5, 10, 20, 50];

export default function Explorer(p: Props) {
  const [year, setYear] = useState(p.initialYear);
  const [flowsByYear, setFlowsByYear] = useState<Record<number, Flow[]>>({ [p.initialYear]: p.initialFlows });
  const [country, setCountry] = useState<string>(ALL);
  const [direction, setDirection] = useState<Direction>("both");
  const [chokepoint, setChokepoint] = useState<string>(ALL);
  // Minimum-flow stops; default hides flows under about one tanker cargo a year (0.1 Mt)
  const [minStep, setMinStep] = useState(1);
  const minMt = MIN_STOPS[minStep];

  // Countries behind the selected chokepoint (geography), for the panel and the map
  const [deps, setDeps] = useState<{ key: string; data: Dependent[] } | null>(null);
  const depKey = `${chokepoint}:${year}`;
  useEffect(() => {
    if (chokepoint === ALL) return;
    let cancelled = false;
    fetch(`/api/dependents?chokepoint=${chokepoint}&year=${year}`)
      .then((r) => r.json())
      .then((data: Dependent[]) => { if (!cancelled) setDeps({ key: `${chokepoint}:${year}`, data }); });
    return () => { cancelled = true; };
  }, [chokepoint, year]);
  const dependents = chokepoint !== ALL && deps?.key === depKey ? deps.data : null;

  // Map layers, and the ports of the chosen year
  const [layersOn, setLayersOn] = useState<string[]>(["pipelines", "ports", "chokepoints"]);
  // The selected country over the years (EIA balance, UN trade), fetched once per country
  const [history, setHistory] = useState<Record<string, CountryYear[]>>({});
  useEffect(() => {
    if (country === ALL || history[country]) return;
    let cancelled = false;
    fetch(`/api/country?iso3=${country}`).then((r) => r.json())
      .then((d: CountryYear[]) => { if (!cancelled) setHistory((h) => ({ ...h, [country]: d })); });
    return () => { cancelled = true; };
  }, [country, history]);

  // Refineries: fetched once, the first time the layer is switched on
  const [refineries, setRefineries] = useState<Refinery[] | null>(null);
  const refineriesOn = layersOn.includes("refineries");
  useEffect(() => {
    if (!refineriesOn || refineries) return;
    let cancelled = false;
    fetch("/api/refineries").then((r) => r.json())
      .then((d: Refinery[]) => { if (!cancelled) setRefineries(d); });
    return () => { cancelled = true; };
  }, [refineriesOn, refineries]);
  const [portsByYear, setPortsByYear] = useState<Record<number, Port[]>>({});
  const portsOn = layersOn.includes("ports");
  useEffect(() => {
    if (!portsOn || portsByYear[year]) return;
    let cancelled = false;
    fetch(`/api/ports?year=${year}`)
      .then((r) => r.json())
      .then((d: Port[]) => { if (!cancelled) setPortsByYear((m) => ({ ...m, [year]: d })); });
    return () => { cancelled = true; };
  }, [portsOn, year, portsByYear]);

  // Fetch a year's flows the first time it is chosen
  useEffect(() => {
    if (flowsByYear[year]) return;
    let cancelled = false;
    fetch(`/api/flows?year=${year}`)
      .then((r) => r.json())
      .then((f: Flow[]) => { if (!cancelled) setFlowsByYear((m) => ({ ...m, [year]: f })); });
    return () => { cancelled = true; };
  }, [year, flowsByYear]);

  const names = useMemo(() => Object.fromEntries(p.countries.map((c) => [c.iso3, c.name])), [p.countries]);
  const loading = !flowsByYear[year];
  const all = useMemo(() => flowsByYear[year] ?? [], [flowsByYear, year]);

  // No arcs until a country is chosen — the full set is unreadable
  const active = country !== ALL;
  const shown = useMemo(() => !active ? [] : all.filter((f) => {
    if (f.volumeMt < minMt) return false;
    const out = f.from === country, inn = f.to === country;
    return direction === "exports" ? out : direction === "imports" ? inn : out || inn;
  }), [active, all, minMt, country, direction]);

  // Chokepoint view: shade the countries behind it — darker where it is their only way out
  const shading = useMemo(() => dependents && Object.fromEntries(dependents.map((d) => [d.iso3,
    d.feeds.length === 0 && d.otherPorts.length === 0 && d.bypass.length === 0 ? "only" : "partly"] as const)),
  [dependents]);
  const selectedCp = p.chokepoints.find((c) => c.id === chokepoint);

  const totalMt = all.reduce((s, f) => s + f.volumeMt, 0);
  const shownMt = shown.reduce((s, f) => s + f.volumeMt, 0);
  const maxVolume = all.length ? all[0].volumeMt : 1;           // flows arrive sorted by volume

  const countryIds = p.countries.map((c) => c.iso3);

  return (
    <div className="relative h-full w-full">
      <OilMap
        chokepoints={p.chokepoints}
        flows={shown}
        shading={shading}
        names={names}
        maxVolume={maxVolume}
        selectedChokepoint={chokepoint === ALL ? null : chokepoint}
        selectedCountry={country === ALL ? null : country}
        onChokepointClick={(id) => setChokepoint((c) => (c === id ? ALL : id))}
        showPipelines={layersOn.includes("pipelines")}
        showChokepoints={layersOn.includes("chokepoints")}
        ports={portsOn ? portsByYear[year] ?? [] : null}
        refineries={refineriesOn ? refineries ?? [] : null}
        onEmptyClick={() => { setCountry(ALL); setChokepoint(ALL); }}
        onCountryClick={(iso3) => setCountry((c) => (c === iso3 || !names[iso3] ? ALL : iso3))}
      />

      <LayerControl on={layersOn} onChange={(on) => {
        setLayersOn(on);
        if (!on.includes("chokepoints")) setChokepoint(ALL);   // hidden: nothing selected
      }} />

      <aside className="absolute top-3 left-3 z-10 flex max-h-[calc(100%-1.5rem)] w-72 flex-col gap-3 overflow-y-auto rounded-lg border border-white/10 bg-zinc-950/90 p-4 text-sm shadow-xl backdrop-blur">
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

        <div className="flex flex-col gap-1.5">
          <Label>Country</Label>
          <Combobox items={countryIds} value={country === ALL ? null : country}
                    itemToStringLabel={(iso3: string) => names[iso3] ?? iso3}
                    onValueChange={(v) => setCountry(v ?? ALL)}>
            <ComboboxInput placeholder="Select a country" showClear={country !== ALL} className="h-8 w-full" />
            <ComboboxContent>
              <ComboboxEmpty>No country found</ComboboxEmpty>
              <ComboboxList>
                {(iso3: string) => <ComboboxItem key={iso3} value={iso3}>{names[iso3] ?? iso3}</ComboboxItem>}
              </ComboboxList>
            </ComboboxContent>
          </Combobox>
          <ToggleGroup value={[direction]} disabled={country === ALL} variant="outline" size="sm"
                       onValueChange={(v) => v[0] && setDirection(v[0] as Direction)} className="w-full">
            <ToggleGroupItem value="both" className="flex-1">Both</ToggleGroupItem>
            <ToggleGroupItem value="exports" className="flex-1">Exports</ToggleGroupItem>
            <ToggleGroupItem value="imports" className="flex-1">Imports</ToggleGroupItem>
          </ToggleGroup>
        </div>

        {chokepoint !== ALL && (
          <p className="text-xs text-zinc-500">
            Violet: countries behind {selectedCp?.name}. Darker: no other way to the ocean.
          </p>
        )}

        <div className="flex flex-col gap-2">
          <div className="flex justify-between">
            <Label>Minimum flow</Label>
            <span className="text-xs text-zinc-400">{minMt === 0 ? "all flows" : `${minMt} Mt / year`}</span>
          </div>
          <Slider min={0} max={MIN_STOPS.length - 1} step={1} value={[minStep]}
                  onValueChange={(v) => setMinStep(Array.isArray(v) ? v[0] : v)} />
        </div>

        <p className="border-t border-white/10 pt-3 text-xs text-zinc-400">
          {loading ? "Loading…" : !active ? "Choose a country — or click one on the map — to see its crude trade." : <>
            {shown.length} {shown.length === 1 ? "flow" : "flows"}, {formatVolume(shownMt)}
            {totalMt > 0 && <> — {shownMt / totalMt < 0.01 ? "under 1" : Math.round((100 * shownMt) / totalMt)}% of world crude trade in {year}</>}
          </>}
        </p>

        {!loading && (
          <TradeTable flows={active ? all.filter((f) => f.volumeMt >= minMt) : all}
                      allFlows={all} country={active ? country : null} names={names} year={year}
                      onPick={(iso3) => setCountry(iso3)} />
        )}

        {active && (
          <div className="border-t border-white/10 pt-3">
            <CountryHistory name={names[country] ?? country} years={history[country] ?? null} />
          </div>
        )}
      </aside>

      {selectedCp && (
        <ChokepointPanel chokepoint={selectedCp} dependents={dependents} year={year}
                         onClose={() => setChokepoint(ALL)} />
      )}
    </div>
  );
}
