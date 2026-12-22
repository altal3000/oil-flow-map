"use client";

import { useEffect, useMemo, useState } from "react";
import OilMap from "@/components/OilMap";
import { Label } from "@/components/ui/label";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { Slider } from "@/components/ui/slider";
import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group";
import type { Chokepoint, Country, Flow } from "@/lib/data";

type Direction = "both" | "exports" | "imports";
const ALL = "all";

type Props = {
  chokepoints: Chokepoint[];
  countries: Country[];
  years: number[];
  initialYear: number;
  initialFlows: Flow[];
};

export default function Explorer(p: Props) {
  const [year, setYear] = useState(p.initialYear);
  const [flowsByYear, setFlowsByYear] = useState<Record<number, Flow[]>>({ [p.initialYear]: p.initialFlows });
  const [country, setCountry] = useState<string>(ALL);
  const [direction, setDirection] = useState<Direction>("both");
  const [chokepoint, setChokepoint] = useState<string>(ALL);
  const [minMt, setMinMt] = useState(0);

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

  // No arcs until a country or chokepoint is chosen — the full set is unreadable
  const active = country !== ALL || chokepoint !== ALL;
  const shown = useMemo(() => !active ? [] : all.filter((f) => {
    if (f.volumeMt < minMt) return false;
    if (country !== ALL) {
      const out = f.from === country, inn = f.to === country;
      if (direction === "exports" ? !out : direction === "imports" ? !inn : !(out || inn)) return false;
    }
    if (chokepoint !== ALL && !f.certain.includes(chokepoint) && !f.possible.includes(chokepoint)) return false;
    return true;
  }), [active, all, minMt, country, direction, chokepoint]);

  const totalMt = all.reduce((s, f) => s + f.volumeMt, 0);
  const shownMt = shown.reduce((s, f) => s + f.volumeMt, 0);
  const maxVolume = all.length ? all[0].volumeMt : 1;           // flows arrive sorted by volume

  const cpItems = { [ALL]: "Any chokepoint", ...Object.fromEntries(p.chokepoints.map((c) => [c.id, c.name])) };
  const countryItems = { [ALL]: "All countries", ...names };

  return (
    <div className="relative h-full w-full">
      <OilMap
        chokepoints={p.chokepoints}
        flows={shown}
        names={names}
        maxVolume={maxVolume}
        dimPossibleOf={chokepoint === ALL ? null : chokepoint}
        selectedChokepoint={chokepoint === ALL ? null : chokepoint}
        selectedCountry={country === ALL ? null : country}
        onChokepointClick={(id) => setChokepoint((c) => (c === id ? ALL : id))}
        onCountryClick={(iso3) => setCountry((c) => (c === iso3 || !names[iso3] ? ALL : iso3))}
      />

      <aside className="absolute top-3 left-3 z-10 flex w-72 flex-col gap-3 rounded-lg border border-white/10 bg-zinc-950/90 p-4 text-sm shadow-xl backdrop-blur">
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
          <Select items={countryItems} value={country} onValueChange={(v) => setCountry(v ?? ALL)}>
            <SelectTrigger size="sm" className="w-full"><SelectValue /></SelectTrigger>
            <SelectContent>
              <SelectItem value={ALL}>All countries</SelectItem>
              {p.countries.map((c) => <SelectItem key={c.iso3} value={c.iso3}>{c.name}</SelectItem>)}
            </SelectContent>
          </Select>
          <ToggleGroup value={[direction]} disabled={country === ALL} variant="outline" size="sm"
                       onValueChange={(v) => v[0] && setDirection(v[0] as Direction)} className="w-full">
            <ToggleGroupItem value="both" className="flex-1">Both</ToggleGroupItem>
            <ToggleGroupItem value="exports" className="flex-1">Exports</ToggleGroupItem>
            <ToggleGroupItem value="imports" className="flex-1">Imports</ToggleGroupItem>
          </ToggleGroup>
        </div>

        <div className="flex flex-col gap-1.5">
          <Label>Passing through</Label>
          <Select items={cpItems} value={chokepoint} onValueChange={(v) => setChokepoint(v ?? ALL)}>
            <SelectTrigger size="sm" className="w-full"><SelectValue /></SelectTrigger>
            <SelectContent>
              <SelectItem value={ALL}>Any chokepoint</SelectItem>
              {p.chokepoints.map((c) => <SelectItem key={c.id} value={c.id}>{c.name}</SelectItem>)}
            </SelectContent>
          </Select>
          {chokepoint !== ALL && (
            <p className="text-xs text-zinc-500">Bright: every sea route passes it. Faint: some routes do.</p>
          )}
        </div>

        <div className="flex flex-col gap-2">
          <div className="flex justify-between">
            <Label>Minimum flow</Label>
            <span className="text-xs text-zinc-400">{minMt} Mt / year</span>
          </div>
          <Slider min={0} max={50} step={1} value={minMt} onValueChange={(v) => setMinMt(v as number)} />
        </div>

        <p className="border-t border-white/10 pt-3 text-xs text-zinc-400">
          {loading ? "Loading…" : !active ? "Choose a country or chokepoint — or click one on the map — to see its crude flows." : <>
            {shown.length} flows, {shownMt.toFixed(0)} Mt
            {totalMt > 0 && <> — {Math.round((100 * shownMt) / totalMt)}% of world crude trade in {year}</>}
          </>}
        </p>
      </aside>
    </div>
  );
}
