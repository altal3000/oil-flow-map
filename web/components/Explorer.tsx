"use client";

import { Search } from "lucide-react";
import { useEffect, useMemo, useRef, useState } from "react";
import OilMap from "@/components/OilMap";
import ChokepointPanel from "@/components/ChokepointPanel";
import CountryPanel from "@/components/CountryPanel";
import PortPanel from "@/components/PortPanel";
import LayerControl from "@/components/LayerControl";
import { ONE_CARGO_MT, rank, type Side } from "@/components/TradeTable";
import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group";
import YearSelect from "@/components/YearSelect";
import { useNarrow } from "@/lib/useNarrow";
import { InputGroupAddon } from "@/components/ui/input-group";
import { Combobox, ComboboxContent, ComboboxEmpty, ComboboxInput, ComboboxItem, ComboboxList } from "@/components/ui/combobox";
import type { Chokepoint, Country, CountryYear, Dependent, Flow, Port, Refinery, TradeTotals } from "@/lib/data";

type Drawer = "half" | "full";
const DRAWER_CLASS: Record<Drawer, string> = {
  half: "max-md:max-h-[50%]",
  full: "max-md:max-h-[calc(100%-0.75rem)]",
};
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

const NONE: Dependent[] = [];          // stable empty lists (no new array each render)
const NO_YEARS: CountryYear[] = [];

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
  // Phones: the panel is a drawer, half or full height; a new selection opens it at half
  const [drawer, setDrawer] = useState<{ key: string; size: Drawer }>({ key: "", size: "half" });
  // A drag on the handle: where it started, the drawer's height then, and its height now (follows the finger)
  const [drag, setDrag] = useState<{ y: number; h: number; now: number } | null>(null);
  const asideRef = useRef<HTMLElement>(null);
  const narrow = useNarrow();
  const [zoomOut, setZoomOut] = useState(0);       // bumped by a panel's close button: back to the world view
  const [layersOn, setLayersOn] = useState<string[]>(["pipelines", "ports", "chokepoints"]);

  const fetchedFlows = useFetched<Flow[]>(year === p.initialYear ? null : `/data/flows/${year}.json`);
  const flows = useMemo(() => (year === p.initialYear ? p.initialFlows : fetchedFlows ?? []),
    [year, p.initialYear, p.initialFlows, fetchedFlows]);

  const dependentsByCp = useFetched<Record<string, Dependent[]>>(chokepoint === ALL ? null : `/data/dependents/${year}.json`);
  const dependents = chokepoint === ALL ? null : dependentsByCp?.[chokepoint] ?? (dependentsByCp ? NONE : null);
  const histories = useFetched<Record<string, CountryYear[]>>(country === ALL ? null : "/data/country-history.json");
  const history = country === ALL ? null : histories?.[country] ?? (histories ? NO_YEARS : null);
  const ports = useFetched<Port[]>(layersOn.includes("ports") ? `/data/ports/${year}.json` : null);
  const refineries = useFetched<Refinery[]>(layersOn.includes("refineries") ? "/data/refineries.json" : null);

  const names = useMemo(() => Object.fromEntries(p.countries.map((c) => [c.iso3, c.name])), [p.countries]);
  const countryIds = useMemo(() => p.countries.map((c) => c.iso3), [p.countries]);

  // Which side of the selected country's trade is shown: its bigger side, until the user switches
  const [sidePick, setSidePick] = useState<{ country: string; side: Side } | null>(null);
  const [worldSide, setWorldSide] = useState<Side>("out");
  const worldOn = layersOn.includes("trade");     // world shading: a layer, off until asked for
  const totals = useFetched<TradeTotals>(worldOn ? "/data/trade-totals.json" : null);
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
  const selKey = `${country}|${chokepoint}|${port?.id ?? ""}`;
  const size = drawer.key === selKey ? drawer.size : "half";
  // The drawer follows the finger. Let go: up = full; down = half from full, or closed (as a tap on the sea does); a tap goes half <-> full
  const moveDrag = (y: number) => {
    if (!drag) return;
    const max = (asideRef.current?.parentElement?.clientHeight ?? 800) - 12;
    setDrag({ ...drag, now: Math.min(max, Math.max(0, drag.h - (y - drag.y))) });
  };
  const endDrag = (y: number, content = false) => {
    if (!drag) return;
    const d = y - drag.y;
    const box = asideRef.current?.parentElement?.clientHeight ?? 800;
    setDrag(null);
    if (content && d <= 10) return;   // a pull on the content that came back: nothing changes
    if (Math.abs(d) <= 10) { setDrawer({ key: selKey, size: size === "full" ? "half" : "full" }); return; }
    if (d < 0) { setDrawer({ key: selKey, size: "full" }); return; }
    if (size === "full" && drag.h - d > box * 0.5) { setDrawer({ key: selKey, size: "half" }); return; }
    setCountry(ALL); setChokepoint(ALL); setPort(null); setZoomOut((n) => n + 1);
  };

  // Phones: pulling the content down while it is scrolled to the top drags the drawer, as on the handle
  const dragFns = useRef({ moveDrag, endDrag });
  useEffect(() => { dragFns.current = { moveDrag, endDrag }; });
  const panelOpen = country !== ALL || !!selectedCp || !!port;
  useEffect(() => {
    const el = asideRef.current;
    if (!el || !panelOpen) return;
    let startY = 0, mode: "drag" | "scroll" | null = null;
    const start = (e: TouchEvent) => {
      const onHandle = (e.target as Element).closest("[data-handle]");
      mode = onHandle || window.innerWidth >= 768 || e.touches.length > 1 ? "scroll" : null;
      startY = e.touches[0].clientY;
    };
    const move = (e: TouchEvent) => {
      const y = e.touches[0].clientY;
      if (mode === null && Math.abs(y - startY) > 10) {
        if (el.scrollTop <= 0 && y > startY) {
          mode = "drag";
          const h = el.offsetHeight;
          setDrag({ y: startY, h, now: h });
        } else mode = "scroll";
      }
      if (mode === "drag") { e.preventDefault(); dragFns.current.moveDrag(y); }
    };
    const end = (e: TouchEvent) => {
      if (mode === "drag") dragFns.current.endDrag(e.changedTouches[0].clientY, true);
      mode = null;
    };
    el.addEventListener("touchstart", start, { passive: true });
    el.addEventListener("touchmove", move, { passive: false });
    el.addEventListener("touchend", end);
    el.addEventListener("touchcancel", end);
    return () => {
      el.removeEventListener("touchstart", start);
      el.removeEventListener("touchmove", move);
      el.removeEventListener("touchend", end);
      el.removeEventListener("touchcancel", end);
    };
  }, [panelOpen]);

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
        portYear={year}
        refineries={layersOn.includes("refineries") ? refineries ?? [] : null}
        onEmptyClick={() => { setCountry(ALL); setChokepoint(ALL); setPort(null); }}
        onCountryClick={(iso3) => (iso3 === country || !names[iso3] ? setCountry(ALL) : selectCountry(iso3))}
      />

      {worldOn && country === ALL && chokepoint === ALL && !port && (
        <div className="absolute bottom-8 left-1/2 z-10 flex -translate-x-1/2 items-center gap-3 max-md:w-[calc(100%-1.5rem)] max-md:flex-wrap max-md:justify-center rounded-lg border border-white/10 bg-zinc-950/90 px-3 py-2 text-xs text-zinc-300 shadow-xl backdrop-blur">
          <span className="flex items-center gap-2">World crude trade <YearSelect years={p.years} year={year} onYear={setYear} /></span>
          <span className="flex items-center gap-1 text-dim">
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
      <aside ref={asideRef} style={drag ? { height: drag.now, maxHeight: "none", transition: "none" } : undefined}
             className={`absolute top-3 left-3 z-10 flex max-h-[calc(100%-1.5rem)] flex-col gap-3 text-sm transition-[width,max-height] duration-200 ${country !== ALL || selectedCp || port
        ? `w-96 overflow-y-auto rounded-lg border border-white/10 bg-zinc-950/90 p-4 shadow-xl backdrop-blur max-md:inset-x-0 max-md:top-auto max-md:bottom-0 max-md:w-auto max-md:overscroll-contain max-md:rounded-b-none max-md:border-x-0 max-md:border-b-0 max-md:pt-0 max-md:pb-[calc(1rem+env(safe-area-inset-bottom))] ${DRAWER_CLASS[size]}`   // phones: a drawer at the bottom
        : "w-56 max-md:w-44"}`}>   {/* nothing open: just the search field on the map */}
        {(country !== ALL || selectedCp || port) && (
          <button data-handle aria-label={size === "full" ? "Shrink the panel" : "Enlarge the panel"}
                  onPointerDown={(e) => {
                    e.currentTarget.setPointerCapture(e.pointerId);
                    const h = asideRef.current?.offsetHeight ?? 0;
                    setDrag({ y: e.clientY, h, now: h });
                  }}
                  onPointerMove={(e) => moveDrag(e.clientY)} onPointerUp={(e) => endDrag(e.clientY)}
                  onPointerCancel={() => setDrag(null)}
                  className="sticky top-0 z-10 -mx-4 -mb-1 flex shrink-0 touch-none justify-center bg-zinc-950 pt-2 pb-3 md:hidden">
            <span className="h-1 w-10 rounded-full bg-zinc-500" />
          </button>
        )}
        {country === ALL && !port && chokepoint === ALL && (
          <Combobox items={countryIds} value={country === ALL ? null : country}
                    itemToStringLabel={(iso3: string) => names[iso3] ?? iso3}
                    onValueChange={(v) => (v ? selectCountry(v) : setCountry(ALL))}>
            <ComboboxInput placeholder={narrow ? "Country" : "Search a country"} showTrigger={false}
                           showClear={country !== ALL} className="h-9 w-full bg-zinc-900! shadow-lg shadow-black/50">
              <InputGroupAddon align="inline-start"><Search className="size-4 text-dim" /></InputGroupAddon>
            </ComboboxInput>
            <ComboboxContent>
              <ComboboxEmpty>No country found</ComboboxEmpty>
              <ComboboxList>
                {(iso3: string) => <ComboboxItem key={iso3} value={iso3}>{names[iso3] ?? iso3}</ComboboxItem>}
              </ComboboxList>
            </ComboboxContent>
          </Combobox>
        )}



        {country !== ALL && (
          <CountryPanel iso3={country} names={names} year={year} years={p.years} onYear={setYear} flows={flows} history={history}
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
          <ChokepointPanel chokepoint={selectedCp} all={p.chokepoints} dependents={dependents} year={year}
                           onClose={() => { setChokepoint(ALL); setZoomOut((n) => n + 1); }} />
        )}
      </aside>

    </div>
  );
}
