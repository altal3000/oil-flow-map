"use client";

import { useMemo, useState } from "react";
import { CartesianGrid, Legend, Line, LineChart, ReferenceLine, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group";
import type { MarketDay, OutlookMonth } from "@/lib/data";
import { PIN } from "@/lib/useTouchRelease";

// Validated categorical slots (dark surface): blue, orange, aqua
const BLUE = "#338ced", ORANGE = "#e76624", AQUA = "#00a888";
const AXIS = { fill: "#a1a1aa", fontSize: 11 };
const GRID = "#27272a";
const GUIDE = "#71717a";      // zero / 100 / today lines: 3:1 against the panel (the grid stays faint)
const ANIM = 500;     // ms; Recharts default is 1500
const TIP = { background: "#18181b", border: "1px solid #3f3f46", fontSize: 12 };

const RANGES = [
  { id: "3m", short: "3m", label: "3 months", months: 3 },
  { id: "6m", short: "6m", label: "6 months", months: 6 },
  { id: "1y", short: "1y", label: "1 year", months: 12 },
  { id: "2y", short: "2y", label: "2 years", months: 24 },
  { id: "all", short: "All", label: "Since 2023", months: null },
] as const;
type RangeId = (typeof RANGES)[number]["id"];

const day = (iso: string) =>
  new Date(`${iso}T00:00:00Z`).toLocaleDateString("en-GB", { day: "numeric", month: "short", year: "numeric", timeZone: "UTC" });
const month = (iso: string) =>
  new Date(`${iso}T00:00:00Z`).toLocaleDateString("en-GB", { month: "short", year: "2-digit", timeZone: "UTC" });
const usd = (v: number) => `$${v.toFixed(2)}`;

type Row = MarketDay & { spread: number | null; froI: number | null; dhtI: number | null; inswI: number | null };

export default function PricesView({ days, outlook }: { days: MarketDay[]; outlook: OutlookMonth[] }) {
  const [range, setRange] = useState<RangeId>("1y");
  const [tipOff, setTipOff] = useState(false);
  const [pin, setPin] = useState<typeof PIN>();   // touched: tooltips sit at the top of the chart, clear of the finger

  const rows: Row[] = useMemo(() => {
    const r = RANGES.find((x) => x.id === range)!;
    let shown = days;
    if (r.months && days.length) {
      const from = new Date(`${days[days.length - 1].date}T00:00:00Z`);
      from.setUTCMonth(from.getUTCMonth() - r.months);
      const cut = from.toISOString().slice(0, 10);
      shown = days.filter((d) => d.date >= cut);
    }
    // Tanker shares indexed to 100 at their first close in the range
    const base = (k: "fro" | "dht" | "insw") => shown.find((d) => d[k] != null)?.[k] ?? null;
    const b = { fro: base("fro"), dht: base("dht"), insw: base("insw") };
    const idx = (v: number | null, b0: number | null) => (v != null && b0 ? (100 * v) / b0 : null);
    return shown.map((d) => ({
      ...d,
      spread: d.brent != null && d.wti != null ? d.brent - d.wti : null,
      froI: idx(d.fro, b.fro), dhtI: idx(d.dht, b.dht), inswI: idx(d.insw, b.insw),
    }));
  }, [days, range]);

  if (!rows.length) return <p className="p-6 text-sm text-dim">No price data.</p>;
  const first = rows[0], last = rows[rows.length - 1];
  const firstOf = (k: "brent" | "wti" | "spread") => rows.find((r) => r[k] != null)?.[k] ?? null;
  const lastOf = (k: "brent" | "wti" | "spread") => [...rows].reverse().find((r) => r[k] != null)?.[k] ?? null;

  return (
    // Touch: lifting the finger hides the tooltip and its line (a mouse leaving the chart does that already)
    <div className="mx-auto flex w-full max-w-6xl flex-col gap-6 px-3 pb-6 md:px-5"
         onTouchStart={() => { setTipOff(false); setPin(PIN); }} onTouchEnd={() => setTipOff(true)}>
      {/* The period stays in view under the site header while the charts scroll */}
      <div className="sticky top-(--header-h) z-10 -mx-3 flex flex-wrap items-center justify-between gap-3 bg-zinc-950 px-3 py-3 md:-mx-5 md:px-5">
        <p className="text-sm text-zinc-400">Last close {day(last.date)}</p>
        <ToggleGroup value={[range]} variant="outline" size="sm" onValueChange={(v) => v[0] && setRange(v[0] as RangeId)}>
          {RANGES.map((r) => <ToggleGroupItem key={r.id} value={r.id} aria-label={r.label}>
            <span className="md:hidden">{r.short}</span><span className="max-md:hidden">{r.label}</span>
          </ToggleGroupItem>)}
        </ToggleGroup>
      </div>

      <div className="grid grid-cols-3 gap-2 md:gap-3">
        <Stat label="Brent" unit="$ per barrel" now={lastOf("brent")} then={firstOf("brent")} since={first.date} />
        <Stat label="WTI" unit="$ per barrel" now={lastOf("wti")} then={firstOf("wti")} since={first.date} />
        <Stat label="Brent minus WTI" short="Brent − WTI" unit="$ per barrel" now={lastOf("spread")} then={firstOf("spread")} since={first.date} />
      </div>

      <Panel tall title="Brent and WTI" note="Front-month futures, $ per barrel. Brent is the benchmark for crude shipped by sea; WTI for crude delivered inland in the United States.">
        <LineChart data={rows} margin={{ top: 8, right: 8, bottom: 0, left: 0 }}>
          <CartesianGrid vertical={false} stroke={GRID} />
          <XAxis dataKey="date" tickFormatter={month} minTickGap={40} tick={AXIS} axisLine={false} tickLine={false} />
          <YAxis domain={["auto", "auto"]} tickFormatter={(v: number) => `$${v}`} tick={AXIS} axisLine={false} tickLine={false} width={44} />
          <Tooltip active={tipOff ? false : undefined} position={pin} contentStyle={TIP} labelStyle={{ color: "#e4e4e7" }} labelFormatter={(l) => day(String(l))} formatter={(v) => usd(Number(v))} />
          <Legend wrapperStyle={{ fontSize: 12 }} />
          <Line dataKey="brent" name="Brent" stroke={BLUE} strokeWidth={2} dot={false} activeDot={tipOff ? false : undefined} connectNulls animationDuration={ANIM} />
          <Line dataKey="wti" name="WTI" stroke={ORANGE} strokeWidth={2} dot={false} activeDot={tipOff ? false : undefined} connectNulls animationDuration={ANIM} />
        </LineChart>
      </Panel>

      <section className="flex flex-col gap-3">
        <div>
          <h2 className="text-sm font-medium">Signs of stress at sea</h2>
          <p className="text-xs text-dim">Two market signals behind the chokepoint status on the map.</p>
        </div>
        <div className="grid gap-6 md:grid-cols-2">
      <Panel title="Brent minus WTI" note="How much more a barrel of Brent costs than one of WTI, $ per barrel. It widens when crude shipped by sea gets scarce, or when US crude cannot get out.">
        <LineChart data={rows} margin={{ top: 8, right: 8, bottom: 0, left: 0 }}>
          <CartesianGrid vertical={false} stroke={GRID} />
          <XAxis dataKey="date" tickFormatter={month} minTickGap={40} tick={AXIS} axisLine={false} tickLine={false} />
          <YAxis domain={["auto", "auto"]} tickFormatter={(v: number) => `$${v}`} tick={AXIS} axisLine={false} tickLine={false} width={44} />
          <ReferenceLine y={0} stroke={GUIDE} />
          <Tooltip active={tipOff ? false : undefined} position={pin} contentStyle={TIP} labelStyle={{ color: "#e4e4e7" }} labelFormatter={(l) => day(String(l))} formatter={(v) => usd(Number(v))} />
          <Line dataKey="spread" name="Brent minus WTI" stroke={BLUE} strokeWidth={2} dot={false} activeDot={tipOff ? false : undefined} connectNulls animationDuration={ANIM} />
        </LineChart>
      </Panel>

      <Panel title="Tanker shipping shares"
             note="Share prices of three crude tanker owners, set to 100 on the first day of the range. Freight rates themselves are not freely published; these shares tend to move with them.">
        <LineChart data={rows} margin={{ top: 8, right: 8, bottom: 0, left: 0 }}>
          <CartesianGrid vertical={false} stroke={GRID} />
          <XAxis dataKey="date" tickFormatter={month} minTickGap={40} tick={AXIS} axisLine={false} tickLine={false} />
          <YAxis domain={["auto", "auto"]} tick={AXIS} axisLine={false} tickLine={false} width={44} />
          <ReferenceLine y={100} stroke={GUIDE} />
          <Tooltip active={tipOff ? false : undefined} position={pin} contentStyle={TIP} labelStyle={{ color: "#e4e4e7" }} labelFormatter={(l) => day(String(l))} formatter={(v) => Number(v).toFixed(0)} />
          <Legend wrapperStyle={{ fontSize: 12 }} />
          <Line dataKey="froI" name="Frontline (FRO)" stroke={BLUE} strokeWidth={2} dot={false} activeDot={tipOff ? false : undefined} connectNulls animationDuration={ANIM} />
          <Line dataKey="dhtI" name="DHT Holdings (DHT)" stroke={ORANGE} strokeWidth={2} dot={false} activeDot={tipOff ? false : undefined} connectNulls animationDuration={ANIM} />
          <Line dataKey="inswI" name="International Seaways (INSW)" stroke={AQUA} strokeWidth={2} dot={false} activeDot={tipOff ? false : undefined} connectNulls animationDuration={ANIM} />
        </LineChart>
      </Panel>
        </div>
      </section>

      <Outlook months={outlook} tipOff={tipOff} pin={pin} />
    </div>
  );
}

function Stat({ label, short, unit, now, then, since }: {
  label: string; short?: string; unit: string; now: number | null; then: number | null; since: string;
}) {
  const change = now != null && then != null ? now - then : null;
  return (
    <div className="rounded-lg border border-white/10 bg-zinc-900/60 p-2.5 md:p-4">
      {/* Phones: a short label, so all three stay on one line and the numbers line up */}
      <div className="truncate text-xs text-zinc-400">{short ? <><span className="md:hidden">{short}</span><span className="max-md:hidden">{label}</span></> : label}</div>
      <div className="mt-1 text-lg font-semibold tabular-nums md:text-2xl">{now != null ? usd(now) : "–"}</div>
      <div className="text-xs text-dim">{unit}</div>
      {change != null && (
        <div className="mt-2 text-[11px] text-zinc-400 md:text-xs">
          {change >= 0 ? "+" : "−"}{usd(Math.abs(change))} <span className="max-md:block">since {day(since)}</span>
        </div>
      )}
    </div>
  );
}

function Panel({ title, note, tall, children }: {
  title: string; note: string; tall?: boolean; children: React.ReactElement;
}) {
  return (
    <section className="rounded-lg border border-white/10 bg-zinc-900/40 p-4">
      <h2 className="text-sm font-medium">{title}</h2>
      <p className="mt-0.5 text-xs text-dim">{note}</p>
      <div className={`touch-pan-y ${tall ? "mt-3 h-80" : "mt-3 h-64"}`}>
        <ResponsiveContainer width="100%" height="100%">{children}</ResponsiveContainer>
      </div>
    </section>
  );
}

// EIA monthly averages: solid = history, dashed = forecast; the last history month starts the dashes
function Outlook({ months, tipOff, pin }: { months: OutlookMonth[]; tipOff: boolean; pin?: typeof PIN }) {
  const shown = months.filter((m) => m.month >= "2025-01");
  const lastHist = shown.filter((m) => !m.forecast).at(-1)?.month;
  const data = shown.map((m) => ({
    month: m.month,
    brentH: m.forecast ? null : m.brent, wtiH: m.forecast ? null : m.wti,
    brentF: m.forecast || m.month === lastHist ? m.brent : null,
    wtiF: m.forecast || m.month === lastHist ? m.wti : null,
  }));
  const end = shown.at(-1);
  if (!end) return null;
  const mon = (ym: string) => month(`${ym}-01`);
  const label = (ym: string) => new Date(`${ym}-01T00:00:00Z`).toLocaleDateString("en-GB", { month: "long", year: "numeric", timeZone: "UTC" });
  return (
    <Panel title="EIA forecast"
           note={`Monthly average spot prices, $ per barrel. Solid: past months; dashed: the forecast of the U.S. Energy Information Administration (Short-Term Energy Outlook, updated monthly). It expects Brent at $${end.brent} and WTI at $${end.wti} in ${label(end.month)}.`}>
      <LineChart data={data} margin={{ top: 8, right: 8, bottom: 0, left: 0 }}>
        <CartesianGrid vertical={false} stroke={GRID} />
        <XAxis dataKey="month" tickFormatter={mon} minTickGap={30} tick={AXIS} axisLine={false} tickLine={false} />
        <YAxis domain={["auto", "auto"]} tickFormatter={(v: number) => `$${v}`} tick={AXIS} axisLine={false} tickLine={false} width={44} />
        {lastHist && <ReferenceLine x={lastHist} stroke={GUIDE} strokeDasharray="2 2" />}
        <Tooltip active={tipOff ? false : undefined} position={pin} contentStyle={TIP} labelStyle={{ color: "#e4e4e7" }} labelFormatter={(l) => label(String(l))}
                 formatter={(v, n) => [usd(Number(v)), String(n)]} />
        <Legend wrapperStyle={{ fontSize: 12 }} />
        <Line dataKey="brentH" name="Brent" stroke={BLUE} strokeWidth={2} dot={false} activeDot={tipOff ? false : undefined} animationDuration={ANIM} />
        <Line dataKey="wtiH" name="WTI" stroke={ORANGE} strokeWidth={2} dot={false} activeDot={tipOff ? false : undefined} animationDuration={ANIM} />
        <Line dataKey="brentF" name="Brent forecast" stroke={BLUE} strokeWidth={2} strokeDasharray="5 4" dot={false} activeDot={tipOff ? false : undefined} legendType="none" animationDuration={ANIM} />
        <Line dataKey="wtiF" name="WTI forecast" stroke={ORANGE} strokeWidth={2} strokeDasharray="5 4" dot={false} activeDot={tipOff ? false : undefined} legendType="none" animationDuration={ANIM} />
      </LineChart>
    </Panel>
  );
}
