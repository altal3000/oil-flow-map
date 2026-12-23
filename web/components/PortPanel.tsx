"use client";

import { useEffect, useMemo, useState } from "react";
import { CartesianGrid, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import type { Port, PortDetail } from "@/lib/data";

const LOADED = "#fb923c", UNLOADED = "#38bdf8";   // same as the map: orange = out, blue = in
const DAY = 86_400_000;

type Props = {
  port: Port;
  countryName: string;
  chokepointName: string | null;
  onCountry: () => void;
  onChokepoint: () => void;
  onClose: () => void;
};

type Month = { month: string; loaded: number; unloaded: number };   // million tonnes

// Weekly tonnes spread evenly over their 7 days, summed per calendar month; a month the data
// does not fully cover (the latest one) is left out rather than shown as a false drop.
function monthly(weeks: PortDetail["weeks"]): Month[] {
  const m: Record<string, Month> = {};
  for (const w of weeks) {
    const start = Date.parse(w.week);
    for (let d = 0; d < 7; d++) {
      const key = new Date(start + d * DAY).toISOString().slice(0, 7);
      const row = (m[key] ??= { month: key, loaded: 0, unloaded: 0 });
      row.loaded += w.loadedKt / 7 / 1000;
      row.unloaded += w.unloadedKt / 7 / 1000;
    }
  }
  const rows = Object.values(m).sort((a, b) => a.month.localeCompare(b.month));
  const lastDay = new Date(Date.parse(weeks.at(-1)!.week) + 6 * DAY);
  if (new Date(lastDay.getTime() + DAY).getUTCDate() !== 1) rows.pop();       // last month incomplete
  return rows;
}

const monthName = (m: string) =>
  new Date(`${m}-01T00:00:00Z`).toLocaleString("en", { month: "long", year: "numeric", timeZone: "UTC" });
const mt = (v: number) => (v >= 10 ? v.toFixed(0) : v >= 1 ? v.toFixed(1) : v.toFixed(2));

export default function PortPanel({ port, countryName, chokepointName, onCountry, onChokepoint, onClose }: Props) {
  const [detail, setDetail] = useState<{ id: string; data: PortDetail } | null>(null);
  useEffect(() => {
    let cancelled = false;
    fetch(`/api/port?id=${encodeURIComponent(port.id)}`).then((r) => r.json())
      .then((data: PortDetail) => { if (!cancelled) setDetail({ id: port.id, data }); });
    return () => { cancelled = true; };
  }, [port.id]);
  const d = detail?.id === port.id ? detail.data : null;
  const months = useMemo(() => (d && d.weeks.length ? monthly(d.weeks) : []), [d]);

  // Nothing tracked for 8 weeks at a port that was busy before: say so, without guessing why
  const quietSince = useMemo(() => {
    if (!d) return null;
    const w = d.weeks;
    const recent = w.slice(-8), before = w.slice(-60, -8);
    const busy = before.reduce((t, x) => t + x.loadedKt + x.unloadedKt, 0) / Math.max(before.length, 1) > 50;
    if (!busy || recent.some((x) => x.loadedKt + x.unloadedKt > 0)) return null;
    let i = w.length - 1;
    while (i > 0 && w[i - 1].loadedKt + w[i - 1].unloadedKt === 0) i--;
    return w[i].week;
  }, [d]);

  const years = months.filter((m) => m.month.endsWith("-01")).map((m) => m.month);

  return (
    <section className="flex flex-col gap-3 border-t border-white/10 pt-3">
      <div className="flex items-start justify-between gap-2">
        <div>
          <h2 className="mb-1.5 text-xl font-semibold">{port.name}</h2>
          <button onClick={onCountry} className="text-xs text-zinc-400 underline-offset-2 hover:text-zinc-200 hover:underline">
            {countryName}
          </button>
        </div>
        <button onClick={onClose} className="text-zinc-500 hover:text-zinc-200" aria-label="Close">✕</button>
      </div>

      <div>
        <p className="mb-1 text-xs text-zinc-400">Tanker cargo per month, million tonnes</p>
        <p className="mb-2 flex gap-3 text-xs text-zinc-400">
          <span><span className="mr-1 inline-block h-0.5 w-3 align-middle" style={{ background: LOADED }} />Loaded</span>
          <span><span className="mr-1 inline-block h-0.5 w-3 align-middle" style={{ background: UNLOADED }} />Unloaded</span>
        </p>
        <div className="h-44">
          {!d ? <p className="text-xs text-zinc-500">Loading…</p> : (
            <ResponsiveContainer width="100%" height="100%">
              <LineChart data={months} margin={{ top: 4, right: 4, bottom: 0, left: -16 }}>
                <CartesianGrid vertical={false} stroke="#27272a" />
                <XAxis dataKey="month" ticks={years} tickFormatter={(m: string) => m.slice(0, 4)}
                       tick={{ fill: "#a1a1aa", fontSize: 11 }} axisLine={false} tickLine={false} />
                <YAxis tick={{ fill: "#a1a1aa", fontSize: 11 }} axisLine={false} tickLine={false} width={44}
                       tickFormatter={(v: number) => mt(v)} />
                <Tooltip cursor={{ stroke: "#71717a" }}
                         contentStyle={{ background: "#18181b", border: "1px solid #3f3f46", fontSize: 12 }}
                         labelStyle={{ color: "#e4e4e7" }} itemStyle={{ color: "#e4e4e7" }}
                         labelFormatter={(m) => monthName(String(m))}
                         formatter={(v, n) => [`${mt(Number(v))} million tonnes`, n === "loaded" ? "Loaded" : "Unloaded"]} />
                <Line dataKey="loaded" stroke={LOADED} strokeWidth={1.5} dot={false} isAnimationActive={false} />
                <Line dataKey="unloaded" stroke={UNLOADED} strokeWidth={1.5} dot={false} isAnimationActive={false} />
              </LineChart>
            </ResponsiveContainer>
          )}
        </div>
        <p className="mt-1 text-xs text-zinc-500">Crude and oil products together. IMF PortWatch, from ship tracking.</p>
        {quietSince && (
          <p className="mt-1 text-xs text-amber-400/90">
            No tankers tracked here since the week of {quietSince}: a real stop, or a gap in ship tracking.
          </p>
        )}
      </div>

      {(port.pipelines.length > 0 || (d?.refineries.length ?? 0) > 0 || chokepointName) && (
        <div className="flex flex-col gap-1.5 border-t border-white/10 pt-3 text-xs text-zinc-400">
          {port.pipelines.length > 0 && (
            <p><span className="text-zinc-500">Pipelines ending here: </span>{port.pipelines.join(", ")}</p>
          )}
          {d && d.refineries.length > 0 && (
            <p>
              <span className="text-zinc-500">Refineries it supplies: </span>
              {d.refineries.slice(0, 4).map((r) => r.name).join(", ")}
              {d.refineries.length > 4 && ` and ${d.refineries.length - 4} more`}
            </p>
          )}
          {chokepointName && (
            <p>
              <span className="text-zinc-500">Ships must pass </span>
              <button onClick={onChokepoint} className="underline underline-offset-2 hover:text-zinc-200">{chokepointName}</button>
              <span className="text-zinc-500"> to reach the ocean</span>
            </p>
          )}
        </div>
      )}
    </section>
  );
}
