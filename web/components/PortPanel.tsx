"use client";

import AboutLink from "@/components/AboutLink";
import Stats from "@/components/Stats";
import { useEffect, useMemo, useState } from "react";
import { CartesianGrid, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import type { Port, PortDetail, PortFile } from "@/lib/data";
import { useTouchRelease } from "@/lib/useTouchRelease";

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

// The stored file: first week + one value per consecutive week
function expand(f: PortFile): PortDetail {
  const start = f.start ? Date.parse(f.start) : 0;
  return {
    refineries: f.refineries,
    weeks: f.loadedKt.map((loadedKt, i) => ({
      week: new Date(start + i * 7 * DAY).toISOString().slice(0, 10), loadedKt, unloadedKt: f.unloadedKt[i],
    })),
  };
}

const monthName = (m: string) =>
  new Date(`${m}-01T00:00:00Z`).toLocaleString("en", { month: "long", year: "numeric", timeZone: "UTC" });
const mt = (v: number) => (v >= 10 ? v.toFixed(0) : v >= 1 ? v.toFixed(1) : v.toFixed(2));

export default function PortPanel({ port, countryName, chokepointName, onCountry, onChokepoint, onClose }: Props) {
  const [detail, setDetail] = useState<{ id: string; data: PortDetail } | null>(null);
  const { off, pin, touch } = useTouchRelease();
  useEffect(() => {
    let cancelled = false;
    fetch(`/data/port/${encodeURIComponent(port.id)}.json`).then((r) => r.json())
      .then((f: PortFile) => { if (!cancelled) setDetail({ id: port.id, data: expand(f) }); });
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

  // Key numbers: the last 12 full months, and the change on the 12 before
  const last12 = months.slice(-12), prev12 = months.slice(-24, -12);
  const tot = (rows: Month[], k: "loaded" | "unloaded") => rows.reduce((t, m) => t + m[k], 0);
  const change = (k: "loaded" | "unloaded") => {
    const a = tot(last12, k), b = tot(prev12, k);
    if (prev12.length < 12 || b < 0.05) return undefined;
    const pct = Math.round((100 * (a - b)) / b);
    return `${pct >= 0 ? "+" : "−"}${Math.abs(pct)}% on year before`;
  };
  const span = last12.length ? `${monthName(last12[0].month).split(" ")[0].slice(0, 3)} ${last12[0].month.slice(0, 4)} – ${monthName(last12.at(-1)!.month).split(" ")[0].slice(0, 3)} ${last12.at(-1)!.month.slice(0, 4)}` : "";

  const years = months.filter((m) => m.month.endsWith("-01")).map((m) => m.month);

  return (
    <section className="flex flex-col gap-3">
      <div className="flex items-start justify-between gap-2">
        <div>
          <h2 className="text-xl font-semibold">{port.name}</h2>
          <button onClick={onCountry} className="text-xs text-zinc-400 underline-offset-2 hover:text-zinc-200 hover:underline">
            {countryName}
          </button>
        </div>
        <button onClick={onClose} className="-m-3 grid size-11 shrink-0 place-items-center rounded-full text-dim max-md:hidden hover:bg-white/5 hover:text-zinc-200" aria-label="Close">✕</button>
      </div>

      {d && last12.length > 0 && (
        <div className="flex flex-col gap-1">
          <Stats items={[
            { label: "Loaded", value: mt(tot(last12, "loaded")), unit: "Mt", sub: change("loaded"), color: LOADED },
            { label: "Unloaded", value: mt(tot(last12, "unloaded")), unit: "Mt", sub: change("unloaded"), color: UNLOADED },
          ]} />
          <p className="text-[11px] text-dim">Last 12 months: {span}</p>
        </div>
      )}

      <div>
        <p className="mb-2 flex gap-3 text-xs text-zinc-400">
          <span><span className="mr-1 inline-block h-0.5 w-3 align-middle" style={{ background: LOADED }} />Loaded</span>
          <span><span className="mr-1 inline-block h-0.5 w-3 align-middle" style={{ background: UNLOADED }} />Unloaded</span>
          <span className="text-dim">million tonnes a month</span>
        </p>
        <div className="h-44" {...touch}>
          {!d ? <p className="text-xs text-dim">Loading…</p> : (
            <ResponsiveContainer width="100%" height="100%">
              <LineChart data={months} margin={{ top: 4, right: 4, bottom: 0, left: -16 }}>
                <CartesianGrid vertical={false} stroke="#27272a" />
                <XAxis dataKey="month" ticks={years} tickFormatter={(m: string) => m.slice(0, 4)}
                       tick={{ fill: "#a1a1aa", fontSize: 11 }} axisLine={false} tickLine={false} />
                <YAxis tick={{ fill: "#a1a1aa", fontSize: 11 }} axisLine={false} tickLine={false} width={44}
                       tickFormatter={(v: number) => mt(v)} />
                <Tooltip active={off ? false : undefined} position={pin} cursor={{ stroke: "#71717a" }}
                         contentStyle={{ background: "#18181b", border: "1px solid #3f3f46", fontSize: 12 }}
                         labelStyle={{ color: "#e4e4e7" }} itemStyle={{ color: "#e4e4e7" }}
                         labelFormatter={(m) => monthName(String(m))}
                         formatter={(v, n) => [`${mt(Number(v))} million tonnes`, n === "loaded" ? "Loaded" : "Unloaded"]} />
                <Line dataKey="loaded" stroke={LOADED} strokeWidth={1.5} dot={false} activeDot={off ? false : undefined} isAnimationActive={false} />
                <Line dataKey="unloaded" stroke={UNLOADED} strokeWidth={1.5} dot={false} activeDot={off ? false : undefined} isAnimationActive={false} />
              </LineChart>
            </ResponsiveContainer>
          )}
        </div>
        <p className="mt-1 text-xs text-dim">Crude and products · IMF PortWatch<AboutLink section="ports" /></p>
        {quietSince && (
          <p className="mt-1 text-xs text-amber-400/90">
            No tankers tracked since {quietSince}: a stop, or a tracking gap.
          </p>
        )}
      </div>

      {(port.pipelines.length > 0 || (d?.refineries.length ?? 0) > 0 || chokepointName) && (
        <div className="flex flex-col gap-1.5 border-t border-white/10 pt-3 text-xs text-zinc-400">
          {port.pipelines.length > 0 && (
            <p><span className="text-dim">Pipelines: </span>{port.pipelines.join(", ")}</p>
          )}
          {d && d.refineries.length > 0 && (
            <p>
              <span className="text-dim">Refineries: </span>
              {d.refineries.slice(0, 4).map((r) => r.name).join(", ")}
              {d.refineries.length > 4 && ` and ${d.refineries.length - 4} more`}
            </p>
          )}
          {chokepointName && (
            <p>
              <span className="text-dim">Exit via </span>
              <button onClick={onChokepoint} className="underline underline-offset-2 hover:text-zinc-200">{chokepointName}</button>
            </p>
          )}
        </div>
      )}
    </section>
  );
}
