"use client";

import AboutLink from "@/components/AboutLink";
import Stats from "@/components/Stats";
import { useEffect, useMemo, useState } from "react";
import { Area, AreaChart, CartesianGrid, ReferenceArea, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import type { Chokepoint, Dependent, Traffic } from "@/lib/data";
import { EIA_CRUDE } from "@/lib/eia";
import { formatDay, formatVolume, formatWeekEnd } from "@/lib/format";
import { useTouchRelease } from "@/lib/useTouchRelease";

const STATUS_TEXT = { normal: "Normal", elevated: "Elevated", disrupted: "Disrupted" } as const;
const STATUS_HEX = { normal: "#4ade80", elevated: "#facc15", disrupted: "#f87171" } as const;

type Props = {
  chokepoint: Chokepoint;
  all: Chokepoint[];                   // every chokepoint, for the vulnerability rank
  dependents: Dependent[] | null;      // null while loading
  year: number;
  onClose: () => void;
};

// Consecutive weeks with the same non-normal signal → one shaded band
function bands(t: Traffic) {
  const out: { from: string; to: string; status: "elevated" | "disrupted" }[] = [];
  for (const w of t.weeks) {
    if (w.status !== "elevated" && w.status !== "disrupted") continue;
    const last = out.at(-1);
    const prev = t.weeks[t.weeks.indexOf(w) - 1];
    if (last && last.status === w.status && prev && last.to === prev.week) last.to = w.week;
    else out.push({ from: w.week, to: w.week, status: w.status });
  }
  return out;
}

export default function ChokepointPanel({ chokepoint: c, all, dependents, year, onClose }: Props) {
  const [traffic, setTraffic] = useState<{ id: string; data: Traffic } | null>(null);
  const { off, pin, touch } = useTouchRelease();
  useEffect(() => {
    let cancelled = false;
    fetch(`/data/traffic/${c.id}.json`)
      .then((r) => r.json())
      .then((data: Traffic) => { if (!cancelled) setTraffic({ id: c.id, data }); });
    return () => { cancelled = true; };
  }, [c.id]);
  const t = traffic?.id === c.id ? traffic.data : null;
  const shaded = useMemo(() => (t ? bands(t) : []), [t]);

  const eia = EIA_CRUDE[c.id];
  const order = [...all].filter((x) => x.vulnerability != null).sort((a, b) => b.vulnerability! - a.vulnerability!);
  const pos = order.findIndex((x) => x.id === c.id) + 1;
  const rank = pos ? (`${pos}${["th", "st", "nd", "rd"][pos % 10 > 3 || [11, 12, 13].includes(pos % 100) ? 0 : pos % 10]}`) : null;

  return (
    <section className="flex flex-col gap-3">
      <div className="flex items-start justify-between gap-2">
        <div>
          <h2 className="text-xl font-semibold">{c.name}</h2>
          {c.status && (
            <p className="text-xs text-zinc-400">
              <span className="mr-1 inline-block size-2 rounded-full" style={{ background: STATUS_HEX[c.status] }} />
              {STATUS_TEXT[c.status]}{c.statusDate && ` on ${formatDay(c.statusDate)}`}<AboutLink section="signals" />
            </p>
          )}
        </div>
        <button onClick={onClose} className="-m-3 grid size-11 shrink-0 place-items-center rounded-full text-dim max-md:hidden hover:bg-white/5 hover:text-zinc-200" aria-label="Close">✕</button>
      </div>

      <Stats items={[
        { label: "Traffic", value: c.trafficRatio != null ? `${Math.round(c.trafficRatio * 100)}%` : null,
          sub: c.trafficAsOf ? `of usual, week to ${formatDay(c.trafficAsOf)}` : "no recent data", color: c.status ? STATUS_HEX[c.status] : undefined },
        { label: "Vulnerability", value: c.vulnerability != null ? String(Math.round(c.vulnerability * 100)) : null,
          unit: "/100", sub: rank ? `${rank} of ${all.length}` : undefined },
        ...(eia ? [{ label: "Crude", value: String(eia.h1_2025), unit: "mb/d", sub: "first half 2025, EIA" }] : []),
      ]} />

      <div>
        <p className="mb-1 text-xs text-zinc-400">
          Weekly, {t?.unit ?? "…"}{t?.estimated && " (estimated)"}
        </p>
        <div className="h-40" {...touch}>
          {t && (
            <ResponsiveContainer width="100%" height="100%">
              <AreaChart data={t.weeks} margin={{ top: 4, right: 4, bottom: 0, left: -12 }}>
                <CartesianGrid vertical={false} stroke="#27272a" />
                {shaded.map((b) => (
                  <ReferenceArea key={b.from} x1={b.from} x2={b.to} fill={STATUS_HEX[b.status]} fillOpacity={0.45} stroke="none" />
                ))}
                <XAxis dataKey="week" tickFormatter={(w: string) => w.slice(0, 4)} interval="preserveStartEnd"
                       minTickGap={30} tick={{ fill: "#a1a1aa", fontSize: 11 }} axisLine={false} tickLine={false} />
                <YAxis tick={{ fill: "#a1a1aa", fontSize: 11 }} axisLine={false} tickLine={false} width={44}
                       tickFormatter={(v: number) => (v >= 1000 ? `${(v / 1000).toFixed(0)}k` : String(v))} />
                <Tooltip active={off ? false : undefined} position={pin}
                  cursor={{ stroke: "#71717a" }}
                  contentStyle={{ background: "#18181b", border: "1px solid #3f3f46", fontSize: 12 }}
                     labelStyle={{ color: "#e4e4e7" }} itemStyle={{ color: "#e4e4e7" }}
                  labelFormatter={(w) => `Week to ${formatWeekEnd(String(w))}`}
                  formatter={(v) => [Math.round(Number(v)).toLocaleString(), t.estimated ? "kt cargo" : "tankers"]}
                />
                <Area type="monotone" dataKey="value" stroke="#e4e4e7" strokeWidth={1.5} fill="#e4e4e7" fillOpacity={0.08}
                      isAnimationActive={false} dot={false} activeDot={off ? false : undefined} />
              </AreaChart>
            </ResponsiveContainer>
          )}
        </div>
        <p className="mt-1 text-xs text-dim">
          <span className="mr-1 inline-block size-2 rounded-sm" style={{ background: STATUS_HEX.elevated, opacity: 0.45 }} />Elevated
          <span className="mr-1 ml-3 inline-block size-2 rounded-sm" style={{ background: STATUS_HEX.disrupted, opacity: 0.45 }} />Disrupted

        </p>
      </div>


      <div className="border-t border-white/10 pt-3">
        {dependents === null ? (
          <p className="text-xs text-dim">Loading…</p>
        ) : dependents.length === 0 ? (
          <p className="text-xs text-zinc-400">
            Open sea route, used by many countries.
          </p>
        ) : (
          <>
            <p className="mb-2 text-xs text-zinc-400">Countries behind it <span className="text-dim">(violet on the map) · crude, {year}</span></p>
            <ul className="flex flex-col gap-2">
              {dependents.map((d) => <DependentRow key={d.iso3} d={d} />)}
            </ul>
          </>
        )}
      </div>
    </section>
  );
}

// Known holes in UN Comtrade crude data
const UN_GAPS: Record<string, string> = {
  IRN: "Most exports unreported (sanctions)",
};

function DependentRow({ d }: { d: Dependent }) {
  const big = (v: number | null) => (v ?? 0) >= 0.1;
  const trade = [
    big(d.exportsMt) ? `exports ${formatVolume(d.exportsMt!)}` : null,
    big(d.importsMt) ? `imports ${formatVolume(d.importsMt!)}` : null,
  ].filter(Boolean).join(" · ") || "no crude trade in UN data";
  // Largest own pipeline to one of its other ports (one is enough to show the bypass)
  const fed = d.bypass.filter((b) => b.domestic && d.otherPorts.includes(b.port)).sort((a, b) => b.bpd - a.bpd).slice(0, 1);
  const only = d.feeds.length === 0 && d.otherPorts.length === 0 && d.bypass.length === 0;
  return (
    <li className="text-xs">
      <div><span className="font-medium">{d.name}</span> <span className="text-zinc-400">· {trade}</span></div>
      {UN_GAPS[d.iso3] && <div className="text-amber-300/80">{UN_GAPS[d.iso3]}</div>}
      <div className="text-dim">
        {only ? "No other way out" : [
          ...fed.map((b) => `Bypass: ${b.name} to ${b.port}`),
          ...(d.otherPorts.length === 0 ? d.bypass.slice(0, 1).map((b) => `Bypass: ${b.name} to ${b.port}`) : []),
          ...(d.otherPorts.length ? [`Other ports: ${d.otherPorts.slice(0, 2).join(", ")}${d.otherPorts.length > 2 ? "…" : ""}`] : []),
          ...d.feeds.slice(0, 1).map((f) => `Pipeline: ${f.pipeline} to ${f.port}`),
        ].join(" · ")}
      </div>
    </li>
  );
}
