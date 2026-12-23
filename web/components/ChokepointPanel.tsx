"use client";

import { useEffect, useMemo, useState } from "react";
import { Area, AreaChart, CartesianGrid, ReferenceArea, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import type { Chokepoint, Dependent, Traffic } from "@/lib/data";
import { EIA_CRUDE, EIA_SOURCE } from "@/lib/eia";
import { formatVolume } from "@/lib/format";

const STATUS_TEXT = { normal: "Normal", elevated: "Elevated", disrupted: "Disrupted" } as const;
const STATUS_HEX = { normal: "#4ade80", elevated: "#facc15", disrupted: "#f87171" } as const;

type Props = {
  chokepoint: Chokepoint;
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

export default function ChokepointPanel({ chokepoint: c, dependents, year, onClose }: Props) {
  const [traffic, setTraffic] = useState<{ id: string; data: Traffic } | null>(null);
  useEffect(() => {
    let cancelled = false;
    fetch(`/api/traffic?chokepoint=${c.id}`)
      .then((r) => r.json())
      .then((data: Traffic) => { if (!cancelled) setTraffic({ id: c.id, data }); });
    return () => { cancelled = true; };
  }, [c.id]);
  const t = traffic?.id === c.id ? traffic.data : null;
  const shaded = useMemo(() => (t ? bands(t) : []), [t]);

  const eia = EIA_CRUDE[c.id];

  return (
    <aside className="absolute top-3 right-14 z-10 flex max-h-[calc(100%-1.5rem)] w-96 flex-col gap-3 overflow-y-auto rounded-lg border border-white/10 bg-zinc-950/90 p-4 text-sm shadow-xl backdrop-blur">
      <div className="flex items-start justify-between gap-2">
        <div>
          <h2 className="text-base font-medium">{c.name}</h2>
          {c.status && (
            <p className="text-xs text-zinc-400">
              <span className="mr-1 inline-block size-2 rounded-full" style={{ background: STATUS_HEX[c.status] }} />
              {STATUS_TEXT[c.status]} today
              {c.trafficRatio != null && <> · tanker traffic at {Math.round(c.trafficRatio * 100)}% of the usual level</>}
            </p>
          )}
        </div>
        <button onClick={onClose} className="text-zinc-500 hover:text-zinc-200" aria-label="Close">✕</button>
      </div>

      <div>
        <p className="mb-1 text-xs text-zinc-400">
          Weekly traffic, {t?.unit ?? "…"}{t?.estimated && " (estimated from Baltic ports)"}
        </p>
        <div className="h-40">
          {t && (
            <ResponsiveContainer width="100%" height="100%">
              <AreaChart data={t.weeks} margin={{ top: 4, right: 4, bottom: 0, left: -12 }}>
                <CartesianGrid vertical={false} stroke="#27272a" />
                {shaded.map((b) => (
                  <ReferenceArea key={b.from} x1={b.from} x2={b.to} fill={STATUS_HEX[b.status]} fillOpacity={0.18} stroke="none" />
                ))}
                <XAxis dataKey="week" tickFormatter={(w: string) => w.slice(0, 4)} interval="preserveStartEnd"
                       minTickGap={30} tick={{ fill: "#a1a1aa", fontSize: 11 }} axisLine={false} tickLine={false} />
                <YAxis tick={{ fill: "#a1a1aa", fontSize: 11 }} axisLine={false} tickLine={false} width={44}
                       tickFormatter={(v: number) => (v >= 1000 ? `${(v / 1000).toFixed(0)}k` : String(v))} />
                <Tooltip
                  cursor={{ stroke: "#71717a" }}
                  contentStyle={{ background: "#18181b", border: "1px solid #3f3f46", fontSize: 12 }}
                  labelFormatter={(w) => `Week of ${w}`}
                  formatter={(v) => [Math.round(Number(v)).toLocaleString(), t.estimated ? "kt cargo" : "tankers"]}
                />
                <Area type="monotone" dataKey="value" stroke="#e4e4e7" strokeWidth={1.5} fill="#e4e4e7" fillOpacity={0.08}
                      isAnimationActive={false} dot={false} />
              </AreaChart>
            </ResponsiveContainer>
          )}
        </div>
        <p className="mt-1 text-xs text-zinc-500">
          <span className="mr-1 inline-block size-2 rounded-sm" style={{ background: STATUS_HEX.elevated, opacity: 0.6 }} />Elevated
          <span className="mr-1 ml-3 inline-block size-2 rounded-sm" style={{ background: STATUS_HEX.disrupted, opacity: 0.6 }} />Disrupted
          <span className="ml-2">· our daily signal, shaded where computed</span>
        </p>
      </div>

      {eia && (
        <p className="text-xs text-zinc-400">
          Crude through it: {eia.h1_2025} million barrels a day in the first half of 2025
          ({eia.y2024} in 2024), measured by{" "}
          <a href={EIA_SOURCE} target="_blank" rel="noreferrer" className="underline hover:text-zinc-200">EIA</a>.
        </p>
      )}

      <div className="border-t border-white/10 pt-3">
        {dependents === null ? (
          <p className="text-xs text-zinc-500">Loading…</p>
        ) : dependents.length === 0 ? (
          <p className="text-xs text-zinc-400">
            An open-sea passage: ships from many countries use it, and public data does not say whose cargo.
          </p>
        ) : (
          <>
            <p className="mb-2 text-xs text-zinc-400">Countries behind it, by geography. Crude trade in {year}:</p>
            <ul className="flex flex-col gap-2">
              {dependents.map((d) => <DependentRow key={d.iso3} d={d} />)}
            </ul>
          </>
        )}
      </div>
    </aside>
  );
}

// Known holes in UN Comtrade crude data (see docs/data_plan.md)
const UN_GAPS: Record<string, string> = {
  IRN: "UN data misses most of Iran's exports: under sanctions, buyers do not report them.",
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
      <div className="font-medium">{d.name}</div>
      <div className="text-zinc-400">{trade}</div>
      {UN_GAPS[d.iso3] && <div className="text-amber-300/80">{UN_GAPS[d.iso3]}</div>}
      <div className="text-zinc-500">
        {only && "No other way to the ocean."}
        {d.feeds.length > 0 && <>Its crude reaches this sea by pipeline: {d.feeds.map((f) => `${f.pipeline} to ${f.port}`).join("; ")}. </>}
        {d.otherPorts.length > 0 && <>Other tanker ports: {d.otherPorts.slice(0, 3).join(", ")}{d.otherPorts.length > 3 && " and more"}. </>}
        {fed.map((b) => <span key={b.name + b.port}>{b.name}{b.bpd ? ` (${(b.bpd / 1e6).toFixed(1)} mb/d)` : ""} brings crude to {b.port}. </span>)}
        {d.otherPorts.length === 0 && d.bypass.length > 0 && (
          <>Pipeline around it: {d.bypass.map((b) => `${b.name} to ${b.port}`).join("; ")}.</>
        )}
      </div>
    </li>
  );
}
