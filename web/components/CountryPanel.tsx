"use client";

import AboutLink from "@/components/AboutLink";
import Stats from "@/components/Stats";
import YearSelect from "@/components/YearSelect";
import CountryHistory from "@/components/CountryHistory";
import TradeTable, { rank, type Side } from "@/components/TradeTable";
import type { CountryYear, Flow } from "@/lib/data";

/** A country's profile: its crude trade partners in the year (shaded on the map), and its history since 2019. */
export default function CountryPanel({ iso3, names, year, years, onYear, flows, history, side, onSide, onPick, onClose, onShowAll }: {
  iso3: string;
  names: Record<string, string>;
  year: number;                   // trade year (UN data is yearly)
  years: number[];
  onYear: (y: number) => void;
  flows: Flow[];                  // all flows of the year
  history: CountryYear[] | null;
  side: Side;
  onSide: (side: Side) => void;
  onPick: (iso3: string) => void;
  onClose: () => void;
  onShowAll: () => void;
}) {
  const name = names[iso3] ?? iso3;
  const out = rank(flows, "out", iso3), inn = rank(flows, "in", iso3);
  const sum = (rows: { mt: number }[]) => rows.reduce((t, r) => t + r.mt, 0);
  const n = (k: number) => `${k} ${k === 1 ? "country" : "countries"}`;
  const fmt = (v: number) => (v >= 10 ? v.toFixed(0) : v.toFixed(1));
  // Production: its own latest year (EIA is monthly, so often newer than the trade data)
  const prodYear = history?.filter((y) => y.productionMbd != null).at(-1) ?? null;
  const prod = prodYear?.productionMbd ?? null;
  const prodWhen = prodYear ? `${prodYear.year}${prodYear.productionMonths && prodYear.productionMonths < 12 ? `, ${prodYear.productionMonths} months` : ""}` : undefined;
  // Its own import report missing: only what suppliers reported is left (e.g. Belarus since 2021,
  // when its main supplier Russia does not report either)
  const importsUnreported = !flows.some((f) => f.to === iso3 && f.reportedBy !== "exporter");

  return (
    <section className="flex flex-col gap-4 border-t border-white/10 pt-3">
      <div className="flex items-start justify-between gap-2">
        <div>
          <h2 className="text-xl font-semibold">{name}</h2>
          <p className="mt-1 flex items-center gap-2 text-xs text-dim">Trade year <YearSelect years={years} year={year} onYear={onYear} /></p>
        </div>
        <button onClick={onClose} className="-m-3 grid size-11 shrink-0 place-items-center rounded-full text-dim hover:bg-white/5 hover:text-zinc-200" aria-label="Close">✕</button>
      </div>

      <Stats items={[
        { label: "Exports", value: out.length ? fmt(sum(out)) : null, unit: "Mt", sub: out.length ? `${year} · to ${n(out.length)}` : `${year} · none reported`, color: "#fb923c" },
        { label: "Imports", value: inn.length ? fmt(sum(inn)) : null, unit: "Mt", sub: inn.length ? `${year} · from ${n(inn.length)}` : `${year} · none reported`, color: "#38bdf8" },
        { label: "Production", value: prod != null ? prod.toFixed(prod >= 1 ? 1 : 2) : null, unit: "mb/d", sub: prodWhen },
      ]} />

      <div className="flex flex-col gap-1">
        <TradeTable flows={flows} country={iso3} names={names} year={year} side={side} onSide={onSide} onPick={onPick} />
        <div className="flex items-start justify-between gap-3">
          <p className="text-xs text-dim">UN Comtrade<AboutLink section="trade" /></p>
          <button onClick={onShowAll}
                  className="shrink-0 rounded-md border border-white/15 px-2 py-1 text-xs text-zinc-200 hover:bg-white/10">
            Zoom out to partners
          </button>
        </div>
      </div>

      <div className="border-t border-white/10 pt-3">
        <CountryHistory name={name} years={history} />
      </div>

      {/* At the bottom, shown for either side, so nothing above it jumps */}
      {importsUnreported && (
        <p className="text-xs text-amber-400/90">
          {name} did not report its imports for {year}; the figures may miss most of them.
        </p>
      )}
    </section>
  );
}
