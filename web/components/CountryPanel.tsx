"use client";

import CountryHistory from "@/components/CountryHistory";
import TradeTable, { rank, type Side } from "@/components/TradeTable";
import type { CountryYear, Flow } from "@/lib/data";
import { formatVolume } from "@/lib/format";

/** A country's profile: its crude trade partners in the year (shaded on the map), and its history since 2019. */
export default function CountryPanel({ iso3, names, year, flows, history, side, onSide, onPick, onClose, onShowAll }: {
  iso3: string;
  names: Record<string, string>;
  year: number;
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
  const line = (rows: { mt: number }[], verb: string, prep: string) =>
    rows.length ? `${verb} ${formatVolume(sum(rows))} ${prep} ${rows.length} ${rows.length === 1 ? "country" : "countries"}` : null;
  const summary = [line(out, "Sold", "to"), line(inn, "Bought", "from")].filter(Boolean);
  // Its own import report missing: only what suppliers reported is left (e.g. Belarus since 2021,
  // when its main supplier Russia does not report either)
  const importsUnreported = !flows.some((f) => f.to === iso3 && f.reportedBy !== "exporter");

  return (
    <section className="flex flex-col gap-4 border-t border-white/10 pt-3">
      <div className="flex items-start justify-between gap-2">
        <div>
          <h2 className="mb-1.5 text-xl font-semibold">{name}</h2>
          <p className="text-xs text-zinc-400">
            Crude trade in {year}: {summary.length ? summary.join(" · ") : "none in UN data"}
          </p>
        </div>
        <button onClick={onClose} className="text-zinc-500 hover:text-zinc-200" aria-label="Close">✕</button>
      </div>

      <div className="flex flex-col gap-1">
        <TradeTable flows={flows} country={iso3} names={names} year={year} side={side} onSide={onSide} onPick={onPick} />
        <div className="flex items-start justify-between gap-3">
          <p className="text-xs text-zinc-500">
            Shaded on the map: {side === "out" ? "orange, where it sells" : "blue, where it buys"} — darker for more. UN Comtrade.
          </p>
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
          {name} did not report its crude imports to the UN for {year}. Its import figures come only from what its
          suppliers reported, so they can miss most of its trade.
        </p>
      )}
    </section>
  );
}
