"use client";

import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group";
import type { Flow } from "@/lib/data";

export type Side = "out" | "in";
// About one tanker cargo a year; smaller flows are occasional cargoes or errors in the reports
export const ONE_CARGO_MT = 0.1;
type Row = { iso3: string; mt: number };

// Sum flows by the partner on one side, largest first
export function rank(flows: Flow[], side: Side, country: string | null): Row[] {
  const sums: Record<string, number> = {};
  for (const f of flows) {
    if (country && (side === "out" ? f.from : f.to) !== country) continue;
    const key = country ? (side === "out" ? f.to : f.from) : (side === "out" ? f.from : f.to);
    sums[key] = (sums[key] ?? 0) + f.volumeMt;
  }
  return Object.entries(sums).map(([iso3, mt]) => ({ iso3, mt })).sort((a, b) => b.mt - a.mt);
}

function mt(v: number) {
  return v >= 10 ? v.toFixed(0) : v >= 0.1 ? v.toFixed(1) : "under 0.1";
}

/** World exporters / importers, or — with a country chosen — who it sells to and buys from. */
export default function TradeTable({ flows, country, names, year, side, onSide, onPick }: {
  flows: Flow[];                 // all flows of the year
  country: string | null;
  names: Record<string, string>;
  year: number;
  side: Side;
  onSide: (side: Side) => void;
  onPick: (iso3: string) => void;
}) {
  const setSide = onSide;
  const rows = rank(flows, side, country);
  const total = rows.reduce((s, r) => s + r.mt, 0);
  function emptyNote() {
    if (!country) return "No data.";
    return `${names[country] ?? country} did not ${side === "out" ? "sell" : "buy"} crude abroad in ${year}, by UN trade data.`;
  }
  const label = country
    ? { out: "Sells to", in: "Buys from" }
    : { out: "Exporters", in: "Importers" };

  return (
    <div className="flex flex-col gap-2">
      <ToggleGroup value={[side]} variant="outline" size="sm" className="w-full"
                   onValueChange={(v) => v[0] && setSide(v[0] as Side)}>
        <ToggleGroupItem value="out" className="flex-1">{label.out}</ToggleGroupItem>
        <ToggleGroupItem value="in" className="flex-1">{label.in}</ToggleGroupItem>
      </ToggleGroup>
      <div className="mb-2 max-h-56 overflow-y-auto border-b border-white/10 pb-2">            {/* fits a short list; a long one scrolls */}
      {rows.length === 0 ? (
        <p className="text-xs text-zinc-500">{emptyNote()}</p>
      ) : (
        <table className="w-full text-xs">
          <thead className="sticky top-0 bg-zinc-950 text-zinc-500">
            <tr>
              <th className="pb-1 text-left font-normal">Country</th>
              <th className="pb-1 text-right font-normal">Million tonnes</th>
              <th className="pb-1 text-right font-normal">Share</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((r) => (
              <tr key={r.iso3} onClick={() => onPick(r.iso3)}
                  title={r.mt < ONE_CARGO_MT ? "Under 0.1 million tonnes a year: an occasional cargo, or an error in the report" : undefined}
                  className={`cursor-pointer hover:bg-white/5 ${r.mt < ONE_CARGO_MT ? "text-zinc-500" : "text-zinc-200"}`}>
                <td className="py-0.5">{names[r.iso3] ?? r.iso3}</td>
                <td className="py-0.5 text-right tabular-nums">{mt(r.mt)}</td>
                <td className="py-0.5 text-right tabular-nums text-zinc-400">
                  {r.mt / total < 0.01 ? "<1%" : `${Math.round((100 * r.mt) / total)}%`}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      </div>
    </div>
  );
}
