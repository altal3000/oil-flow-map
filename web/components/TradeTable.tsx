"use client";

import { useState } from "react";
import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group";
import type { Flow } from "@/lib/data";
import { formatVolume } from "@/lib/format";

type Side = "out" | "in";
type Row = { iso3: string; mt: number };

// Sum flows by the partner on one side, largest first
function rank(flows: Flow[], side: Side, country: string | null): Row[] {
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

/** World top exporters / importers, or — with a country chosen — who it sells to and buys from. */
export default function TradeTable({ flows, allFlows, country, names, year, onPick }: {
  flows: Flow[];                 // world: all flows of the year; country: its flows above the minimum
  allFlows: Flow[];              // all flows of the year, to tell "none" from "below the minimum"
  country: string | null;
  names: Record<string, string>;
  year: number;
  onPick: (iso3: string) => void;
}) {
  // The user's choice holds for the country it was made for; a new country opens on its bigger side
  const [picked, setPicked] = useState<{ country: string | null; side: Side }>({ country: null, side: "out" });
  const volume = (s: Side) => rank(flows, s, country).reduce((t, r) => t + r.mt, 0);
  const side: Side = picked.country === country ? picked.side
    : country && volume("in") > volume("out") ? "in" : "out";
  const setSide = (s: Side) => setPicked({ country, side: s });
  const rows = rank(flows, side, country);
  const total = rows.reduce((s, r) => s + r.mt, 0);
  function emptyNote() {
    if (!country) return "No data.";
    const name = names[country] ?? country;
    const [verb, past] = side === "out" ? ["sell", "sold"] : ["buy", "bought"];
    const small = rank(allFlows, side, country).reduce((t, r) => t + r.mt, 0);
    return small > 0
      ? `${name} ${past} only ${formatVolume(small)} of crude in ${year}, below the minimum flow.`
      : `${name} did not ${verb} crude abroad in ${year}, by UN trade data.`;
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
      <div className="h-56 overflow-y-auto">                {/* fixed height; the full list scrolls */}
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
                  className="cursor-pointer text-zinc-200 hover:bg-white/5">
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
