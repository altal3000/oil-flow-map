"use client";

import { useEffect, useMemo, useState } from "react";
import { Bar, BarChart, Cell, LabelList, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { rank } from "@/components/TradeTable";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import type { Country, Flow } from "@/lib/data";

const OUT = "#fb923c", IN = "#38bdf8";      // same as the map: orange = exports, blue = imports
const TOP = 15;

/** World ranking of crude exporters and importers for a year. */
export default function TradeView({ years, countries, initialYear, initialFlows }: {
  years: number[]; countries: Country[]; initialYear: number; initialFlows: Flow[];
}) {
  const [year, setYear] = useState(initialYear);
  const [byYear, setByYear] = useState<Record<number, Flow[]>>({ [initialYear]: initialFlows });
  useEffect(() => {
    if (byYear[year]) return;
    let cancelled = false;
    fetch(`/api/flows?year=${year}`).then((r) => r.json())
      .then((f: Flow[]) => { if (!cancelled) setByYear((m) => ({ ...m, [year]: f })); });
    return () => { cancelled = true; };
  }, [year, byYear]);

  const names = useMemo(() => Object.fromEntries(countries.map((c) => [c.iso3, c.name])), [countries]);
  const flows = byYear[year];
  // A clicked country: its own bar stays bright, and the other chart shows the part traded with it
  const [picked, setPicked] = useState<{ iso3: string; side: "out" | "in" } | null>(null);
  const pick = (iso3: string, side: "out" | "in") =>
    setPicked((c) => (c?.iso3 === iso3 && c.side === side ? null : { iso3, side }));

  return (
    // A click anywhere but on a bar clears the selection
    <div className="flex-1" onClick={(e) => { if (!(e.target as Element).closest(".recharts-bar-rectangle")) setPicked(null); }}>
    <div className="mx-auto flex w-full max-w-6xl flex-col gap-6 px-5 py-6">
      <div className="flex items-center justify-between gap-3">
        <p className="text-sm text-zinc-400">
          Million tonnes of crude oil, top {TOP} countries.{" "}
          {picked ? <button onClick={() => setPicked(null)} className="underline hover:text-zinc-200">Clear selection</button>
                  : "Click a bar to see its partners in the other chart."}
        </p>
        <Select items={Object.fromEntries(years.map((y) => [y, String(y)]))}
                value={String(year)} onValueChange={(v) => v && setYear(Number(v))}>
          <SelectTrigger size="sm" className="w-28"><SelectValue /></SelectTrigger>
          <SelectContent>
            {[...years].reverse().map((y) => <SelectItem key={y} value={String(y)}>{y}</SelectItem>)}
          </SelectContent>
        </Select>
      </div>
      {!flows ? <p className="text-sm text-zinc-500">Loading…</p> : (
        <div className="grid gap-6 md:grid-cols-2">
          <Ranking title="Exporters" color={OUT} flows={flows} side="out" names={names} year={year} picked={picked} onPick={pick} />
          <Ranking title="Importers" color={IN} flows={flows} side="in" names={names} year={year} picked={picked} onPick={pick} />
        </div>
      )}
    </div>
    </div>
  );
}

function Ranking({ title, color, flows, side, names, year, picked, onPick }: {
  title: string; color: string; flows: Flow[]; side: "out" | "in"; names: Record<string, string>; year: number;
  picked: { iso3: string; side: "out" | "in" } | null; onPick: (iso3: string, side: "out" | "in") => void;
}) {
  const all = rank(flows, side, null);
  const total = all.reduce((t, r) => t + r.mt, 0);
  const own = picked?.side === side;                 // the click was in this chart
  const other = picked && !own ? picked.iso3 : null; // the click was in the other chart: show the part traded with it
  const withOther = (iso3: string) => !other ? 0 : flows
    .filter((f) => (side === "out" ? f.from === iso3 && f.to === other : f.to === iso3 && f.from === other))
    .reduce((t, f) => t + f.volumeMt, 0);
  const data = all.slice(0, TOP).map((r) => {
    const part = withOther(r.iso3);
    return { iso3: r.iso3, name: names[r.iso3] ?? r.iso3, mt: r.mt, share: r.mt / total,
             part, rest: r.mt - part, dim: (own && picked!.iso3 !== r.iso3) || (!!other && part === 0) };
  });
  const otherName = other ? names[other] ?? other : null;
  return (
    <section className="rounded-lg border border-white/10 bg-zinc-900/40 p-4">
      <h2 className="text-sm font-medium">{title}, {year}</h2>
      <p className="mt-0.5 text-xs text-zinc-500">
        {otherName
          ? `Bright part: crude ${side === "out" ? "sold to" : "bought from"} ${otherName}`
          : `World total ${total.toFixed(0)} million tonnes · the top ${TOP} ${side === "out" ? "sell" : "buy"} ${Math.round((100 * data.reduce((t, d) => t + d.mt, 0)) / total)}% of it`}
      </p>
      <div className="mt-3" style={{ height: data.length * 26 + 10 }}>
        <ResponsiveContainer width="100%" height="100%">
          <BarChart data={data} layout="vertical" margin={{ top: 0, right: 44, bottom: 0, left: 0 }} barCategoryGap={4}>
            <XAxis type="number" hide />
            <YAxis type="category" dataKey="name" width={130} tick={{ fill: "#d4d4d8", fontSize: 12 }}
                   axisLine={false} tickLine={false} interval={0} />
            {/* Item tooltip: only over the bar itself, not the whole row */}
            <Tooltip shared={false} cursor={false}
                     contentStyle={{ background: "#18181b", border: "1px solid #3f3f46", fontSize: 12 }}
                     labelStyle={{ color: "#e4e4e7" }} itemStyle={{ color: "#e4e4e7" }}
                     formatter={(v, n, item) => n === "part"
                       ? [`${Number(v).toFixed(1)} million tonnes`, side === "out" ? `Sold to ${otherName}` : `Bought from ${otherName}`]
                       : [`${item.payload.mt.toFixed(1)} million tonnes · ${(100 * item.payload.share).toFixed(0)}% of world`, title.slice(0, -1)]} />
            {/* Part traded with the country clicked in the other chart, then the rest */}
            <Bar dataKey="part" stackId="a" fill={color} animationDuration={500} className="cursor-pointer"
                 onClick={(d) => onPick((d.payload as { iso3: string }).iso3, side)} />
            <Bar dataKey="rest" stackId="a" radius={[0, 4, 4, 0]} animationDuration={500} className="cursor-pointer"
                 onClick={(d) => onPick((d.payload as { iso3: string }).iso3, side)}>
              {data.map((d) => (
                <Cell key={d.iso3} fill={color} fillOpacity={other ? 0.25 : d.dim ? 0.25 : 1} />
              ))}
              <LabelList dataKey="mt" position="right" fill="#a1a1aa" fontSize={11}
                         formatter={(v) => Number(v).toFixed(0)} />
            </Bar>
          </BarChart>
        </ResponsiveContainer>
      </div>
    </section>
  );
}
