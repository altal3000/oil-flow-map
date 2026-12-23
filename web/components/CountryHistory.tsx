"use client";

import { CartesianGrid, Legend, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import type { CountryYear } from "@/lib/data";
import { useTouchRelease } from "@/lib/useTouchRelease";

// Same meaning as on the map: orange = out of the country, blue = into it
const OUT = "#fb923c", IN = "#38bdf8";
const AXIS = { fill: "#a1a1aa", fontSize: 11 };
const TIP = { background: "#18181b", border: "1px solid #3f3f46", fontSize: 12 };
const ANIM = 500;

const num = (v: unknown, digits: number) => (v == null ? "no data" : Number(v).toFixed(digits));

/** A country since 2019: oil production and consumption (EIA), crude exports and imports (UN Comtrade). */
export default function CountryHistory({ name, years }: { name: string; years: CountryYear[] | null }) {
  const { off, pin, touch } = useTouchRelease();
  if (!years) return <p className="text-xs text-dim">Loading {name}’s history…</p>;
  const partial = years.find((y) => y.productionMonths != null && y.productionMonths < 12);
  const trade = years.filter((y) => y.exportsMt != null || y.importsMt != null);

  return (
    <div className="flex flex-col gap-4" {...touch}>
      <Chart title="Crude exports and imports" unit="Million tonnes · UN Comtrade">
        <LineChart data={trade} margin={{ top: 4, right: 4, bottom: 0, left: -18 }}>
          <CartesianGrid vertical={false} stroke="#27272a" />
          <XAxis dataKey="year" tick={AXIS} axisLine={false} tickLine={false} />
          <YAxis tick={AXIS} axisLine={false} tickLine={false} width={44} domain={[0, "auto"]} />
          <Tooltip active={off ? false : undefined} position={pin} contentStyle={TIP} labelStyle={{ color: "#e4e4e7" }} formatter={(v) => num(v, 1)} />
          <Legend wrapperStyle={{ fontSize: 11 }} iconSize={8} />
          <Line dataKey="exportsMt" name="Exports" stroke={OUT} strokeWidth={2} dot={{ r: 2 }} activeDot={off ? false : undefined} animationDuration={ANIM} />
          <Line dataKey="importsMt" name="Imports" stroke={IN} strokeWidth={2} dot={{ r: 2 }} activeDot={off ? false : undefined} animationDuration={ANIM} />
        </LineChart>
      </Chart>

      <Chart title="Oil production and consumption" unit="Million barrels a day · EIA"
             note={partial ? `${partial.year} production: first ${partial.productionMonths} months` : undefined}>
        <LineChart data={years} margin={{ top: 4, right: 4, bottom: 0, left: -18 }}>
          <CartesianGrid vertical={false} stroke="#27272a" />
          <XAxis dataKey="year" tick={AXIS} axisLine={false} tickLine={false} />
          <YAxis tick={AXIS} axisLine={false} tickLine={false} width={44} domain={[0, "auto"]} />
          <Tooltip active={off ? false : undefined} position={pin} contentStyle={TIP} labelStyle={{ color: "#e4e4e7" }} formatter={(v) => num(v, 2)} />
          <Legend wrapperStyle={{ fontSize: 11 }} iconSize={8} />
          <Line dataKey="productionMbd" name="Production" stroke={OUT} strokeWidth={2} dot={{ r: 2 }} activeDot={off ? false : undefined} animationDuration={ANIM} />
          <Line dataKey="consumptionMbd" name="Consumption" stroke={IN} strokeWidth={2} dot={{ r: 2 }} activeDot={off ? false : undefined} animationDuration={ANIM} />
        </LineChart>
      </Chart>
    </div>
  );
}

function Chart({ title, unit, note, children }: {
  title: string; unit: string; note?: string; children: React.ReactElement;
}) {
  return (
    <section>
      <h3 className="text-xs font-medium text-zinc-200">{title}</h3>
      <p className="text-xs text-dim">{unit}</p>
      <div className="mt-1 h-36">
        <ResponsiveContainer width="100%" height="100%">{children}</ResponsiveContainer>
      </div>
      {note && <p className="text-xs text-dim">{note}</p>}
    </section>
  );
}
