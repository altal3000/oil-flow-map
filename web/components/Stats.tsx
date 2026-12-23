import type { ReactNode } from "react";

export type Stat = { label: string; value: string | null; unit?: string; sub?: ReactNode; color?: string };

/** Row of key numbers at the top of a panel: the figure first, its label small. */
export default function Stats({ items }: { items: Stat[] }) {
  return (
    <div className="grid gap-2" style={{ gridTemplateColumns: `repeat(${items.length}, minmax(0, 1fr))` }}>
      {items.map((s) => (
        <div key={s.label} className="rounded-md border border-white/10 bg-white/[0.03] px-3 py-2">
          <div className="text-[11px] text-dim">{s.label}</div>
          <div className="mt-0.5 text-lg font-semibold leading-tight tabular-nums" style={s.color ? { color: s.color } : undefined}>
            {s.value ?? "—"}
            {s.value && s.unit && <span className="ml-1 text-xs font-normal text-zinc-400">{s.unit}</span>}
          </div>
          {s.sub && <div className="mt-0.5 text-[11px] text-dim">{s.sub}</div>}
        </div>
      ))}
    </div>
  );
}
