"use client";

import { Check, Layers } from "lucide-react";
import { useEffect, useRef, useState } from "react";

const LAYERS = [
  { id: "pipelines", label: "Pipelines" },
  { id: "ports", label: "Ports" },
  { id: "refineries", label: "Refineries" },
  { id: "chokepoints", label: "Chokepoints" },
  { id: "trade", label: "World crude trade" },
];

/** Map layers on/off: a button styled like the zoom buttons, opening a small list. */
export default function LayerControl({ on, onChange }: { on: string[]; onChange: (on: string[]) => void }) {
  const [open, setOpen] = useState(false);
  const box = useRef<HTMLDivElement>(null);
  // Close on any press outside the control (the map, the panels)
  useEffect(() => {
    if (!open) return;
    const close = (e: PointerEvent) => { if (!box.current?.contains(e.target as Node)) setOpen(false); };
    document.addEventListener("pointerdown", close);
    return () => document.removeEventListener("pointerdown", close);
  }, [open]);
  const toggle = (id: string) => onChange(on.includes(id) ? on.filter((x) => x !== id) : [...on, id]);
  return (
    // Sits under MapLibre's zoom buttons (top-right, 10px margin, two 29px buttons)
    <div ref={box} className="absolute top-[78px] right-2.5 z-10 flex items-start gap-2">
      {open && (
        <div className="rounded-md border border-white/10 bg-zinc-950/95 p-1 text-sm shadow-xl">
          {LAYERS.map((l) => (
            <button key={l.id} onClick={() => toggle(l.id)}
                    className="flex w-full items-center gap-2 rounded px-2 py-1 text-left text-zinc-200 hover:bg-white/10">
              <span className="grid size-4 place-items-center rounded-sm border border-zinc-500">
                {on.includes(l.id) && <Check className="size-3" />}
              </span>
              {l.label}
            </button>
          ))}
        </div>
      )}
      <button onClick={() => setOpen((o) => !o)} aria-label="Map layers" title="Map layers"
              className="grid size-[29px] place-items-center rounded bg-white text-zinc-800 shadow-[0_0_0_2px_rgba(0,0,0,0.1)] hover:bg-zinc-100">
        <Layers className="size-4" />
      </button>
    </div>
  );
}
