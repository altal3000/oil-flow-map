"use client";

import { useEffect, useRef, useState } from "react";
import { cn } from "@/lib/utils";

/** Quick links to the About sections in one line under the site header.
 *  The section being read is highlighted, and its link scrolls into view. */
export default function AboutNav({ sections }: { sections: [string, string][] }) {
  const [active, setActive] = useState(sections[0][0]);
  const nav = useRef<HTMLElement>(null);

  // The section being read: the last one whose heading has passed under the bar
  useEffect(() => {
    const update = () => {
      const line = (nav.current?.getBoundingClientRect().bottom ?? 0) + 24;
      let current = sections[0][0];
      for (const [id] of sections) {
        const el = document.getElementById(id);
        if (el && el.getBoundingClientRect().top <= line) current = id;
      }
      // At the very end of the page the last short sections never reach the line
      if (window.innerHeight + window.scrollY >= document.documentElement.scrollHeight - 2) current = sections.at(-1)![0];
      setActive(current);
    };
    update();
    window.addEventListener("scroll", update, { passive: true });
    window.addEventListener("resize", update);
    return () => { window.removeEventListener("scroll", update); window.removeEventListener("resize", update); };
  }, [sections]);

  // Keep the highlighted link centred in the bar (scrolls the bar only, not the page)
  useEffect(() => {
    const bar = nav.current, link = bar?.querySelector<HTMLElement>(`[data-id="${active}"]`);
    if (!bar || !link) return;
    bar.scrollTo({ left: link.offsetLeft - (bar.clientWidth - link.offsetWidth) / 2, behavior: "smooth" });
  }, [active]);

  return (
    <nav ref={nav}
         className="sticky top-(--header-h) z-10 -mx-5 -my-4 flex gap-1.5 overflow-x-auto bg-zinc-950 px-5 py-3 [scrollbar-width:none]">
      {sections.map(([id, label]) => (
        <a key={id} href={`#${id}`} data-id={id}
           className={cn("shrink-0 rounded-full border px-3 py-1.5 text-xs",
             active === id ? "border-white/30 bg-zinc-700 text-zinc-100"
                           : "border-white/12 bg-zinc-900 text-zinc-300 hover:bg-zinc-800 hover:text-zinc-100")}>
          {label}
        </a>
      ))}
    </nav>
  );
}
