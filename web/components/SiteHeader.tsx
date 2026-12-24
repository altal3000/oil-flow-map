"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";
import { useLayoutEffect, useRef } from "react";
import { cn } from "@/lib/utils";

const TABS = [
  { href: "/", label: "Map" },
  { href: "/trade", label: "Trade" },
  { href: "/prices", label: "Prices" },
  { href: "/about", label: "About" },
];

/** Title, the page tabs, and an optional note on the right. */
export default function SiteHeader({ children }: { children?: React.ReactNode }) {
  // Vercel re-renders the cached home page as "/index"
  const raw = usePathname();
  const path = raw === "/index" ? "/" : raw;
  // Sticky bars below sit under the header: tell them its height (it grows when the tabs wrap)
  const ref = useRef<HTMLElement>(null);
  useLayoutEffect(() => {
    const el = ref.current;
    if (!el) return;
    const set = () => document.documentElement.style.setProperty("--header-h", `${el.offsetHeight}px`);
    set();
    const ro = new ResizeObserver(set);
    ro.observe(el);
    return () => ro.disconnect();
  }, []);
  return (
    <header ref={ref} className="sticky top-0 z-20 flex items-center justify-between gap-4 border-b border-white/10 bg-zinc-950 px-3 py-2 md:px-5">
      {/* Phones: title left, tabs right; on a very narrow screen the tabs wrap under the title */}
      <div className="flex flex-1 flex-wrap items-center justify-between gap-x-6 gap-y-1 md:flex-none md:justify-start md:gap-10">
        <h1 className="shrink-0 whitespace-nowrap text-sm font-semibold tracking-wide">Oil Flow Map</h1>
        <nav className="flex gap-0.5 md:gap-1">
          {TABS.map((t) => (
            <Link key={t.href} href={t.href}
                  className={cn("shrink-0 rounded-md px-2 py-1 text-sm md:px-3",
                    path === t.href ? "bg-white/10 text-zinc-100" : "text-zinc-400 hover:text-zinc-200")}>
              {t.label}
            </Link>
          ))}
        </nav>
      </div>
      {children && <span className="text-xs text-dim max-md:hidden">{children}</span>}
    </header>
  );
}
