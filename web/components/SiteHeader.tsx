"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";
import { cn } from "@/lib/utils";

const TABS = [
  { href: "/", label: "Map" },
  { href: "/trade", label: "Trade" },
  { href: "/prices", label: "Prices" },
  { href: "/about", label: "About" },
];

/** Title, the page tabs, and an optional note on the right. */
export default function SiteHeader({ children }: { children?: React.ReactNode }) {
  const path = usePathname();
  return (
    <header className="sticky top-0 z-20 flex items-center justify-between gap-4 border-b border-white/10 bg-zinc-950 px-5 py-2">
      <div className="flex items-center gap-10">
        <h1 className="text-sm font-semibold tracking-wide">Oil Flow Map</h1>
        <nav className="flex gap-1">
          {TABS.map((t) => (
            <Link key={t.href} href={t.href}
                  className={cn("rounded-md px-3 py-1 text-sm",
                    path === t.href ? "bg-white/10 text-zinc-100" : "text-zinc-400 hover:text-zinc-200")}>
              {t.label}
            </Link>
          ))}
        </nav>
      </div>
      {children && <span className="text-xs text-dim">{children}</span>}
    </header>
  );
}
