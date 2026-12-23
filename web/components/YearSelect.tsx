"use client";

import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";

/** Small year picker for the UN trade data (the one dataset that is yearly). */
export default function YearSelect({ years, year, onYear }: { years: number[]; year: number; onYear: (y: number) => void }) {
  return (
    <Select items={Object.fromEntries(years.map((y) => [y, String(y)]))}
            value={String(year)} onValueChange={(v) => v && onYear(Number(v))}>
      <SelectTrigger size="sm" className="h-7 w-20 text-xs"><SelectValue /></SelectTrigger>
      <SelectContent>
        {[...years].reverse().map((y) => <SelectItem key={y} value={String(y)}>{y}</SelectItem>)}
      </SelectContent>
    </Select>
  );
}
