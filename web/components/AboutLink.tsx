import Link from "next/link";

/** Small "?" next to a source note, pointing to that source's section on the About page. */
export default function AboutLink({ section }: { section: string }) {
  return (
    <Link href={`/about#${section}`} title="About this data"
          className="group relative ml-1 inline-grid size-4 place-items-center rounded-full border border-white/20 align-middle text-[11px] leading-none text-zinc-400 hover:border-white/50 hover:text-zinc-100">
      {/* the visible circle stays small; the click area around it is 32 px */}
      <span className="absolute -inset-2" aria-hidden />
      ?
    </Link>
  );
}
