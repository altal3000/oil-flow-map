import type { ReactNode } from "react";
import SiteHeader from "@/components/SiteHeader";

export const metadata = { title: "About the data · Oil Flow Map" };

// One page for every source, what it measures and where it falls short.
// Panels link here (/about#section) instead of carrying long notes.

function Section({ id, title, children }: { id: string; title: string; children: ReactNode }) {
  return (
    <section id={id} className="scroll-mt-20 border-t border-white/10 pt-6">
      <h2 className="text-lg font-semibold">{title}</h2>
      <div className="mt-3 flex flex-col gap-3 text-sm leading-relaxed text-zinc-300">{children}</div>
    </section>
  );
}

function Limits({ children }: { children: ReactNode }) {
  return (
    <div>
      <p className="text-xs font-medium uppercase tracking-wide text-dim">Limits</p>
      <ul className="mt-1 list-disc space-y-1 pl-5 text-zinc-400">{children}</ul>
    </div>
  );
}

const A = ({ href, children }: { href: string; children: ReactNode }) => (
  <a href={href} target="_blank" rel="noreferrer" className="underline underline-offset-2 hover:text-zinc-100">{children}</a>
);

export default function About() {
  return (
    <main className="flex min-h-dvh flex-col bg-zinc-950 text-zinc-100">
      <SiteHeader>Sources, methods and limits</SiteHeader>
      <div className="mx-auto flex w-full max-w-3xl flex-col gap-8 px-5 py-8">
        <div className="flex flex-col gap-3 text-sm leading-relaxed text-zinc-300">
          <p>
            The map shows where crude oil is produced, traded, shipped and refined. The sources and their limits are
            listed below.
          </p>
          <nav className="flex flex-wrap gap-x-4 gap-y-1 text-zinc-400">
            {[["trade", "Trade"], ["production", "Production"], ["chokepoints", "Chokepoints"], ["ports", "Ports"],
              ["pipelines", "Pipelines"], ["refineries", "Refineries"], ["prices", "Prices"]].map(([id, label]) => (
              <a key={id} href={`#${id}`} className="hover:text-zinc-100">{label}</a>
            ))}
          </nav>
        </div>

        <Section id="trade" title="Crude trade between countries">
          <p>
            Yearly crude oil trade (customs code HS 2709) between every pair of countries, in tonnes,
            from <A href="https://comtradeplus.un.org">UN Comtrade</A>. Imports into the United States come
            from <A href="https://www.eia.gov/petroleum/imports/companylevel/">EIA</A>, the official US source.
          </p>
          <p>
            Each flow uses the importer&apos;s report, or the exporter&apos;s when the importer did not report. Where
            only the value is reported, tonnes are estimated from the year&apos;s average price.
          </p>
          <Limits>
            <li>Some countries stop reporting. Belarus has not reported its imports since 2021, and Russia no longer
                reports its exports, so Russian crude to Belarus is missing from 2021 on.</li>
            <li>Most of Iran&apos;s exports are missing: under sanctions, buyers do not report them.</li>
            <li>Israel does not report where its crude comes from.</li>
            <li>Flows under 0.1 million tonnes a year (about one tanker cargo) are shown in grey: an occasional
                cargo, or an error in the report.</li>
            <li>Barrels are converted to tonnes at 7.33 barrels per tonne; real crudes vary by about 3%.</li>
          </Limits>
        </Section>

        <Section id="production" title="Production and consumption">
          <p>
            Oil production and consumption per country from
            the <A href="https://www.eia.gov/international/data/world">EIA international data</A>, in million
            barrels a day. Production includes crude, condensate and gas liquids.
          </p>
          <Limits>
            <li>Production is monthly; the current year is the average of the months published so far.</li>
            <li>Consumption is published once a year, so the latest year is often missing.</li>
          </Limits>
        </Section>

        <Section id="chokepoints" title="Chokepoints">
          <p>
            Tanker traffic through the main sea straits, week by week since 2019,
            from <A href="https://portwatch.imf.org">IMF PortWatch</A>, which counts ships by their position
            signals.
          </p>
          <p>
            <span className="text-zinc-100">Status today</span> (the circle&apos;s colour) compares the latest
            week&apos;s traffic with the same weeks in earlier normal years. Down to 75% or less is elevated, 50% or
            less is disrupted. A jump in conflict news near the strait
            (<A href="https://www.gdeltproject.org">GDELT</A>) or stress in tanker shares can also raise it to
            elevated.
          </p>
          <p>
            <span className="text-zinc-100">Vulnerability</span> (the circle&apos;s size): 80% how much tanker
            cargo normally passes, against the busiest strait; 20% the political stability of the countries around
            it (<A href="https://www.worldbank.org/en/publication/worldwide-governance-indicators">World Bank</A>).
          </p>
          <p>
            <span className="text-zinc-100">Countries behind it</span> are those whose sea ports reach the ocean
            through it. Trade between countries is not assigned to straits, as the routes are not known.
          </p>
          <Limits>
            <li>Ships that switch off their position signal are not counted; this was common around Hormuz in 2026.</li>
            <li>PortWatch data arrives about a week late.</li>
            <li>For the Danish Straits PortWatch covers only the Øresund, not the main tanker route. Their traffic is
                estimated from cargo at all Baltic ports.</li>
            <li>Conflict news counts media coverage, not the events themselves.</li>
          </Limits>
        </Section>

        <Section id="ports" title="Ports">
          <p>
            Tanker cargo loaded and unloaded at about 570 oil ports, week by week since 2019,
            from <A href="https://portwatch.imf.org">IMF PortWatch</A>. Shown per month.
          </p>
          <Limits>
            <li>The tonnes are crude and oil products together; the source does not split them.</li>
            <li>Vessels with their signal off are not counted. A busy port with no tankers for weeks may have stopped,
                or may have a gap in tracking.</li>
          </Limits>
        </Section>

        <Section id="pipelines" title="Pipelines">
          <p>
            Crude oil pipelines with their routes and status from
            the <A href="https://globalenergymonitor.org/projects/global-oil-infrastructure-tracker/">Global Energy
            Monitor</A> tracker (CC BY 4.0).
          </p>
          <Limits>
            <li>Dashed lines: only the two ends are known, so the line is straight, not the real route.</li>
            <li>Lines ending at sea lead to offshore oil fields.</li>
            <li>No flow data.</li>
          </Limits>
        </Section>

        <Section id="refineries" title="Refineries">
          <p>
            Refineries with location, owner and capacity
            from <A href="https://climatetrace.org">Climate TRACE</A> (CC BY 4.0). Each refinery is linked to the
            nearest busy oil port in its country within 50 km.
          </p>
          <Limits>
            <li>Capacities are estimates that the source itself rates low confidence.</li>
            <li>There is no operating status, so a closed refinery may still appear.</li>
            <li>The port links are based on distance.</li>
          </Limits>
        </Section>

        <Section id="prices" title="Prices">
          <p>
            Daily Brent and WTI futures prices and tanker shipping shares (Frontline, DHT, International Seaways) from
            Yahoo Finance. The forecast is the US Energy Information Administration&apos;s
            monthly <A href="https://www.eia.gov/outlooks/steo/">Short-Term Energy Outlook</A>.
          </p>
          <Limits>
            <li>The forecast is for monthly average spot prices, which differ from futures by a few dollars, so it
                has its own chart.</li>
          </Limits>
        </Section>

        <Section id="maps" title="Maps">
          <p className="text-zinc-400">
            Country shapes and coastlines from <A href="https://www.naturalearthdata.com">Natural Earth</A>. Base map
            from <A href="https://openfreemap.org">OpenFreeMap</A>, with OpenStreetMap data.
          </p>
        </Section>
      </div>
    </main>
  );
}
