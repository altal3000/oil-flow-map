import type { ReactNode } from "react";
import AboutNav from "@/components/AboutNav";
import SiteHeader from "@/components/SiteHeader";

export const metadata = { title: "About the data · Oil Flow Map" };

// One page for every source, what it measures and where it falls short.
// Panels link here (/about#section) instead of carrying long notes.

function Section({ id, title, children }: { id: string; title: string; children: ReactNode }) {
  return (
    <section id={id} className="scroll-mt-28 border-t border-white/10 pt-6">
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
        </div>

        {/* Quick links to the sections, kept in view under the site header */}
        <AboutNav sections={[["signals", "Signals"], ["trade", "Trade"], ["production", "Production"], ["chokepoints", "Chokepoints"],
          ["ports", "Ports"], ["pipelines", "Pipelines"], ["refineries", "Refineries"], ["prices", "Prices"], ["maps", "Maps"]]} />

        <Section id="signals" title="Signals">
          <p>
            The two measures behind the chokepoint circles are this project&apos;s own. They are built from the data
            below and tested against past events.
          </p>
          <p>
            <span className="text-zinc-100">Vulnerability index</span> (circle size, 0–100): how serious a disruption
            at the strait would be. 80% is how much tanker cargo normally passes, compared with the busiest strait,
            using the median of the last 52 normal weeks so a closure does not lower it. 20% is the political
            stability of the countries around it
            (<A href="https://www.worldbank.org/en/publication/worldwide-governance-indicators">World Bank</A>).
          </p>
          <p>
            <span className="text-zinc-100">Disruption signal</span> (circle colour, daily): whether something is
            happening now. It combines four parts, each compared with the strait&apos;s own history: tanker traffic
            against the same weeks of earlier normal years, the share of the world&apos;s conflict news located near
            the strait (<A href="https://www.gdeltproject.org">GDELT</A>), how hostile that news is, and stress in
            tanker shares and the Brent–WTI spread. Traffic at 75% of normal or less is elevated, 50% or less is
            disrupted; a strong rise in hostile news can raise it to elevated before traffic falls. Each day uses
            only data that was public that day.
          </p>
          <div>
            <p className="text-xs font-medium uppercase tracking-wide text-dim">Tested on past events</p>
            <ul className="mt-1 list-disc space-y-1 pl-5 text-zinc-400">
              <li>Iran war, at Hormuz (US and Israeli strikes on Iran from 28 February 2026): elevated from 20 January,
                  first as traffic dipped, then from 29 January to 6 February and 18 to 23 February as conflict news
                  rose. Normal in the five days before the strikes; elevated again from 1 March, disrupted on 10 March,
                  when traffic fell.</li>
              <li>Red Sea attacks (from 19 November 2023): elevated on 4 December at Bab el-Mandeb and 17 December at
                  Suez; disrupted at Bab el-Mandeb on 30 January 2024.</li>
              <li>Panama Canal drought (restrictions from mid-2023): not elevated until 27 October 2023, as traffic
                  fell slowly; then on and off, and continuously from 26 December 2023 to 11 March 2024. Never
                  disrupted.</li>
              <li>Calm period, March 2024 to January 2026: elevated on 5% of days or fewer at Malacca, Gibraltar, the
                  Cape, Lombok and the Bosphorus; 8% at Hormuz and 10% at Panama. The Danish Straits were elevated on
                  22% of days, as Baltic cargo fell; the Red Sea and Suez stayed flagged throughout, as the crisis
                  there continued.</li>
            </ul>
          </div>
          <div>
            <p className="text-xs font-medium uppercase tracking-wide text-dim">Forecast test</p>
            <p className="mt-1 text-zinc-400">
              The first version forecast Brent with a Prophet model. Tested on 8 four-month forecasts from December
              2024 to December 2026, it was off by $11.42 a barrel on average, against $9.94 for simply repeating
              the last price, so the Prices tab now shows the EIA forecast instead.{" "}
              <A href="https://github.com/altal3000/oil-flow-map/blob/main/docs/forecast_test.md">Full test</A>
            </p>
          </div>
          <Limits>
            <li>The weights and thresholds were set by hand and checked on these few events, not fitted
                statistically.</li>
            <li>For the Bosphorus the news part is off: its area covers Istanbul, so it counts city news.</li>
            <li>The news source was down from 14 to 22 June 2025, during the Israel–Iran war, so that event cannot be
                tested.</li>
          </Limits>
        </Section>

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
            Their status and vulnerability are explained under <a href="#signals" className="underline underline-offset-2 hover:text-zinc-100">Signals</a>.
          </p>
          <p>
            <span className="text-zinc-100">Countries behind it</span> are those whose sea ports reach the ocean
            through it. Trade between countries is not assigned to straits, as the routes are not known.
          </p>
          <Limits>
            <li>Ships that switch off their position signal are not counted; this was common around Hormuz in 2026.</li>
            <li>PortWatch data arrives about a week late.</li>
            <li>For the Danish Straits PortWatch covers only the Øresund, not the main tanker route. Their traffic is
                estimated from cargo at all Baltic ports, and can run a week or two behind the other straits.</li>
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
            Monitor</A> tracker (CC BY 4.0), June 2026 release.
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
