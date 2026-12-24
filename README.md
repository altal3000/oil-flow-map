# Oil Flow Map

**Where crude oil is produced, traded, shipped and refined, and which sea straits are under stress today.**

**[Live site →](https://oil-flow-map.vercel.app/)**

![World map: trade, ports, pipelines and the 10 straits coloured by today's status](docs/screenshots/map-world.png)

![Strait of Hormuz: disrupted, traffic at 2% of usual](docs/screenshots/map-hormuz.png)

---

## What it does

- **Map:** countries, their crude trade partners, about 570 oil ports, 728 refineries, 319 pipelines and 10 sea straits (chokepoints). Click anything for its profile.
- **Two measures of my own for each strait:**
  - **Vulnerability index:** how serious a disruption there would be.
  - **Disruption signal:** whether something is happening there now (normal, elevated, disrupted), updated daily.
- **Trade:** the top exporters and importers by year, and each country's partners.
- **Prices:** Brent, WTI, tanker shipping shares, and the official EIA price forecast.

| Country profile | Prices |
|---|---|
| ![Saudi Arabia and its buyers](docs/screenshots/map-country.png) | ![Brent and WTI](docs/screenshots/prices.png) |

On phones the panel becomes a drawer, and Trade becomes a tap-to-compare list:

<p>
  <img src="docs/screenshots/phone-hormuz.png" width="260" alt="Phone: Strait of Hormuz drawer">
  &nbsp;
  <img src="docs/screenshots/phone-trade.png" width="260" alt="Phone: top crude exporters">
</p>

Every number comes from a named public source. Estimates are labelled as such, and the [About page](https://oil-flow-map.vercel.app/about) lists each source's limits.

---

## The two measures

**Vulnerability index (0–100):** how serious a disruption at the strait would be. It is not the chance that one happens.

```
0.80 × importance + 0.20 × instability
```

- **importance:** typical weekly tanker cargo through the strait (IMF PortWatch), compared with the busiest one. "Typical" is the median of the last 52 normal weeks, so a closure doesn't lower it.
- **instability:** World Bank political stability of the countries around the strait.

**Disruption signal (daily):** four parts, each compared with the strait's own history:

| Part | Source | Weight |
|---|---|---|
| Tanker traffic vs the same weeks of earlier normal years | IMF PortWatch | 35% |
| Share of the world's conflict news located near the strait | GDELT | 35% |
| How hostile that news is | GDELT | 15% |
| Tanker shares and the Brent–WTI spread | Yahoo Finance | 15% |

Traffic at 75% of normal or less is **elevated**, and 50% or less is **disrupted**. A strong rise in hostile news can raise a strait to elevated before traffic falls. Each day uses only data that was public that day, so the backtest doesn't see the future.

**Tested on past events:**

| Event | Result |
|---|---|
| Iran war, Hormuz (strikes from 28 Feb 2026) | elevated from 20 Jan, first as traffic dipped, then 29 Jan – 6 Feb and 18–23 Feb as conflict news rose; normal in the 5 days before the strikes; elevated again from 1 Mar, disrupted 10 Mar, when traffic fell |
| Red Sea attacks (from 19 Nov 2023) | elevated 4 Dec at Bab el-Mandeb, 17 Dec at Suez; disrupted at Bab el-Mandeb 30 Jan 2024 |
| Panama Canal drought (mid-2023) | not elevated until 27 Oct 2023, as traffic fell slowly; continuously 26 Dec 2023 – 11 Mar 2024; never disrupted |
| Calm period, Mar 2024 – Jan 2026 | elevated on 5% of days or fewer at Malacca, Gibraltar, the Cape, Lombok and the Bosphorus; 8% at Hormuz, 10% at Panama, 22% at the Danish Straits (Baltic cargo fell); Red Sea and Suez flagged throughout |

The weights and thresholds were set by hand and checked on these few events, not fitted statistically.

These results are a test: `pytest tests` reruns the signal on saved inputs ([tests/fixtures](tests/fixtures)) and checks the dates above, with no database needed. GitHub runs it whenever the signal code changes.

---

## Decisions

- **Measured data over guesses.** The first version assigned trade flows to straits by geographic reasoning. I replaced this with measured tanker traffic from ship tracking. Trade between countries is not assigned to straits, because the routes are not known.
- **No forecast of my own.** The first version forecast Brent with Prophet. In a backtest of 8 four-month forecasts it was off by $11.42 a barrel on average, against $9.94 for simply repeating the last price. The site shows the EIA forecast instead. [Full test](docs/forecast_test.md)
- **No news sentiment.** Scoring headlines was a weak signal. GDELT conflict events, counted by location, replaced it.
- **Static site.** The site reads JSON files exported from the database once a day, so it needs no server and can't overload the free Neo4j instance.

---

## How it works

```
Public sources ──► Python loaders ──► Neo4j Aura ──► export script ──► static JSON ──► Next.js site on Vercel
                   (GitHub Actions)    (graph)        (daily)            (committed)     (redeploys on push)
```

| Schedule | What runs |
|---|---|
| Daily, 08:00 UTC | market prices, strait traffic, GDELT events → disruption signal; EIA forecast; export of the site data |
| Weekly, Thursday | refineries, ports and weekly tanker traffic, refinery → port → strait links, vulnerability index |
| Monthly, 4th | UN Comtrade and EIA trade, EIA production and consumption, World Bank stability |

The graph links countries, ports, refineries, pipelines and straits, for example `(Port)-[:EXITS_VIA]->(Chokepoint)`, `(Refinery)-[:SUPPLIED_VIA]->(Port)` and `(Country)-[:TRADES]->(Country)`.

---

## Sources

| Data | Source | Refresh |
|---|---|---|
| Crude trade between countries (HS 2709) | UN Comtrade; EIA for US imports | Monthly check |
| Production and consumption | EIA international data | Monthly |
| Strait and port tanker traffic | IMF PortWatch | Daily / weekly |
| Conflict news events | GDELT 1.0 daily events | Daily |
| Brent, WTI, tanker shares | Yahoo Finance | Daily |
| Price forecast | EIA Short-Term Energy Outlook | Monthly |
| Political stability | World Bank WGI | Yearly |
| Refineries | Climate TRACE (CC BY 4.0) | Weekly check |
| Pipelines | Global Energy Monitor (CC BY 4.0) | Manual, yearly |
| Borders, base map | Natural Earth, OpenFreeMap / OpenStreetMap | — |

---

## Limits

- Ships that switch off their position signal are not counted. This was common around Hormuz in 2026.
- PortWatch data arrives about a week late, and covers only the Øresund for the Danish Straits. Their traffic is estimated from cargo at all Baltic ports.
- GDELT counts media coverage, not the events themselves. For the Bosphorus the news part is off, because its area covers Istanbul.
- Refinery capacities are estimates that Climate TRACE itself rates low confidence. Pipelines have no flow data.

---

## Stack

Python · pandas · Neo4j Aura · GitHub Actions · Next.js · React · Tailwind · shadcn/ui · MapLibre · deck.gl · Recharts · Vercel

## Run it

```bash
pip install -r requirements.txt pytest   # loaders; need NEO4J_URI, NEO4J_USERNAME, NEO4J_PASSWORD, EIA_API_KEY in .env
cd web && npm ci && npm run dev          # site on localhost:3000, reads web/public/data
npm run export-data                      # refresh web/public/data from Neo4j
pytest tests                             # backtest of the disruption signal (from the project root)
```

---

## License

MIT

## Author

Aleksej Talstou
[LinkedIn](https://www.linkedin.com/in/aliaxey-talstou/) | [GitHub](https://github.com/altal3000)
