# Data Plan — Oil Flow Map v2

Draft for review · 2026-12-21

Goal: every number in the app comes from one automated source, refreshes on its own, and the Neo4j graph models flows down to ports/terminals with measured traffic.

---

## 1. Current vs proposed

| Data | Now | Problem | Proposed | Refresh |
|---|---|---|---|---|
| Chokepoint traffic | Typed constant in `chokepoints.json` (Hormuz 21M bpd) + estimate in `transform.py` from hand-mapped region pairs | Guessed, frozen at 2024, two conflicting values. Misses the 2026 Hormuz closure entirely | **IMF PortWatch** tanker transits + tanker capacity per chokepoint: weekly history since 2019 + last 90 days daily | Daily (data lags ~1 week) |
| Port / terminal activity | 35 terminals in `terminals.json`, static capacity, no traffic | No activity data | **IMF PortWatch** port calls + est. import/export tonnage for ~295 ports (top-50 tanker ports + nearest port of each coastal refinery): weekly history since 2019 stored as yearly bundles + last 90 days daily | Daily |
| Trade flows | 4 hand-built CSVs from EI/BP tables, 22 regions, 2021–2024 | Manual, regional only, EI licence unclear | **UN Comtrade** annual crude imports (HS 2709) by country pair, all years; **EIA** for flows into the US (see §1a) | Yearly (auto-check for new year) |
| Production / consumption | EI Excel (2024 hardcoded) + different typed values in `countries.json` | Two conflicting sources, manual | **JODI** (official, monthly, free bulk CSV) + **EIA API** to fill gaps (Iran, UAE, Qatar, Oman, Russia, Iraq stopped reporting to JODI); each value tagged with its source | Monthly |
| *New:* refineries | — | — | **Climate TRACE API** (`v6/assets?subsectors=oil-and-gas-refining`, free, no key, CC BY 4.0): 728 refineries, coordinates, capacity (693), type, owners, confidence. Verified 2026-12-21: world 104.6 mb/d vs ~103 benchmark; China, India, Gulf match. OGIM v3.1 rejected (China at 1/3 of real capacity, UAE missing, 2014 sources) | Yearly |
| Pipelines | 10 hand-written entries, start/end points only | Manual, no routes | **Global Energy Monitor** oil pipeline tracker (CC BY 4.0) — real routes, capacity, status | Manual download via GEM form when released (latest: Mar 2025) |
| Political stability | World Bank CSV export, ends 2023 | Manual | **World Bank WGI API** (`GOV_WGI_PV.EST`, source 3), no key — verified: data through 2025, updated 2026-09-25 | Yearly (auto) |
| Brent prices | Yahoo Finance | OK | Unchanged | Daily |
| News sentiment | NewsData.io + VADER, overwritten daily | No history | Unchanged source, **store dated history** | Daily |
| *New:* market stress | — | — | **Yahoo Finance**: tanker equities (FRO, DHT, INSW) + Brent–WTI spread (BZ=F vs CL=F) + Brent calendar spread (individual contracts e.g. `BZH27.NYM`; expired months return no data → needs roll logic) — verified 2026-12-21 | Daily |
| *New:* conflict events | — | — | **GDELT 2.0 raw event files** (15-min CSV, free, no key), counted inside a bounding box per chokepoint, normalised by total daily events. Verified: Hormuz box 258 events (26 Feb 2026) → 1,916 (2 Mar 2026, war start). DOC search API rejected: strict rate limits, implausibly low counts | Daily |
| Vulnerability index | 80% flow (guessed) + 20% stability, nudged by sentiment | Built on guessed flows | Rebuilt on **measured** PortWatch transits vs. pre-2026 baseline (see §4) | Daily |

Removed: `data/raw/bilateral/*.csv` (after a one-time validation against Comtrade), EI Excel dependency, `CHOKEPOINT_FLOW_MAP` in `transform.py`, typed numbers in the static JSONs, unused `data/processed/` CSVs, empty fields (`closure_risk`, `dependency_score`, …).

---

## 1a. Multi-source method

Follows standard practice (EI Statistical Review, CEPII BACI, Our World in Data, medallion architecture).

1. **Raw layer, untouched** — each source stored as received (bronze). Cleaned (silver) and app-ready (gold) layers are rebuilt from it, so every number is reproducible.
2. **Fixed source hierarchy** — documented in one config, applied mechanically, never case by case:
   - Trade into the US → EIA (official US energy statistics)
   - Trade into other countries → importer's customs report (Comtrade)
   - Importer silent → exporter's report (mirror flow, Comtrade)
   - Production/consumption → JODI; EIA where JODI has no recent data
3. **Published conversions** — barrels↔tonnes (~7.3 bbl/t), product definitions (HS 2709 vs EIA "crude incl. lease condensate") kept in one file, not in code.
4. **Provenance on every value** — `source`, `method` (direct / mirror / converted), shown in the app (tooltip).
5. **External benchmark** — yearly comparison of totals with EI Statistical Review; gaps above a threshold are flagged and explained, never silently adjusted.

Rules: never average sources; never switch source inside a series without a break flag.

Validation done (2024): Comtrade vs EI matched exactly for China, Japan, Singapore; 27 of 39 cells within 5%. Differences: US imports (EI likely uses EIA → hence rule 2) and "Europe" (region definition; country-level data avoids it).

---

## 2. Neo4j model

**Now**
```
(Region)-[:FLOW {year, volume_mt}]->(Region)
(Country)-[:HAS_TERMINAL]->(Terminal)-[:ROUTES_THROUGH]->(Chokepoint)
(Country)-[:EXPORTS_VIA]->(Pipeline)-[:DELIVERS_TO]->(Country)
(Country)-[:HAS_STABILITY_SCORE]->(StabilityScore)
(Price), (PriceForecast)
```
The app only reads Region/FLOW, Chokepoint, Pipeline, Price. Terminals and relationships are loaded but unused.

**Proposed**
```
(Country)-[:TRADES {year, volume_t, value_usd, source, method}]->(Country) ← Comtrade / EIA
(Country)-[:HAS_PORT]->(Port)                                     ← PortWatch
(Port)-[:ROUTES_THROUGH]->(Chokepoint)                            ← geographic rules, reviewed
(Country)-[:HAS_REFINERY]->(Refinery {capacity_bpd, type, owner})  ← Climate TRACE
(Port)-[:SUPPLIES {method:'inferred', basis:'distance'|'pipeline'}]->(Refinery) ← coastal: nearest oil port; inland: via GEM pipeline
(Chokepoint)-[:WEEKLY]->(Transit {week, n_tanker, capacity_t})    ← PortWatch, since 2019
(Chokepoint)-[:DAILY]->(Transit {date, n_tanker, capacity_t})     ← PortWatch, last 90 days (rolling)
(Port)-[:YEAR]->(PortYear {year, weeks[], calls[], import_t[], export_t[]}) ← PortWatch, bucket pattern (52 weekly values per node)
(Port)-[:DAILY]->(PortActivity {date, calls, import_t, export_t})     ← PortWatch, last 90 days (rolling)
(Chokepoint)-[:SIGNAL]->(Disruption {date, traffic_z, events, market_z, score}) ← daily composite
(MarketIndicator {date, symbol, value})                           ← Yahoo
(Country)-[:EXPORTS_VIA]->(Pipeline)-[:DELIVERS_TO]->(Country)    ← GEM
(Country)-[:HAS_STABILITY {year, score}]                          ← WB API
(Chokepoint|Pipeline)-[:SENTIMENT]->(Sentiment {date, score})     ← NewsData
(Price), (PriceForecast)                                          ← unchanged
```
What the graph enables: "Which countries' imports depend on Hormuz?" = Country ← TRADES ← exporter → Port → ROUTES_THROUGH → Chokepoint. Drill-down: chokepoint → ports → refineries → countries ("which refining capacity is fed through Hormuz?").

Size check (Aura Free limit 200k nodes / 400k rels): chokepoints weekly ≈ 4k + ports as yearly bundles ≈ 2.4k + 90-day daily windows ≈ 27k + refineries 0.7k + signals/market a few k per year → ≈ 35–40k, comfortably within limits.

**Updates:** each daily run recomputes the last ~4 weeks (lookback window — PortWatch revises recent data), appends completed weeks to the current year's bundle, starts a new bundle on 1 January. The unfinished week is covered by the 90-day daily window only — no gaps, no double counting.

---

## 3. Pipeline schedule

| Job | Frequency | Scripts |
|---|---|---|
| Daily | GitHub Actions, daily | prices + market indicators → Prophet → PortWatch (update 90-day window, roll completed weeks into history) → GDELT events → sentiment (with history) → disruption signal → index |
| Yearly | GitHub Actions, monthly check | Comtrade new year? WGI new year? → load if found, else no-op |
| Manual | When released | GEM pipelines |
| Checks | Every run | Fail loudly if any source is stale beyond threshold (e.g. PortWatch > 14 days) |

All writes batched (`UNWIND`) in single transactions.

---

## 4. Vulnerability index — proposed change

Now: importance = guessed flow share.
Proposed: importance = **measured** tanker capacity through the chokepoint (pre-crisis baseline, e.g. 2025 average), plus a new **disruption signal** = current 30-day traffic vs baseline (Hormuz 2026 ≈ −95%). Stability + sentiment stay as context. One name everywhere: *Strategic Vulnerability Index*.

**Daily disruption signal** (per chokepoint) — fast indicators flag, traffic confirms:

| Component | Speed | Chokepoint-specific? |
|---|---|---|
| Traffic: 7-day rolling tanker transits vs baseline (from 90-day window) | ~1 week lag | Yes |
| GDELT conflict/shipping events nearby | Same day | Yes |
| News sentiment | Same day | Yes |
| Market stress: tanker equities, Brent spreads | Same day | No (global) — used as a shared context term |

Each component standardised (z-score vs its own history); weights documented in config. Signal shows *when* something is happening; the Vulnerability Index shows *how much it matters*.

**Dashboard (for web-app plan):**
- Chokepoint panel: 90-day daily traffic sparkline vs baseline band, with event markers (GDELT spikes) on the same timeline
- Disruption status per chokepoint (normal / elevated / disrupted) on the map
- Long-term view: weekly traffic since 2019 (e.g. Red Sea 2024, Hormuz 2026 visible)
- "Last data" date shown per source, so the PortWatch lag is transparent

---

## 5. Phases

1. **PortWatch chokepoints** — load daily transits, replace guessed flows, fix Hormuz picture. *Biggest win, smallest scope.*
2. **Daily signals**: sentiment history, GDELT events, market indicators → disruption signal; index rebuild on measured data.
3. **Comtrade + EIA country flows** with source hierarchy and provenance — replace regional CSVs.
4. **PortWatch ports + Climate TRACE refineries** + GDELT event counts around major oil ports (Black Sea attacks etc. hit ports, not straits) + Port→Chokepoint and Port→Refinery links → infrastructure drill-down.
5. **WGI API + GEM pipelines**, remove all leftovers, freshness checks.
6. Web app (separate plan).

Each phase: code → you review → run → commit, with your approval at each step.

---

## 6. Decisions needed from you

1. ~~History depth~~ → **decided: weekly (7-day totals) since 2019, Neo4j only** (~25k nodes; weekly is the standard for AIS flow data)
2. ~~Production/consumption~~ → **decided: EIA only** (Dec 2026 check: JODI no longer covers Russia, Iraq, UAE, Iran, Brazil, Qatar, Oman — too large to gap-fill; IEA paid/OECD-only). JODI kept as a cross-check.
3. ~~Pipelines~~ → **decided: GEM, manual download via form (~yearly)**, staleness alert if file > 12 months old. Note: latest GEM release is March 2025 (checked 2026-12-21) despite "updated annually"
4. ~~Port scope~~ → **decided: ~295 ports** (top-50 tanker ports + nearest port of each coastal refinery; top-50 alone covered only 23% of coastal refining capacity), **weekly, stored as yearly bundles**
5. ~~EI data~~ → **decided: replace with Comtrade (all years) + EIA for US imports**; EI used only as yearly benchmark

## Signal notes (step 2d)

- Bosphorus: event component off — the box is Istanbul city news; traffic + market only.
- Possible later improvement: Red Sea box (11–20°N, 38–44°E, excl. Sana'a) — stronger events signal; needs GDELT recount (~45 min).
- Danish Straits: PortWatch tracks only the Øresund (not the Great Belt). Since step 6 the index and signal use a weekly estimate: tanker cargo at all 88 Baltic ports (2024 ≈ 248 Mt vs EIA ≈ 245 Mt). Baltic cargo fell ~14% in 2025 and further in early 2026, so the signal is often 'elevated' — plausibly linked to sanctions on Russian oil and the shadow-fleet crackdown (cause not verified).
- PortWatch daily *port* data: CSV download is generated on demand and hits the shared quota (chokepoint CSV is cached and does not) → step 6 needs a robust fetch strategy.
- GDELT outage 14–22 Jun 2025 overlaps the Israel–Iran war: that event cannot be backtested.

## Known limits

- GDELT total volume varies (Dec 2026 ≈ half of Feb 2026) → always use share of total, not raw counts. Event geocoding is coarse; bounding boxes need tuning per chokepoint.

- Market indicators are global, not chokepoint-specific; they set context, not attribution.
- GDELT counts media coverage, not events themselves — biased toward heavily reported regions.
- PortWatch = AIS estimates; ships with transponders off ("dark" transits, common around Hormuz in 2026) are missed. Lag ~1 week.
- PortWatch `Oresund Strait` ≠ all Danish straits (Great Belt, the main tanker route, not covered).
- Comtrade: annual only on the free tier; exporters like Saudi Arabia don't report partners, so flows use importer reports.
- EIA (barrels) ↔ Comtrade (tonnes) conversion adds ~2–3% uncertainty depending on crude grade.
- Climate TRACE refineries: no operating-status field (closed sites may remain); reference year not stated. Port→Refinery links are inferred (distance / pipeline), labelled as such.
- Port→Chokepoint links exist only where geography leaves one way out (Gulf, Baltic, Black Sea). Trade flows get no sea route: tested against EIA's measured chokepoint volumes (Dec 2026), route guesses were off by up to a quarter or more, so they were dropped.
- Comtrade misses most of Iran's crude exports (buyers under sanctions don't report them; cargoes often relabelled). Israel does not report its suppliers.

## Step 6 plan — infrastructure layer (Dec 2026)

Goal: Neo4j as a fast layer to trace oil through nodes. Questions the app must answer:
1. If a chokepoint closes, which countries and refineries lose oil, and how much?
2. Which ports feed a refinery, and which chokepoints does its oil pass?
3. Which Baltic ports depend on the Danish Straits? (→ Danish traffic estimate)

New nodes: ~300 oil ports (PortWatch, weekly tanker activity in yearly bundles);
~730 refineries (Climate TRACE, capacity).

Links (every inferred link carries `inferred: true` + method):
| Link | Basis | Type |
|---|---|---|
| Port → Country | location | fact |
| Refinery → nearest Port | distance rule | inferred |
| Port → Chokepoint | sea-region geography | inferred |

First task: reliable fetch of PortWatch daily port data (on-demand CSV hits the shared quota).
