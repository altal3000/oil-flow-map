// Crude oil and condensate through each chokepoint, million barrels a day — measured by EIA
// from Vortexa tanker tracking. Panama is by fiscal year. Lombok and Gibraltar are not covered.
export const EIA_SOURCE =
  "https://www.eia.gov/international/analysis/special-topics/World_Oil_Transit_Chokepoints";
export const EIA_CRUDE: Record<string, { y2024: number; h1_2025: number }> = {
  chk_hormuz:    { y2024: 14.6, h1_2025: 14.7 },
  chk_malacca:   { y2024: 15.9, h1_2025: 16.6 },
  chk_suez:      { y2024: 3.0,  h1_2025: 2.8 },   // Suez Canal + SUMED pipeline
  chk_bab:       { y2024: 2.7,  h1_2025: 2.4 },
  chk_danish:    { y2024: 2.7,  h1_2025: 2.7 },
  chk_bosphorus: { y2024: 2.0,  h1_2025: 2.2 },   // Turkish Straits (Dardanelles row)
  chk_panama:    { y2024: 0.1,  h1_2025: 0.1 },
  chk_cape:      { y2024: 5.8,  h1_2025: 6.1 },
};
