// Crude volumes: million tonnes for large flows, thousand tonnes for small ones (never "0.0").
export function formatVolume(mt: number): string {
  if (mt >= 10) return `${mt.toFixed(0)} million tonnes`;
  if (mt >= 1) return `${mt.toFixed(1)} million tonnes`;
  const kt = mt * 1000;
  if (kt >= 1) return `${kt.toFixed(0)} thousand tonnes`;
  return "under 1 thousand tonnes";
}

// Dates, one style everywhere: "27 Dec 2026", "Dec 2026". Input: ISO "2026-12-27" or "2026-12".
const utc = (iso: string) => new Date(`${iso.length === 7 ? `${iso}-01` : iso}T00:00:00Z`);
export const formatDay = (iso: string) =>
  utc(iso).toLocaleDateString("en-GB", { day: "numeric", month: "short", year: "numeric", timeZone: "UTC" });
export const formatMonth = (iso: string) =>
  utc(iso).toLocaleDateString("en-GB", { month: "short", year: "numeric", timeZone: "UTC" });
// Weekly data is named by its last day (Sunday); the files store the first (Monday)
export const formatWeekEnd = (monday: string) =>
  formatDay(new Date(utc(monday).getTime() + 6 * 86_400_000).toISOString().slice(0, 10));
