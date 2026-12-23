// Crude volumes: million tonnes for large flows, thousand tonnes for small ones (never "0.0").
export function formatVolume(mt: number): string {
  if (mt >= 10) return `${mt.toFixed(0)} million tonnes`;
  if (mt >= 1) return `${mt.toFixed(1)} million tonnes`;
  const kt = mt * 1000;
  if (kt >= 1) return `${kt.toFixed(0)} thousand tonnes`;
  return "under 1 thousand tonnes";
}
