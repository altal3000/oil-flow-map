"use client";

import { useMemo, useState } from "react";
import Map, { NavigationControl, useControl } from "react-map-gl/maplibre";
import { MapboxOverlay, type MapboxOverlayProps } from "@deck.gl/mapbox";
import { ArcLayer, GeoJsonLayer, ScatterplotLayer } from "@deck.gl/layers";
import type { PickingInfo } from "@deck.gl/core";
import { setWorkerUrl } from "maplibre-gl";
import "maplibre-gl/dist/maplibre-gl.css";
import type { Chokepoint, Flow, Status } from "@/lib/data";

// Bundlers can't resolve MapLibre's worker; serve a copy from /public (postinstall script).
setWorkerUrl("/maplibre/maplibre-gl-worker.mjs");

const STYLE = "https://tiles.openfreemap.org/styles/dark";   // free, no key (OpenStreetMap data)
// Country-level map: hide state/province borders and sub-national labels of the base style
const HIDDEN_LAYERS = ["boundary_state", "place_state", "place_other", "place_suburb",
                       "place_village", "place_town"];

type RGB = [number, number, number];
export const STATUS_COLOR: Record<Status | "unknown", RGB> = {
  normal:    [74, 222, 128],
  elevated:  [250, 204, 21],
  disrupted: [248, 113, 113],
  unknown:   [148, 163, 184],
};
const EXPORT_COLOR: RGB = [251, 146, 60];   // orange end = exporter
const IMPORT_COLOR: RGB = [56, 189, 248];   // blue end = importer

const REPORTED: Record<Flow["reportedBy"], string> = {
  importer: "reported by the importer (UN Comtrade)",
  exporter: "reported by the exporter; the importer reports nothing (UN Comtrade)",
  us_statistics: "US import statistics (EIA)",
};

function DeckOverlay(props: MapboxOverlayProps) {
  const overlay = useControl(() => new MapboxOverlay(props));
  overlay.setProps(props);
  return null;
}

type Props = {
  chokepoints: Chokepoint[];
  flows: Flow[];
  names: Record<string, string>;
  maxVolume: number;
  dimPossibleOf: string | null;          // chokepoint filter: show 'possible' flows fainter
  selectedChokepoint: string | null;
  selectedCountry: string | null;
  onChokepointClick: (id: string) => void;
  onCountryClick: (iso3: string) => void;
};

type Hover = { x: number; y: number; chokepoint?: Chokepoint; flow?: Flow; country?: string };
type CountryFeature = { properties: { iso3: string; name: string } };

export default function OilMap(p: Props) {
  const [hover, setHover] = useState<Hover | null>(null);
  const cpName = useMemo(
    () => Object.fromEntries(p.chokepoints.map((c) => [c.id, c.name])), [p.chokepoints]);

  const layers = useMemo(() => {
    const width = (f: Flow) => 1 + 11 * Math.sqrt(f.volumeMt / Math.max(p.maxVolume, 1));
    const alpha = (f: Flow) => (p.dimPossibleOf && !f.certain.includes(p.dimPossibleOf) ? 70 : 200);
    return [
      new GeoJsonLayer<CountryFeature["properties"]>({
        id: "countries",
        data: "/geo/countries.geojson",            // Natural Earth 1:110m (public domain)
        filled: true,
        stroked: true,
        getFillColor: (f) => (f.properties.iso3 === p.selectedCountry ? [56, 189, 248, 50] : [0, 0, 0, 0]),
        getLineColor: (f) => (f.properties.iso3 === p.selectedCountry ? [56, 189, 248, 200] : [0, 0, 0, 0]),
        lineWidthMinPixels: 1,
        pickable: true,
        autoHighlight: true,
        highlightColor: [255, 255, 255, 25],
        onHover: (i: PickingInfo<CountryFeature>) =>
          setHover(i.object ? { x: i.x, y: i.y, country: i.object.properties.name } : null),
        onClick: (i: PickingInfo<CountryFeature>) => { if (i.object) p.onCountryClick(i.object.properties.iso3); },
        updateTriggers: { getFillColor: p.selectedCountry, getLineColor: p.selectedCountry },
      }),
      new ArcLayer<Flow>({
        id: "flows",
        data: p.flows,
        getSourcePosition: (f) => f.source,
        getTargetPosition: (f) => f.target,
        getSourceColor: (f) => [...EXPORT_COLOR, alpha(f)],
        getTargetColor: (f) => [...IMPORT_COLOR, alpha(f)],
        getWidth: width,
        widthUnits: "pixels",
        greatCircle: true,
        getHeight: 0.6,
        pickable: true,
        autoHighlight: true,
        highlightColor: [255, 255, 255, 220],
        onHover: (i: PickingInfo<Flow>) => setHover(i.object ? { x: i.x, y: i.y, flow: i.object } : null),
        updateTriggers: { getSourceColor: p.dimPossibleOf, getTargetColor: p.dimPossibleOf, getWidth: p.maxVolume },
      }),
      new ScatterplotLayer<Chokepoint>({
        id: "chokepoints",
        data: p.chokepoints,
        getPosition: (d) => [d.lon, d.lat],
        getRadius: (d) => 6 + 14 * (d.vulnerability ?? 0),
        radiusUnits: "pixels",
        getFillColor: (d) => [...STATUS_COLOR[d.status ?? "unknown"], 220],
        getLineColor: (d) => (d.id === p.selectedChokepoint ? [255, 255, 255, 255] : [255, 255, 255, 140]),
        getLineWidth: (d) => (d.id === p.selectedChokepoint ? 3 : 1),
        lineWidthUnits: "pixels",
        stroked: true,
        pickable: true,
        onHover: (i: PickingInfo<Chokepoint>) =>
          setHover(i.object ? { x: i.x, y: i.y, chokepoint: i.object } : null),
        onClick: (i: PickingInfo<Chokepoint>) => { if (i.object) p.onChokepointClick(i.object.id); },
        updateTriggers: { getLineColor: p.selectedChokepoint, getLineWidth: p.selectedChokepoint },
      }),
    ];
  }, [p]);

  return (
    <div className="relative h-full w-full" onMouseLeave={() => setHover(null)}>
      <Map
        initialViewState={{ longitude: 40, latitude: 22, zoom: 1.6 }}
        mapStyle={STYLE}
        attributionControl={{ compact: true }}
        style={{ width: "100%", height: "100%" }}
        cursor={hover ? "pointer" : "grab"}
        onLoad={(e) => HIDDEN_LAYERS.forEach((id) => {
          if (e.target.getLayer(id)) e.target.setLayoutProperty(id, "visibility", "none");
        })}
      >
        <NavigationControl position="top-right" showCompass={false} />
        <DeckOverlay layers={layers} />
      </Map>
      {hover && (
        <div
          className="pointer-events-none absolute z-10 max-w-80 rounded-md border border-white/10 bg-zinc-900/95 px-3 py-2 text-xs text-zinc-100 shadow-lg"
          style={{ left: hover.x + 12, top: hover.y + 12 }}
        >
          {hover.country && <div className="font-medium">{hover.country}</div>}
          {hover.chokepoint && <ChokepointTip c={hover.chokepoint} />}
          {hover.flow && <FlowTip f={hover.flow} names={p.names} cpName={cpName} />}
        </div>
      )}
    </div>
  );
}

function ChokepointTip({ c }: { c: Chokepoint }) {
  return (
    <>
      <div className="font-medium">{c.name}</div>
      <div className="text-zinc-400">
        Status: <span style={{ color: `rgb(${STATUS_COLOR[c.status ?? "unknown"].join(",")})` }}>
          {c.status ?? "no signal"}
        </span>
      </div>
      {c.trafficRatio != null && (
        <div className="text-zinc-400">
          Tanker traffic: {Math.round(c.trafficRatio * 100)}% of usual
          {c.trafficAsOf && ` (week to ${c.trafficAsOf})`}
        </div>
      )}
      {c.vulnerability != null && (
        <div className="text-zinc-400">
          Vulnerability index: {c.vulnerability.toFixed(2)}
          {c.coverage === "estimated" && " (traffic estimated)"}
        </div>
      )}
      <div className="mt-1 text-zinc-500">Click to show the flows through it</div>
    </>
  );
}

function FlowTip({ f, names, cpName }: { f: Flow; names: Record<string, string>; cpName: Record<string, string> }) {
  const list = (ids: string[]) => ids.map((i) => cpName[i] ?? i).join(", ");
  return (
    <>
      <div className="font-medium">
        {names[f.from] ?? f.from} → {names[f.to] ?? f.to}
      </div>
      <div className="text-zinc-300">
        {f.weightEstimated && "≈ "}{f.volumeMt.toFixed(1)} million tonnes of crude
      </div>
      {f.weightEstimated && (
        <div className="text-zinc-500">Estimated from the reported value (no weight reported)</div>
      )}
      <div className="text-zinc-500">{REPORTED[f.reportedBy]}</div>
      <div className="mt-1 text-zinc-400">
        {f.route === "pipeline" && "Moves by pipeline"}
        {f.route === "unknown" && "Route unknown (no port data)"}
        {f.route === "sea" && (
          <>
            {f.certain.length > 0 ? <>Passes {list(f.certain)}</> : <>No chokepoint on every route</>}
            {f.possible.length > 0 && <div className="text-zinc-500">May pass {list(f.possible)}</div>}
          </>
        )}
      </div>
    </>
  );
}
