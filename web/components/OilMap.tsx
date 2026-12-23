"use client";

import { formatVolume } from "@/lib/format";
import { useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import Map, { NavigationControl, useControl, type MapRef, type ViewState } from "react-map-gl/maplibre";
import countryPoints from "@/lib/country-points.json";
import { MapboxOverlay, type MapboxOverlayProps } from "@deck.gl/mapbox";
import { ArcLayer, GeoJsonLayer, IconLayer, ScatterplotLayer } from "@deck.gl/layers";
import { PathStyleExtension, type PathStyleExtensionProps } from "@deck.gl/extensions";
import type { Layer, PickingInfo } from "@deck.gl/core";
import type { Feature, Geometry } from "geojson";
import { setWorkerUrl } from "maplibre-gl";
import "maplibre-gl/dist/maplibre-gl.css";
import type { Chokepoint, Flow, Port, Refinery, Status } from "@/lib/data";

// Bundlers can't resolve MapLibre's worker; serve a copy from /public (postinstall script).
setWorkerUrl("/maplibre/maplibre-gl-worker.mjs");

const STYLE = "https://tiles.openfreemap.org/styles/dark";   // free, no key (OpenStreetMap data)
// Country-level map: keep only land, water, sea names, country borders and country names
const KEEP_LAYERS = new Set(["background", "water", "water_name", "boundary_country_z0-4",
  "boundary_country_z5-", "place_country_other", "place_country_minor", "place_country_major"]);

type RGB = [number, number, number];
export const STATUS_COLOR: Record<Status | "unknown", RGB> = {
  normal:    [74, 222, 128],
  elevated:  [250, 204, 21],
  disrupted: [248, 113, 113],
  unknown:   [148, 163, 184],
};
const EXPORT_COLOR: RGB = [251, 146, 60];   // orange end = exporter
const IMPORT_COLOR: RGB = [56, 189, 248];   // blue end = importer
const BEHIND_COLOR: RGB = [167, 139, 250];  // violet = country behind the selected chokepoint
const PIPE_COLOR: RGB = [168, 162, 158];    // warm grey: pipelines are background, not data
const PORT_COLOR: RGB = [228, 228, 231];    // light grey = oil port

const REFINERY_COLOR: RGB = [214, 211, 209]; // pale square = refinery (ports are round dots)
// Square outline with a faint fill, so the whole square is hoverable; coloured by getColor (mask)
const SQUARE = {
  id: "square", width: 32, height: 32, mask: true,
  url: "data:image/svg+xml;utf8," + encodeURIComponent(
    '<svg xmlns="http://www.w3.org/2000/svg" width="32" height="32">' +
    '<rect x="3" y="3" width="26" height="26" fill="white" fill-opacity="0.2" stroke="white" stroke-width="5"/></svg>'),
};
const ATTRIBUTION = "Pipelines: Global Energy Monitor (CC BY 4.0) · Refineries: Climate TRACE (CC BY 4.0) · " +
  "Ports and traffic: IMF PortWatch · Trade: UN Comtrade · Borders: Natural Earth";

type PipeProps = { id: string; name: string; capacity_bpd: number | null; countries: string[];
                   ports: string[]; accuracy: string | null; schematic: boolean; offshore: boolean };
const DASHED = new PathStyleExtension({ dash: true });
const PIPES_URL = "/geo/pipelines.geojson";
const HIT_PAD = 16;     // px added around thin lines so they are easy to hover

const REPORTED: Record<Flow["reportedBy"], string> = {
  importer: "reported by the importer (UN Comtrade)",
  exporter: "reported by the exporter; the importer reports nothing (UN Comtrade)",
  us_statistics: "US import statistics (EIA)",
};

// deck.gl layers belong to one Deck. The overlay builds a new Deck whenever it is re-added
// (React Strict Mode, or the page coming back from hiding), so hand that Deck fresh copies.
function DeckOverlay(props: MapboxOverlayProps) {
  const latest = useRef(props);
  useLayoutEffect(() => { latest.current = props; });
  const overlay = useControl(() => new MapboxOverlay({ ...props, layers: [] }));
  // Runs right after useControl adds the overlay (its effect is declared first), on every (re)add
  useEffect(() => {
    const p = latest.current;
    overlay.setProps({ ...p, layers: (p.layers ?? []).map((l) => (l as Layer).clone({})) });
  }, [overlay]);
  overlay.setProps(props);
  return null;
}

type Props = {
  chokepoints: Chokepoint[];
  flows: Flow[];
  names: Record<string, string>;
  maxVolume: number;
  selectedChokepoint: string | null;
  selectedCountry: string | null;
  shading: Record<string, "only" | "partly"> | null;   // chokepoint view: countries behind it
  onChokepointClick: (id: string) => void;
  onCountryClick: (iso3: string) => void;
  onEmptyClick: () => void;                    // click on the sea (nothing picked)
  showPipelines: boolean;
  showChokepoints: boolean;
  ports: Port[] | null;                        // null = layer off
  refineries: Refinery[] | null;               // null = layer off
};

type Hover = { x: number; y: number; chokepoint?: Chokepoint; flow?: Flow; country?: string;
               pipe?: PipeProps; port?: Port; refinery?: Refinery };
type CountryFeature = { properties: { iso3: string; name: string } };

export default function OilMap(p: Props) {
  const [hover, setHover] = useState<Hover | null>(null);
  // Next.js hides this page (React Activity) on navigating away, which destroys the map;
  // a new key on return builds a fresh map instead of reattaching layers to the dead one.
  const [mapKey, setMapKey] = useState(0);
  useEffect(() => () => setMapKey((k) => k + 1), []);
  // Centre the map on a newly selected country or chokepoint (zoom stays as it is)
  const mapRef = useRef<MapRef>(null);
  const cp = p.chokepoints.find((c) => c.id === p.selectedChokepoint);
  const target: [number, number] | null = cp ? [cp.lon, cp.lat]
    : p.selectedCountry ? ((countryPoints as Record<string, number[]>)[p.selectedCountry] as [number, number] | undefined) ?? null : null;
  const [tLon, tLat] = target ?? [null, null];
  useEffect(() => {
    if (tLon != null && tLat != null) mapRef.current?.flyTo({ center: [tLon, tLat], duration: 800 });
  }, [tLon, tLat]);
  const [view, setView] = useState<Partial<ViewState>>({ longitude: 40, latitude: 22, zoom: 1.6 });  // kept for the rebuilt map
  const cpName = useMemo(
    () => Object.fromEntries(p.chokepoints.map((c) => [c.id, c.name])), [p.chokepoints]);

  const hoverPipe = hover?.pipe?.id ?? null;
  const hoverFlow = hover?.flow ?? null;
  const layers = (() => {
    const width = (f: Flow) => 1 + 11 * Math.sqrt(f.volumeMt / Math.max(p.maxVolume, 1));
    const alpha = 200;
    const pipeWidth = (f: Feature<Geometry, PipeProps>) => 1 + 3 * Math.sqrt((f.properties.capacity_bpd ?? 0) / 5e6);
    return [
      new GeoJsonLayer<CountryFeature["properties"]>({
        id: "countries",
        data: "/geo/countries.geojson",            // Natural Earth 1:110m (public domain)
        filled: true,
        stroked: true,
        getFillColor: (f) => {
          if (f.properties.iso3 === p.selectedCountry) return [56, 189, 248, 50];
          const s = p.shading?.[f.properties.iso3];
          if (!s) return [0, 0, 0, 0];
          return [...BEHIND_COLOR, s === "only" ? 170 : 60];
        },
        getLineColor: (f) => (f.properties.iso3 === p.selectedCountry ? [56, 189, 248, 200] : [0, 0, 0, 0]),
        lineWidthMinPixels: 1,
        pickable: true,
        autoHighlight: true,
        highlightColor: [255, 255, 255, 25],
        onHover: (i: PickingInfo<CountryFeature>) =>
          setHover(i.object ? { x: i.x, y: i.y, country: i.object.properties.name } : null),
        onClick: (i: PickingInfo<CountryFeature>) => { if (i.object) p.onCountryClick(i.object.properties.iso3); },
        updateTriggers: { getFillColor: [p.selectedCountry, p.shading], getLineColor: p.selectedCountry },
      }),
      new GeoJsonLayer<PipeProps, PathStyleExtensionProps<Feature<Geometry, PipeProps>>>({
        id: "pipelines",
        data: PIPES_URL,                           // GEM Global Oil Infrastructure Tracker
        visible: p.showPipelines,
        stroked: true,
        filled: false,
        getLineColor: (f) => (f.properties.id === hoverPipe ? [255, 255, 255, 230] : [...PIPE_COLOR, 145]),  // ~3:1 against the land
        getLineWidth: pipeWidth,
        lineWidthUnits: "pixels",
        extensions: [DASHED],
        getDashArray: (f) => (f.properties.schematic ? [3, 3] : [0, 0]),   // straight = route unknown
        dashJustified: true,
        updateTriggers: { getLineColor: hoverPipe },
      }),
      new GeoJsonLayer<PipeProps>({               // invisible, wider band: easy to hover
        id: "pipelines-hit",
        data: PIPES_URL,
        visible: p.showPipelines,
        stroked: true,
        filled: false,
        getLineColor: [0, 0, 0, 1],
        getLineWidth: (f) => pipeWidth(f) + HIT_PAD,
        lineWidthUnits: "pixels",
        pickable: true,
        onHover: (i: PickingInfo<{ properties: PipeProps }>) =>
          setHover(i.object ? { x: i.x, y: i.y, pipe: i.object.properties } : null),
      }),
      new ArcLayer<Flow>({
        id: "flows",
        data: p.flows,
        getSourcePosition: (f) => f.source,
        getTargetPosition: (f) => f.target,
        getSourceColor: (f) => (f === hoverFlow ? [255, 255, 255, 230] : [...EXPORT_COLOR, alpha]),
        getTargetColor: (f) => (f === hoverFlow ? [255, 255, 255, 230] : [...IMPORT_COLOR, alpha]),
        getWidth: width,
        widthUnits: "pixels",
        greatCircle: true,
        getHeight: 0.6,
        updateTriggers: { getWidth: p.maxVolume, getSourceColor: hoverFlow, getTargetColor: hoverFlow },
      }),
      new ArcLayer<Flow>({                        // invisible, wider band: easy to hover
        id: "flows-hit",
        data: p.flows,
        getSourcePosition: (f) => f.source,
        getTargetPosition: (f) => f.target,
        getSourceColor: [0, 0, 0, 1],
        getTargetColor: [0, 0, 0, 1],
        getWidth: (f) => width(f) + HIT_PAD,
        widthUnits: "pixels",
        greatCircle: true,
        getHeight: 0.6,
        pickable: true,
        onHover: (i: PickingInfo<Flow>) => setHover(i.object ? { x: i.x, y: i.y, flow: i.object } : null),
        updateTriggers: { getWidth: p.maxVolume },
      }),
      new IconLayer<Refinery>({
        id: "refineries",
        data: p.refineries ?? [],
        visible: p.refineries !== null,
        getPosition: (d) => [d.lon, d.lat],
        getIcon: () => SQUARE,
        getSize: (d) => 5 + 6 * Math.sqrt((d.capacityBpd ?? 0) / 1e6),   // side length, px
        sizeUnits: "pixels",
        getColor: [...REFINERY_COLOR, 220],
        pickable: true,
        autoHighlight: true,
        highlightColor: [255, 255, 255, 230],
        onHover: (i: PickingInfo<Refinery>) => setHover(i.object ? { x: i.x, y: i.y, refinery: i.object } : null),
      }),
      new ScatterplotLayer<Port>({
        id: "ports",
        data: p.ports ?? [],
        visible: p.ports !== null,
        getPosition: (d) => [d.lon, d.lat],
        getRadius: (d) => 1.5 + 0.5 * Math.sqrt(d.exportMt + d.importMt),
        radiusUnits: "pixels",
        getFillColor: [...PORT_COLOR, 110],
        getLineColor: [24, 24, 27, 255],
        getLineWidth: 1,
        lineWidthUnits: "pixels",
        stroked: true,
        pickable: true,
        autoHighlight: true,
        highlightColor: [255, 255, 255, 255],
        onHover: (i: PickingInfo<Port>) => setHover(i.object ? { x: i.x, y: i.y, port: i.object } : null),
      }),
      new ScatterplotLayer<Chokepoint>({
        id: "chokepoints",
        visible: p.showChokepoints,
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
  })();

  return (
    <div className="relative h-full w-full" onMouseLeave={() => setHover(null)}>
      <Map
        ref={mapRef}
        key={mapKey}
        initialViewState={view}
        onMoveEnd={(e) => setView(e.viewState)}
        mapStyle={STYLE}
        attributionControl={{ compact: true, customAttribution: ATTRIBUTION }}
        style={{ width: "100%", height: "100%" }}
        cursor={hover ? "pointer" : "grab"}
        onLoad={(e) => {
          const map = e.target;
          map.getStyle().layers.forEach(({ id }) => {
            if (!KEEP_LAYERS.has(id)) map.setLayoutProperty(id, "visibility", "none");
          });
          // Credits start folded behind the (i) button; MapLibre opens them until the first drag
          map.once("idle", () => map.getContainer().querySelector(".maplibregl-compact")
            ?.classList.remove("maplibregl-compact-show"));
        }}
      >
        <NavigationControl position="top-right" showCompass={false} />
        <DeckOverlay layers={layers} pickingRadius={6} onClick={(i: PickingInfo) => { if (!i.layer) p.onEmptyClick(); }} />
      </Map>
      {hover && (
        <div
          className="pointer-events-none absolute z-10 w-max max-w-80 rounded-md border border-white/10 bg-zinc-900/95 px-3 py-2 text-xs text-zinc-100 shadow-lg"
          style={{                                 // open away from the nearest edges
            left: hover.x, top: hover.y,
            transform: `translate(${hover.x > window.innerWidth / 2 ? "calc(-100% - 12px)" : "12px"}, ` +
                       `${hover.y > window.innerHeight / 2 ? "calc(-100% - 12px)" : "12px"})`,
          }}
        >
          {hover.country && <div className="font-medium">{hover.country}</div>}
          {hover.chokepoint && <ChokepointTip c={hover.chokepoint} />}
          {hover.flow && <FlowTip f={hover.flow} names={p.names} />}
          {hover.pipe && <PipeTip d={hover.pipe} names={p.names} />}
          {hover.port && <PortTip d={hover.port} names={p.names} cpName={cpName} />}
          {hover.refinery && <RefineryTip d={hover.refinery} names={p.names} />}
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
      <div className="mt-1 text-zinc-500">Click for details</div>
    </>
  );
}

function FlowTip({ f, names }: { f: Flow; names: Record<string, string> }) {
  return (
    <>
      <div className="font-medium">
        {names[f.from] ?? f.from} → {names[f.to] ?? f.to}
      </div>
      <div className="text-zinc-300">
        {f.weightEstimated && "≈ "}{formatVolume(f.volumeMt)} of crude
      </div>
      {f.weightEstimated && (
        <div className="text-zinc-500">Estimated from the reported value (no weight reported)</div>
      )}
      <div className="text-zinc-500">{REPORTED[f.reportedBy]}</div>
    </>
  );
}

function PipeTip({ d, names }: { d: PipeProps; names: Record<string, string> }) {
  return (
    <>
      <div className="font-medium">{d.name}</div>
      <div className="text-zinc-300">
        {d.capacity_bpd ? `Capacity ${(d.capacity_bpd / 1e6).toFixed(2)} million barrels a day` : "Capacity not reported"}
      </div>
      <div className="text-zinc-400">{d.countries.map((c) => names[c] ?? c).join(", ")}</div>
      {d.ports.length > 0 && <div className="text-zinc-400">Reaches the sea at {d.ports.join(", ")}</div>}
      {d.offshore && <div className="text-zinc-400">Starts at an offshore oil field</div>}
      {d.schematic
        ? <div className="text-zinc-500">Exact route unknown: dashed line joins its ends</div>
        : d.accuracy === "low" && <div className="text-zinc-500">Route drawn approximately (source: low accuracy)</div>}
      <div className="mt-1 text-zinc-500">Global Energy Monitor</div>
    </>
  );
}

function RefineryTip({ d, names }: { d: Refinery; names: Record<string, string> }) {
  const cap = d.capacityBpd;
  return (
    <>
      <div className="font-medium">{d.name}</div>
      <div className="text-zinc-400">Refinery · {names[d.iso3] ?? d.iso3}</div>
      <div className="text-zinc-300">
        {cap ? `About ${cap >= 1e6 ? `${(cap / 1e6).toFixed(1)} million` : `${Math.round(cap / 1000)} thousand`} barrels a day`
             : "Capacity not reported"}
      </div>
      {d.owners.length > 0 && <div className="text-zinc-400">Owner: {d.owners.slice(0, 2).join(", ")}{d.owners.length > 2 && " and others"}</div>}
      {d.ports.length > 0 && <div className="text-zinc-400">Crude arrives through {d.ports.join(", ")}</div>}
      <div className="mt-1 text-zinc-500">Capacity is an estimate, rated low confidence (Climate TRACE)</div>
    </>
  );
}

function PortTip({ d, names, cpName }: { d: Port; names: Record<string, string>; cpName: Record<string, string> }) {
  return (
    <>
      <div className="font-medium">{d.name}</div>
      <div className="text-zinc-400">{names[d.iso3] ?? d.iso3}</div>
      <div className="text-zinc-300">
        Tankers loaded {formatVolume(d.exportMt)}, unloaded {formatVolume(d.importMt)}
      </div>
      <div className="text-zinc-500">Crude and oil products together (IMF PortWatch, ship tracking)</div>
      {d.refineries > 0 && <div className="text-zinc-400">Supplies {d.refineries} {d.refineries === 1 ? "refinery" : "refineries"} nearby</div>}
      {d.pipelines.length > 0 && <div className="text-zinc-400">Pipelines: {d.pipelines.slice(0, 3).join(", ")}{d.pipelines.length > 3 && " and more"}</div>}
      {d.chokepoint && <div className="text-zinc-400">Must pass {cpName[d.chokepoint] ?? d.chokepoint} to reach the ocean</div>}
    </>
  );
}
