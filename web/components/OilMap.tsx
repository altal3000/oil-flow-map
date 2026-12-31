"use client";

import { formatDay, formatVolume } from "@/lib/format";
import { useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import Map, { NavigationControl, useControl, type MapRef, type ViewState } from "react-map-gl/maplibre";
import countryPoints from "@/lib/country-points.json";
import { MapboxOverlay, type MapboxOverlayProps } from "@deck.gl/mapbox";
import { GeoJsonLayer, IconLayer, ScatterplotLayer } from "@deck.gl/layers";
import { PathStyleExtension, type PathStyleExtensionProps } from "@deck.gl/extensions";
import type { Layer, PickingInfo } from "@deck.gl/core";
import type { Feature, FeatureCollection, Geometry } from "geojson";
import { setWorkerUrl, type Map as MaplibreMap } from "maplibre-gl";
import "maplibre-gl/dist/maplibre-gl.css";
import type { Chokepoint, Port, Refinery, Status } from "@/lib/data";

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
const OUT_COLOR: RGB = [251, 146, 60];      // orange = where the selected country sells
const IN_COLOR: RGB = [56, 189, 248];       // blue = where it buys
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
const PIPES_RELEASE = "June 2026 release";   // change with a new GEM download (also on the About page)
const WORLD = { longitude: 40, latitude: 22, zoom: 1.6 };   // the starting view
const MOBILE = 768;
// Touch screens have no hover: a tap would leave a highlight or tooltip on the last thing tapped
const canHover = typeof window !== "undefined" && window.matchMedia("(hover: hover)").matches;   // below this width the panel is a sheet at the bottom

/** Map padding that keeps clear of the panel: a column on the left, or on phones the drawer at the bottom. */
function panelPad(w: number, h: number) {
  return w < MOBILE   // centred in the map left above the drawer
    ? { top: 20, bottom: h * 0.5 + 20, left: 20, right: 20 }
    : { top: Math.min(40, h * 0.1), bottom: Math.min(40, h * 0.1),
        left: Math.min(420, w * 0.4), right: Math.min(60, w * 0.08) };
}
const COUNTRY_ZOOM = 4;       // standard zoom for a selected country (lower if it does not fit)
const CHOKEPOINT_ZOOM = 5;
const PORT_ZOOM = 6;
const HIT_PAD = 16;     // px added around thin lines so they are easy to hover

// deck.gl layers belong to one Deck. The overlay builds a new Deck whenever it is re-added
// (React Strict Mode, or the page coming back from hiding), so hand that Deck fresh copies.
// onDrawn: after the overlay is (re)added, its first frame with every layer loaded
function DeckOverlay({ onDrawn, onReady, ...props }: MapboxOverlayProps & { onDrawn?: () => void; onReady?: (o: MapboxOverlay) => void }) {
  const latest = useRef({ props, onDrawn });
  useLayoutEffect(() => { latest.current = { props, onDrawn }; });
  const overlay = useControl(() => new MapboxOverlay({ ...props, layers: [] }));
  useEffect(() => { onReady?.(overlay); }, [overlay, onReady]);
  // Runs right after useControl adds the overlay (its effect is declared first), on every (re)add
  useEffect(() => {
    const p = latest.current.props;
    let drawnOnce = false;
    overlay.setProps({
      ...p, layers: (p.layers ?? []).map((l) => (l as Layer).clone({})),
      onAfterRender: () => {
        const deck = (overlay as unknown as { _deck?: { layerManager?: { getLayers: () => { isLoaded: boolean }[] } } })._deck;
        if (drawnOnce || deck?.layerManager?.getLayers().some((l) => !l.isLoaded)) return;
        drawnOnce = true;
        requestAnimationFrame(() => latest.current.onDrawn?.());
      },
    });
  }, [overlay]);
  overlay.setProps(props);
  return null;
}

type Props = {
  chokepoints: Chokepoint[];
  // Country view: its trade partners in the year, shaded by volume (million tonnes)
  // World view (nothing selected): every country by its total exports or imports
  partners: { side: "out" | "in"; volumes: Record<string, number>; name: string; year: number; world: boolean;
              top?: Record<string, { iso3: string; mt: number }[]>;
              trend?: Record<string, { year: number; mt: number; unreported: boolean }[]> } | null;
  names: Record<string, string>;
  showAllPartners: number;
  zoomOut: number;                             // bumped when a panel is closed: back to the world view                     // bumped by "Show all partners": zoom out to every partner
  selectedChokepoint: string | null;
  selectedCountry: string | null;
  selectedPort: Port | null;
  onPortClick: (port: Port) => void;
  shading: Record<string, "only" | "partly"> | null;   // chokepoint view: countries behind it
  onChokepointClick: (id: string) => void;
  onCountryClick: (iso3: string) => void;
  onEmptyClick: () => void;                    // click on the sea (nothing picked)
  showPipelines: boolean;
  showChokepoints: boolean;
  ports: Port[] | null;                        // null = layer off
  portYear: number;                            // year the port totals cover
  refineries: Refinery[] | null;               // null = layer off
};

type Hover = { x: number; y: number; chokepoint?: Chokepoint; country?: string; iso3?: string;
               pipe?: PipeProps; port?: Port; refinery?: Refinery };
type CountryFeature = { properties: { iso3: string; name: string } };

// Kept for the whole visit: coming back to the map tab reuses the map and its data instead of loading again
let GEO: { countries: FeatureCollection; pipes: FeatureCollection } | null = null;
let drawn = false;

export default function OilMap(p: Props) {
  const [hover, setHover] = useState<Hover | null>(null);
  const [ready, setReady] = useState(drawn);   // the first time, shown once the first view is drawn
  const [geo, setGeo] = useState(GEO);
  const box = useRef<HTMLDivElement>(null);
  // Hidden before the first paint, on mount and on coming back to the tab (layout effects run again then);
  // shown when the overlay has drawn every layer
  useLayoutEffect(() => {
    const el = box.current;
    if (!el) return;
    Object.assign(el.style, { transition: "none", opacity: "0" });
    const t = setTimeout(() => Object.assign(el.style, { transition: "", opacity: "" }), 1500);   // never stay hidden
    return () => clearTimeout(t);
  }, []);
  useEffect(() => {
    if (GEO) return;
    Promise.all([fetch("/geo/countries.geojson").then((r) => r.json()), fetch(PIPES_URL).then((r) => r.json())])
      .then(([countries, pipes]) => { GEO = { countries, pipes }; setGeo(GEO); });
  }, []);
  // Next.js hides this page (React Activity) on navigating away, which takes the map down;
  // a new key on return mounts it again, and reuseMaps hands it the same map, already drawn.
  const [mapKey, setMapKey] = useState(0);
  useEffect(() => () => setMapKey((k) => k + 1), []);
  // Zoom to a newly selected country (its main landmass) or chokepoint
  const mapRef = useRef<MapRef>(null);
  const [deck, setDeck] = useState<MapboxOverlay | null>(null);
  // Phones: a finger is wide and ports are small, so a tap on land or sea first looks for a port,
  // chokepoint or refinery nearby, then a pipeline; only then does it count as a tap on the country or the sea
  const tapNear = (x: number, y: number) => {
    if (canHover) return false;
    const near = deck?.pickObject({ x, y, radius: 18, layerIds: ["chokepoints", "ports", "refineries"] })
      ?? deck?.pickObject({ x, y, radius: 12, layerIds: ["pipelines-hit"] });
    const onClick = near?.layer?.props.onClick as ((i: PickingInfo) => void) | undefined;
    if (!near?.object || !onClick) return false;
    onClick(near);
    return true;
  };
  const bounds = useMemo(() => geo && mainBounds(geo.countries as unknown as Parameters<typeof mainBounds>[0]), [geo]);
  const cp = p.chokepoints.find((c) => c.id === p.selectedChokepoint);
  const cpLon = cp?.lon, cpLat = cp?.lat;
  const portLon = p.selectedPort?.lon, portLat = p.selectedPort?.lat;
  useEffect(() => {
    const map = mapRef.current;
    if (!map) return;
    // Keep clear of the panel column, but never more than the map has room for
    const { clientWidth: w, clientHeight: h } = map.getContainer();
    const pad = panelPad(w, h);
    // Same framing from any position: a standard zoom, centred in the map area beside the panel.
    // A country too big for that zoom is zoomed out just enough to fit.
    if (portLon != null && portLat != null) {
      map.flyTo({ center: [portLon, portLat], zoom: PORT_ZOOM, padding: pad, duration: 900 });
    } else if (cpLon != null && cpLat != null) {
      map.flyTo({ center: [cpLon, cpLat], zoom: CHOKEPOINT_ZOOM, padding: pad, duration: 900 });
    } else if (p.selectedCountry && bounds?.[p.selectedCountry]) {
      const [w0, s0, e0, n0] = bounds[p.selectedCountry];
      // MapLibre's own fit: centred as drawn (the Mercator middle, not the average latitude)
      map.fitBounds([[w0, s0], [e0, n0]], { padding: pad, maxZoom: COUNTRY_ZOOM, duration: 900 });
    } else if (p.selectedCountry) {
      const pt = (countryPoints as Record<string, number[]>)[p.selectedCountry];
      if (pt) map.flyTo({ center: [pt[0], pt[1]], zoom: COUNTRY_ZOOM, padding: pad, duration: 900 });
    }
  }, [portLon, portLat, cpLon, cpLat, p.selectedCountry, bounds]);

  // A panel closed: back to the starting world view, as a click on the sea does
  useEffect(() => {
    if (p.zoomOut) mapRef.current?.flyTo({ center: [WORLD.longitude, WORLD.latitude], zoom: WORLD.zoom, padding: { top: 0, bottom: 0, left: 0, right: 0 }, duration: 900 });
  }, [p.zoomOut]);

  // "Show all partners": fit the country and every partner, the short way round the globe
  const partnersRef = useRef(p.partners);
  useLayoutEffect(() => { partnersRef.current = p.partners; });
  useEffect(() => {
    const map = mapRef.current, partners = partnersRef.current;
    if (!p.showAllPartners || !map || !partners || !p.selectedCountry) return;
    const pts = [p.selectedCountry, ...Object.keys(partners.volumes)]
      .map((iso3) => (countryPoints as Record<string, number[]>)[iso3]).filter(Boolean);
    if (pts.length < 2) return;
    // A box centred on the selected country, wide enough to reach every partner (the short way round)
    const [cx, cy] = pts[0];
    const dLon = Math.max(...pts.map((q) => { const d = Math.abs(q[0] - cx) % 360; return d > 180 ? 360 - d : d; }));
    const dLat = Math.max(...pts.map((q) => Math.abs(q[1] - cy)));
    const { clientWidth: w, clientHeight: h } = map.getContainer();
    const pad = panelPad(w, h);
    const box: [[number, number], [number, number]] =
      [[cx - dLon, Math.max(-85, cy - dLat)], [cx + dLon, Math.min(85, cy + dLat)]];
    const cam = map.cameraForBounds(box, { padding: pad, maxZoom: COUNTRY_ZOOM });
    // Never smaller than the starting world view
    map.flyTo({ center: [cx, cy],
                zoom: Math.max(WORLD.zoom, cam?.zoom ?? WORLD.zoom), padding: pad, duration: 900 });
  }, [p.showAllPartners]);   // eslint-disable-line react-hooks/exhaustive-deps
  // Set up the map once, and show it once it is drawn. A map coming back (reuseMaps, or the double mount
  // in development) may have loaded already, so check its state instead of waiting for its load event.
  // Called from onLoad and from the effect below: whichever sees the map first
  const init = (map: MaplibreMap | undefined) => {
    if (!map) return;
    const setup = () => {
      if (map.getContainer().classList.contains("map-set-up")) return;
      map.getContainer().classList.add("map-set-up");
      map.getStyle().layers.forEach(({ id }) => {
        if (!KEEP_LAYERS.has(id)) map.setLayoutProperty(id, "visibility", "none");
        // Borders and coasts at about 3:1 against land (the style's own grey is 1.75:1)
        if (id.startsWith("boundary_country")) map.setPaintProperty(id, "line-color", "rgb(100,100,100)");
      });
      // Credits start folded behind the (i) button; MapLibre opens them until the first drag
      // (on narrow screens it opens them again on resize, so fold them then too)
      const fold = () => map.getContainer().querySelector(".maplibregl-compact")
        ?.classList.remove("maplibregl-compact-show");
      fold();
      map.on("data", fold);                            // it opens them as the credits arrive with the data
      map.once("idle", () => { fold(); map.off("data", fold); map.getContainer().classList.add("credits-ready"); });
      map.on("resize", fold);
      // Opened credits close on a press anywhere else
      document.addEventListener("pointerdown", (e) => {
        const attrib = map.getContainer().querySelector(".maplibregl-compact-show");
        if (attrib && !attrib.contains(e.target as Node)) fold();
      });
    };
    const show = () => { drawn = true; setReady(true); };
    if (map.isStyleLoaded()) setup(); else map.once("load", setup);
    if (map.loaded()) show(); else map.once("idle", show);
  };
  useEffect(() => init(mapRef.current?.getMap()), [mapKey]);
  const [view, setView] = useState<Partial<ViewState>>(WORLD);  // kept for the rebuilt map
  const cpName = useMemo(
    () => Object.fromEntries(p.chokepoints.map((c) => [c.id, c.name])), [p.chokepoints]);

  const hoverPipe = hover?.pipe?.id ?? null;
  const layers = (() => {
    const maxPartner = p.partners ? Math.max(...Object.values(p.partners.volumes), 0.001) : 1;
    const pipeWidth = (f: Feature<Geometry, PipeProps>) => 1 + 3 * Math.sqrt((f.properties.capacity_bpd ?? 0) / 5e6);
    return [
      new GeoJsonLayer<CountryFeature["properties"]>({
        id: "countries",
        data: geo?.countries ?? [],                // Natural Earth 1:110m (public domain)
        filled: true,
        stroked: true,
        getFillColor: (f) => {
          const iso3 = f.properties.iso3;
          if (iso3 === p.selectedCountry) return [255, 255, 255, 40];
          const v = p.partners?.volumes[iso3];
          if (p.partners && v) {          // darker for more; square root so small partners still show
            return [...(p.partners.side === "out" ? OUT_COLOR : IN_COLOR), 40 + 170 * Math.sqrt(v / maxPartner)];
          }
          const s = p.shading?.[iso3];
          if (!s) return [0, 0, 0, 0];
          return [...BEHIND_COLOR, s === "only" ? 170 : 60];
        },
        // A thin full-colour outline on every shaded country, so even the lightest shade is seen (3:1)
        getLineColor: (f) => {
          const iso3 = f.properties.iso3;
          if (iso3 === p.selectedCountry) return [255, 255, 255, 220];
          if (p.partners?.volumes[iso3]) return [...(p.partners.side === "out" ? OUT_COLOR : IN_COLOR), 255];
          if (p.shading?.[iso3]) return [...BEHIND_COLOR, 255];
          return [0, 0, 0, 0];
        },
        lineWidthMinPixels: 1,
        pickable: true,
        autoHighlight: canHover,
        highlightColor: [255, 255, 255, 25],
        onHover: !canHover ? undefined : (i: PickingInfo<CountryFeature>) =>
          setHover(i.object ? { x: i.x, y: i.y, country: i.object.properties.name, iso3: i.object.properties.iso3 } : null),
        onClick: (i: PickingInfo<CountryFeature>) => {
          if (!i.object || tapNear(i.x, i.y)) return;
          const { iso3, name } = i.object.properties;
          // Phones, world trade on: the first tap shows the country's numbers, a second tap opens it
          if (!canHover && p.partners?.world && hover?.iso3 !== iso3) {
            setHover({ x: i.x, y: i.y, country: name, iso3 });
            return;
          }
          setHover(null);
          p.onCountryClick(iso3);
        },
        updateTriggers: { getFillColor: [p.selectedCountry, p.shading, p.partners], getLineColor: [p.selectedCountry, p.shading, p.partners] },
      }),
      new GeoJsonLayer<PipeProps, PathStyleExtensionProps<Feature<Geometry, PipeProps>>>({
        id: "pipelines",
        data: geo?.pipes ?? [],                    // GEM Global Oil Infrastructure Tracker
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
        data: geo?.pipes ?? [],
        visible: p.showPipelines,
        stroked: true,
        filled: false,
        getLineColor: [0, 0, 0, 1],
        getLineWidth: (f) => pipeWidth(f) + HIT_PAD,
        lineWidthUnits: "pixels",
        pickable: true,
        onHover: !canHover ? undefined : (i: PickingInfo<{ properties: PipeProps }>) =>
          setHover(i.object ? { x: i.x, y: i.y, pipe: i.object.properties } : null),
        onClick: (i: PickingInfo<{ properties: PipeProps }>) => {   // touch screens: a tap shows it
          if (i.object) setHover({ x: i.x, y: i.y, pipe: i.object.properties });
        },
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
        autoHighlight: canHover,
        highlightColor: [255, 255, 255, 230],
        onHover: !canHover ? undefined : (i: PickingInfo<Refinery>) => setHover(i.object ? { x: i.x, y: i.y, refinery: i.object } : null),
        onClick: (i: PickingInfo<Refinery>) => { if (i.object) setHover({ x: i.x, y: i.y, refinery: i.object }); },
      }),
      new ScatterplotLayer<Port>({
        id: "ports",
        data: p.ports ?? [],
        visible: p.ports !== null,
        getPosition: (d) => [d.lon, d.lat],
        getRadius: (d) => 1.5 + 0.5 * Math.sqrt(d.exportMt + d.importMt),
        radiusUnits: "pixels",
        getFillColor: (d) => [...PORT_COLOR, d.id === p.selectedPort?.id ? 255 : 110],
        getLineColor: (d) => (d.id === p.selectedPort?.id ? [255, 255, 255, 255] : [24, 24, 27, 255]),
        getLineWidth: (d) => (d.id === p.selectedPort?.id ? 2 : 1),
        onClick: (i: PickingInfo<Port>) => { if (i.object) p.onPortClick(i.object); },
        updateTriggers: { getFillColor: p.selectedPort?.id, getLineColor: p.selectedPort?.id, getLineWidth: p.selectedPort?.id },
        lineWidthUnits: "pixels",
        stroked: true,
        pickable: true,
        autoHighlight: canHover,
        highlightColor: [255, 255, 255, 255],
        onHover: !canHover ? undefined : (i: PickingInfo<Port>) => setHover(i.object ? { x: i.x, y: i.y, port: i.object } : null),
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
        onHover: !canHover ? undefined : (i: PickingInfo<Chokepoint>) =>
          setHover(i.object ? { x: i.x, y: i.y, chokepoint: i.object } : null),
        onClick: (i: PickingInfo<Chokepoint>) => { if (i.object) p.onChokepointClick(i.object.id); },
        updateTriggers: { getLineColor: p.selectedChokepoint, getLineWidth: p.selectedChokepoint },
      }),
    ];
  })();

  return (
    <div className="relative h-full w-full" onMouseLeave={() => setHover(null)}>
      {/* Coming back to the tab the overlay is rebuilt: the box hides until it has drawn, so nothing pops in */}
      <div ref={box} className="absolute inset-0 transition-opacity duration-150">
      <Map
        ref={mapRef}
        key={mapKey}
        reuseMaps
        onLoad={(e) => init(e.target)}
        initialViewState={view}
        onMoveEnd={(e) => setView(e.viewState)}
        mapStyle={STYLE}
        attributionControl={{ compact: true, customAttribution: ATTRIBUTION }}
        style={{ width: "100%", height: "100%", opacity: ready && geo ? 1 : 0, transition: "opacity 300ms" }}
        cursor={hover ? "pointer" : "grab"}
      >
        <NavigationControl position="top-right" showCompass={false} />
        <DeckOverlay onReady={setDeck} onDrawn={() => { if (box.current) Object.assign(box.current.style, { transition: "", opacity: "" }); }}
                     layers={layers} pickingRadius={canHover ? 6 : 14} onClick={(i: PickingInfo) => {
          if (i.layer || tapNear(i.x, i.y)) return;
          setHover(null);
          p.onEmptyClick();                                  // sea: clear the selection and zoom out
          mapRef.current?.flyTo({ center: [WORLD.longitude, WORLD.latitude], zoom: WORLD.zoom, padding: { top: 0, bottom: 0, left: 0, right: 0 }, duration: 900 });
        }} />
      </Map>
      </div>
      {hover && (
        <div
          className="pointer-events-none absolute z-10 w-max max-w-80 rounded-md border border-white/10 bg-zinc-900/95 px-3 py-2 text-xs text-zinc-100 shadow-lg max-md:max-w-[calc(100%-4.5rem)]"
          style={window.innerWidth < MOBILE
            ? { left: 12, top: 60 }                // phones: a fixed spot under the search, clear of the zoom buttons
            : {                                    // open away from the nearest edges
                left: hover.x, top: hover.y,
                transform: `translate(${hover.x > window.innerWidth / 2 ? "calc(-100% - 12px)" : "12px"}, ` +
                           `${hover.y > window.innerHeight / 2 ? "calc(-100% - 12px)" : "12px"})`,
              }}
        >
          {hover.country && <div className="font-medium">{hover.country}</div>}
          {hover.iso3 && p.partners?.volumes[hover.iso3] != null && (
            <div className="text-zinc-300">
              {p.partners.world
                ? `${p.partners.side === "out" ? "Exported" : "Imported"} ${formatVolume(p.partners.volumes[hover.iso3])} of crude in ${p.partners.year}`
                : `${p.partners.side === "out" ? "Bought" : "Sold"} ${formatVolume(p.partners.volumes[hover.iso3])} of crude ${p.partners.side === "out" ? "from" : "to"} ${p.partners.name} in ${p.partners.year}`}
            </div>
          )}
          {hover.iso3 && p.partners?.world && p.partners.trend?.[hover.iso3] && (
            <Sparkline points={p.partners.trend[hover.iso3]} year={p.partners.year}
                       color={p.partners.side === "out" ? OUT_COLOR : IN_COLOR} />
          )}
          {hover.iso3 && p.partners?.world && (p.partners.top?.[hover.iso3]?.length ?? 0) > 0 && (
            <div className="mt-2.5 border-t border-white/10 pt-2 text-zinc-400">
              <div className="mb-0.5 text-dim">{p.partners.side === "out" ? "Top buyers" : "Top suppliers"}, million tonnes</div>
              {p.partners.top![hover.iso3].map((t) => (
                <div key={t.iso3} className="flex justify-between gap-4">
                  <span>{p.names[t.iso3] ?? t.iso3}</span>
                  <span className="tabular-nums">{t.mt >= 10 ? t.mt.toFixed(0) : t.mt.toFixed(1)}</span>
                </div>
              ))}
            </div>
          )}
          {hover.chokepoint && <ChokepointTip c={hover.chokepoint} />}
          {hover.pipe && <PipeTip d={hover.pipe} names={p.names} />}
          {hover.port && <PortTip d={hover.port} year={p.portYear} names={p.names} cpName={cpName} />}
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
        </span>{c.status && c.statusDate && ` (${formatDay(c.statusDate)})`}
      </div>
      {c.trafficRatio != null && (
        <div className="text-zinc-400">
          Tanker traffic: {Math.round(c.trafficRatio * 100)}% of usual
          {c.trafficAsOf && ` (week to ${formatDay(c.trafficAsOf)})`}
        </div>
      )}
      {c.vulnerability != null && (
        <div className="text-zinc-400">
          Vulnerability index: {c.vulnerability.toFixed(2)}
          {c.coverage === "estimated" && " (traffic estimated)"}
        </div>
      )}
      <div className="mt-1 text-dim">Click for details</div>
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
        ? <div className="text-dim">Exact route unknown: dashed line joins its ends</div>
        : d.accuracy === "low" && <div className="text-dim">Route drawn approximately (source: low accuracy)</div>}
      <div className="mt-1 text-dim">Global Energy Monitor, {PIPES_RELEASE}</div>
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
      <div className="mt-1 text-dim">Capacity is an estimate, rated low confidence (Climate TRACE{d.dataYear ? `, ${d.dataYear} data` : ""})</div>
    </>
  );
}

function PortTip({ d, year, names, cpName }: { d: Port; year: number; names: Record<string, string>; cpName: Record<string, string> }) {
  return (
    <>
      <div className="font-medium">{d.name}</div>
      <div className="text-zinc-400">{names[d.iso3] ?? d.iso3}</div>
      <div className="text-zinc-300">
        Full year {year}: tankers loaded {formatVolume(d.exportMt)}, unloaded {formatVolume(d.importMt)}
      </div>
      <div className="text-dim">Crude and oil products together (IMF PortWatch, ship tracking)</div>
      {d.refineries > 0 && <div className="text-zinc-400">Supplies {d.refineries} {d.refineries === 1 ? "refinery" : "refineries"} nearby</div>}
      {d.pipelines.length > 0 && <div className="text-zinc-400">Pipelines: {d.pipelines.slice(0, 3).join(", ")}{d.pipelines.length > 3 && " and more"}</div>}
      {d.chokepoint && <div className="text-zinc-400">Must pass {cpName[d.chokepoint] ?? d.chokepoint} to reach the ocean</div>}
    </>
  );
}

// Bounding box of each country's largest polygon, so France means mainland France, not French Guiana too
type Ring = number[][];
function mainBounds(g: { features: { properties: { iso3: string }; geometry: { type: string; coordinates: unknown } }[] }) {
  const area = (r: Ring) => Math.abs(r.reduce((a, [x1, y1], i) => {
    const [x2, y2] = r[(i + 1) % r.length];
    return a + x1 * y2 - x2 * y1;
  }, 0)) / 2;
  const out: Record<string, [number, number, number, number]> = {};
  for (const f of g.features) {
    const polys = (f.geometry.type === "Polygon" ? [f.geometry.coordinates] : f.geometry.coordinates) as Ring[][];
    const main = polys.reduce((best, poly) => (area(poly[0]) > area(best[0]) ? poly : best), polys[0]);
    if (!main) continue;
    const xs = main[0].map((c) => c[0]), ys = main[0].map((c) => c[1]);
    out[f.properties.iso3] = [Math.min(...xs), Math.min(...ys), Math.max(...xs), Math.max(...ys)];
  }
  return out;
}

// Tiny yearly line for the hover box: hollow dots where the country filed no report that year
function Sparkline({ points, year, color }: {
  points: { year: number; mt: number; unreported: boolean }[]; year: number; color: RGB;
}) {
  const W = 150, H = 30, max = Math.max(...points.map((q) => q.mt), 0.001);
  const x = (i: number) => 3 + (i * (W - 6)) / Math.max(points.length - 1, 1);
  const y = (v: number) => H - 3 - (v / max) * (H - 6);
  const i = points.findIndex((q) => q.year === year);
  const now = points[i], prev = points[i - 1];
  let change: string | null = null;
  if (now && prev && (now.unreported || prev.unreported)) change = "not reported";
  else if (now && prev && prev.mt > 0) {
    const pct = Math.round((100 * (now.mt - prev.mt)) / prev.mt);
    change = `${pct >= 0 ? "+" : "−"}${Math.abs(pct)}% on ${prev.year}`;
  }
  const rgb = `rgb(${color.join(",")})`;
  return (
    <div className="mt-2.5 flex items-end gap-2">
      <svg width={W} height={H} className="overflow-visible">
        <polyline fill="none" stroke={rgb} strokeWidth={1.5}
                  points={points.map((q, k) => `${x(k)},${y(q.mt)}`).join(" ")} />
        {points.map((q, k) => (
          <circle key={q.year} cx={x(k)} cy={y(q.mt)} r={q.year === year ? 2.5 : 1.5}
                  fill={q.unreported ? "#18181b" : rgb} stroke={rgb} strokeWidth={1} />
        ))}
      </svg>
      <div className="text-dim">
        <div>{points[0].year}–{points[points.length - 1].year}</div>
        {change && <div className="text-zinc-300">{change}</div>}
        {points.some((q) => q.unreported) && <div>hollow: not reported</div>}
      </div>
    </div>
  );
}
