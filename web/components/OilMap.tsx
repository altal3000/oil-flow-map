"use client";

import { useMemo, useState } from "react";
import Map, { NavigationControl, useControl } from "react-map-gl/maplibre";
import { MapboxOverlay, type MapboxOverlayProps } from "@deck.gl/mapbox";
import { ScatterplotLayer } from "@deck.gl/layers";
import type { PickingInfo } from "@deck.gl/core";
import { setWorkerUrl } from "maplibre-gl";
import "maplibre-gl/dist/maplibre-gl.css";
import type { Chokepoint, Status } from "@/lib/data";

// Bundlers can't resolve MapLibre's worker; serve a copy from /public (postinstall script).
setWorkerUrl("/maplibre/maplibre-gl-worker.mjs");

const STYLE = "https://tiles.openfreemap.org/styles/dark";   // free, no key (OpenStreetMap data)

export const STATUS_COLOR: Record<Status | "unknown", [number, number, number]> = {
  normal:    [74, 222, 128],
  elevated:  [250, 204, 21],
  disrupted: [248, 113, 113],
  unknown:   [148, 163, 184],
};

function DeckOverlay(props: MapboxOverlayProps) {
  const overlay = useControl(() => new MapboxOverlay(props));
  overlay.setProps(props);
  return null;
}

export default function OilMap({ chokepoints }: { chokepoints: Chokepoint[] }) {
  const [hover, setHover] = useState<PickingInfo<Chokepoint> | null>(null);

  const layers = useMemo(() => [
    new ScatterplotLayer<Chokepoint>({
      id: "chokepoints",
      data: chokepoints,
      getPosition: (d) => [d.lon, d.lat],
      getRadius: (d) => 6 + 14 * (d.vulnerability ?? 0),
      radiusUnits: "pixels",
      getFillColor: (d) => [...STATUS_COLOR[d.status ?? "unknown"], 210],
      getLineColor: [255, 255, 255, 180],
      lineWidthMinPixels: 1,
      stroked: true,
      pickable: true,
      onHover: (info) => setHover(info.object ? info : null),
    }),
  ], [chokepoints]);

  return (
    <div className="relative h-full w-full">
      <Map
        initialViewState={{ longitude: 40, latitude: 22, zoom: 1.6 }}
        mapStyle={STYLE}
        attributionControl={{ compact: true }}
        style={{ width: "100%", height: "100%" }}
      >
        <NavigationControl position="top-right" showCompass={false} />
        <DeckOverlay layers={layers} />
      </Map>
      {hover?.object && (
        <div
          className="pointer-events-none absolute z-10 rounded-md border border-white/10 bg-zinc-900/95 px-3 py-2 text-xs text-zinc-100 shadow-lg"
          style={{ left: hover.x + 12, top: hover.y + 12 }}
        >
          <div className="font-medium">{hover.object.name}</div>
          <div className="text-zinc-400">
            Status: <span style={{ color: `rgb(${STATUS_COLOR[hover.object.status ?? "unknown"].join(",")})` }}>
              {hover.object.status ?? "no signal"}
            </span>
          </div>
          {hover.object.trafficRatio != null && (
            <div className="text-zinc-400">
              Tanker traffic: {Math.round(hover.object.trafficRatio * 100)}% of usual
              {hover.object.trafficAsOf && ` (week to ${hover.object.trafficAsOf})`}
            </div>
          )}
          {hover.object.vulnerability != null && (
            <div className="text-zinc-400">
              Vulnerability index: {hover.object.vulnerability.toFixed(2)}
              {hover.object.coverage === "estimated" && " (traffic estimated)"}
            </div>
          )}
        </div>
      )}
    </div>
  );
}
