import { useEffect, useMemo, useRef, useState } from "react";

import type { BuildingFloor } from "../api/client";
import { buildScene, render } from "../utils/buildingModelDraw";

const START = { turn: 30, tilt: 35 };
const wrap = (v: number) => ((v % 360) + 360) % 360;
const clamp = (v: number) => Math.min(90, Math.max(-90, v));
/** A bridge is a thin ribbon when all of it is in sight, so it opens near: this many metres from edge to edge. */
const NEAR_M = 260;

/** The model in 3D: dragging turns it every way, sliders do the same for the
 *  keyboard. Its size on the page stays the same at every angle. */
export default function BuildingModelView({ floors, name, height = "min(28rem, 60vh)" }: {
  floors: BuildingFloor[]; name: string; height?: string;
}) {
  const [view, setView] = useState(START);
  const [size, setSize] = useState({ w: 0, h: 0 });
  const [dragging, setDragging] = useState(false);
  const canvas = useRef<HTMLCanvasElement>(null);
  const from = useRef<{ id: number; x: number; y: number; turn: number; tilt: number } | null>(null);
  const buf = useRef<{ img: ImageData; px: Uint32Array; depth: Float32Array } | null>(null);
  const took = useRef(0);
  const scene = useMemo(() => buildScene(floors), [floors]);
  const bridge = scene.path.length > 1;
  const most = bridge ? Math.max(2, (2 * scene.rXY) / 80) : 1;
  const start = bridge ? Math.min(most, Math.max(1, (2 * scene.rXY) / NEAR_M)) : 1;
  const [zoom, setZoom] = useState(start);
  const [along, setAlong] = useState(0.5);
  useEffect(() => { setZoom(start); setAlong(0.5); }, [start]);

  useEffect(() => {
    const el = canvas.current;
    if (!el) return;
    const see = new ResizeObserver(() => setSize({ w: el.clientWidth, h: el.clientHeight }));
    see.observe(el);
    return () => see.disconnect();
  }, []);

  useEffect(() => {
    const el = canvas.current, ctx = el?.getContext("2d");
    if (!el || !ctx || !size.w || !size.h) return;
    const frame = requestAnimationFrame(() => {
      // Double pixels, for smooth lines; single while dragging on a slow device.
      const q = dragging && took.current > 24 ? 1 : 2;
      const w = size.w * q, h = size.h * q;
      if (el.width !== w || el.height !== h || !buf.current) {
        el.width = w; el.height = h;
        const img = ctx.createImageData(w, h);
        buf.current = { img, px: new Uint32Array(img.data.buffer), depth: new Float32Array(w * h) };
      }
      const t = performance.now(), b = buf.current;
      // whole at no zoom; the nearer, the closer to the chosen place on the bridge
      const at = scene.path[Math.round(along * (scene.path.length - 1))], near = Math.min(1, zoom - 1);
      render(scene, view.turn, view.tilt, w, h, b.px, b.depth, q, false, zoom,
        bridge ? [at[0] * near, at[1] * near, at[2] * near] : undefined);
      ctx.putImageData(b.img, 0, 0);
      if (q === 2) took.current = performance.now() - t;
    });
    return () => cancelAnimationFrame(frame);
  }, [scene, view, size, dragging, bridge, zoom, along]);

  const stop = () => { from.current = null; setDragging(false); };
  const turn = Math.round(view.turn) % 360, tilt = Math.round(view.tilt);
  return (
    <figure style={{ margin: 0 }}>
      <canvas ref={canvas} role="img" aria-label={`מודל תלת-ממדי של ${name}`}
        style={{ width: "100%", height, display: "block", cursor: dragging ? "grabbing" : "grab",
          touchAction: "none", background: "var(--surface-2, var(--surface))", borderRadius: "8px" }}
        onPointerDown={(e) => {
          if (from.current || e.button) return;
          e.currentTarget.setPointerCapture(e.pointerId);
          from.current = { id: e.pointerId, x: e.clientX, y: e.clientY, ...view };
          setDragging(true);
        }}
        onPointerMove={(e) => {
          const f = from.current;
          if (f?.id === e.pointerId)
            setView({ turn: wrap(f.turn + (e.clientX - f.x) * 0.5), tilt: clamp(f.tilt + (e.clientY - f.y) * 0.5) });
        }}
        onPointerUp={stop} onPointerCancel={stop} onLostPointerCapture={stop} />
      <div className="text-sm" style={{ display: "flex", flexWrap: "wrap", gap: "0.4rem 1.2rem", alignItems: "center", marginTop: "0.5rem" }}>
        <label style={{ display: "flex", flex: "1 1 13rem", gap: "0.6rem", alignItems: "center" }}>
          סיבוב
          <input type="range" dir="ltr" min={0} max={359} value={turn} style={{ flex: 1, minWidth: 0 }}
            onChange={(e) => setView({ ...view, turn: Number(e.target.value) })} aria-valuetext={`${turn} מעלות`} />
        </label>
        <label style={{ display: "flex", flex: "1 1 13rem", gap: "0.6rem", alignItems: "center" }}>
          הטיה
          <input type="range" dir="ltr" min={-90} max={90} value={tilt} style={{ flex: 1, minWidth: 0 }}
            onChange={(e) => setView({ ...view, tilt: Number(e.target.value) })}
            aria-valuetext={tilt === 0 ? "מבט מהצד" : `${Math.abs(tilt)} מעלות ${tilt > 0 ? "מלמעלה" : "מלמטה"}`} />
        </label>
        {bridge && <>
          <label style={{ display: "flex", flex: "1 1 13rem", gap: "0.6rem", alignItems: "center" }}>
            לאורך הגשר
            <input type="range" dir="ltr" min={0} max={100} value={Math.round(along * 100)} style={{ flex: 1, minWidth: 0 }}
              onChange={(e) => { setAlong(Number(e.target.value) / 100); if (zoom < 1.5) setZoom(start); }}
              aria-valuetext={`${Math.round(along * 100)} אחוזים מהדרך`} />
          </label>
          <label style={{ display: "flex", flex: "1 1 13rem", gap: "0.6rem", alignItems: "center" }}>
            קירוב
            <input type="range" dir="ltr" min={0} max={100} value={Math.round((100 * Math.log(zoom)) / Math.log(most))} style={{ flex: 1, minWidth: 0 }}
              onChange={(e) => setZoom(most ** (Number(e.target.value) / 100))} aria-valuetext={zoom < 1.05 ? "כל הגשר" : `פי ${zoom.toFixed(1)}`} />
          </label>
          <button type="button" className="btn-secondary" style={{ padding: "0.25rem 0.9rem" }} onClick={() => setZoom(1)}>כל הגשר</button>
        </>}
        <button type="button" className="btn-secondary" style={{ padding: "0.25rem 0.9rem" }}
          onClick={() => { setView(START); setZoom(start); setAlong(0.5); }}>איפוס</button>
      </div>
      <figcaption className="text-sm text-muted">גוררים את המודל לכל כיוון, גם מלמעלה ומלמטה.</figcaption>
    </figure>
  );
}
