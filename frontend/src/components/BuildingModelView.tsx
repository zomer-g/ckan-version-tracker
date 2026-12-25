import { useEffect, useMemo, useRef, useState } from "react";

import type { BuildingFloor } from "../api/client";
import { buildScene, render } from "../utils/buildingModelDraw";

const START = { turn: 30, tilt: 35 };
const wrap = (v: number) => ((v % 360) + 360) % 360;
const clamp = (v: number) => Math.min(90, Math.max(-90, v));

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
      render(scene, view.turn, view.tilt, w, h, b.px, b.depth, q);
      ctx.putImageData(b.img, 0, 0);
      if (q === 2) took.current = performance.now() - t;
    });
    return () => cancelAnimationFrame(frame);
  }, [scene, view, size, dragging]);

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
        <button type="button" className="btn-secondary" style={{ padding: "0.25rem 0.9rem" }}
          onClick={() => setView(START)}>איפוס</button>
      </div>
      <figcaption className="text-sm text-muted">גוררים את המודל לכל כיוון, גם מלמעלה ומלמטה.</figcaption>
    </figure>
  );
}
