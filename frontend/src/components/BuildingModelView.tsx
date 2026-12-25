import { useMemo, useState } from "react";

import type { BuildingFloor } from "../api/client";
import { drawModel } from "../utils/buildingModelDraw";

/** The model's floors drawn in SVG, turned by a slider or by dragging. */
export default function BuildingModelView({ floors, name }: { floors: BuildingFloor[]; name: string }) {
  const [turn, setTurn] = useState(30);
  const [drag, setDrag] = useState<{ x: number; turn: number } | null>(null);
  const { faces, box } = useMemo(() => drawModel(floors, turn), [floors, turn]);
  return (
    <figure style={{ margin: 0 }}>
      <svg viewBox={box.join(" ")} role="img" aria-label={`ציור תלת-ממדי של ${name}`}
        style={{ width: "100%", height: "min(26rem, 60vh)", display: "block", cursor: drag ? "grabbing" : "grab",
          touchAction: "pan-y", background: "var(--surface-2, var(--surface))", borderRadius: "8px" }}
        onPointerDown={(e) => { e.currentTarget.setPointerCapture(e.pointerId); setDrag({ x: e.clientX, turn }); }}
        onPointerMove={(e) => drag && setTurn((((drag.turn + (e.clientX - drag.x) * 0.5) % 360) + 360) % 360)}
        onPointerUp={() => setDrag(null)} onPointerCancel={() => setDrag(null)}>
        {faces.map((f, i) => (
          <path key={i} d={f.d} fill={f.fill} fillRule="evenodd" stroke={f.stroke} strokeWidth={0.6}
            vectorEffect="non-scaling-stroke" strokeLinejoin="round" />
        ))}
      </svg>
      <label className="text-sm" style={{ display: "flex", gap: "0.6rem", alignItems: "center", marginTop: "0.5rem" }}>
        סיבוב
        <input type="range" dir="ltr" min={0} max={359} value={Math.round(turn) % 360} style={{ flex: 1 }}
          onChange={(e) => setTurn(Number(e.target.value))} aria-valuetext={`${Math.round(turn) % 360} מעלות`} />
      </label>
    </figure>
  );
}
