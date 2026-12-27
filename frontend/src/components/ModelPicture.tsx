import { useEffect, useRef } from "react";

import type { ModelSketch } from "../api/client";
import { buildScene, render, sketchFloors } from "../utils/buildingModelDraw";

/** A still picture of a building model, on a card of the list: from the same side as the
 *  model's own page opens. Drawn when it nears the screen. Its place is kept from the start,
 *  so the list does not jump. The name stands beside it, so it is hidden from screen readers. */
export default function ModelPicture({ sketch }: { sketch: ModelSketch | null }) {
  const canvas = useRef<HTMLCanvasElement>(null);

  useEffect(() => {
    const el = canvas.current;
    if (!el || !sketch) return;
    let drawn = 0;
    const draw = () => {
      const w = Math.round(el.clientWidth * 2), h = Math.round(el.clientHeight * 2), ctx = el.getContext("2d");
      if (!ctx || !w || !h || w === drawn) return;
      drawn = w;
      el.width = w; el.height = h;
      const img = ctx.createImageData(w, h);
      render(buildScene(sketchFloors(sketch)), 30, 35, w, h, new Uint32Array(img.data.buffer), new Float32Array(w * h), 1, true);
      ctx.putImageData(img, 0, 0);
    };
    const size = new ResizeObserver(draw);
    const see = new IntersectionObserver((es) => {
      if (es.some((e) => e.isIntersecting)) { see.disconnect(); size.observe(el); }
    }, { rootMargin: "300px" });
    see.observe(el);
    return () => { see.disconnect(); size.disconnect(); };
  }, [sketch]);

  return <canvas ref={canvas} className="model-picture" aria-hidden="true" />;
}
