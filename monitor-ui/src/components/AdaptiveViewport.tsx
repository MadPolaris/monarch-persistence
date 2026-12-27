import { useEffect, useState, type ReactElement, type ReactNode } from "react";
import { MonitorThresholds } from "../protocol/monitorConstants";

export type ViewportScaleMode = "fit" | "native4k";

export interface AdaptiveViewportProps {
  readonly scaleMode: ViewportScaleMode;
  readonly children: ReactNode;
}

function computeFitScale(viewportWidth: number, viewportHeight: number): number {
  const widthRatio = viewportWidth / MonitorThresholds.CanvasWidth4K;
  const heightRatio = viewportHeight / MonitorThresholds.CanvasHeight4K;
  const rawScale = Math.min(widthRatio, heightRatio, MonitorThresholds.MaxViewportScale);
  return Math.max(MonitorThresholds.MinViewportScale, rawScale);
}

/**
 * 4K (3840x2160) adaptive viewport container:
 *   - On native 4K displays, renders 1:1 with zero scaling distortion.
 *   - On 1440p / 1080p viewports in `fit` mode, uniformly scales the 3840x2160 canvas
 *     preserving exact 12-area density and zero clipping.
 */
export function AdaptiveViewport({
  scaleMode,
  children,
}: AdaptiveViewportProps): ReactElement {
  const [viewport, setViewport] = useState<{ readonly w: number; readonly h: number }>(() => ({
    w: window.innerWidth,
    h: window.innerHeight,
  }));

  useEffect(() => {
    const onResize = (): void => {
      setViewport({ w: window.innerWidth, h: window.innerHeight });
    };
    window.addEventListener("resize", onResize);
    return (): void => {
      window.removeEventListener("resize", onResize);
    };
  }, []);

  const scale =
    scaleMode === "native4k" ? 1 : computeFitScale(viewport.w, viewport.h);
  const scaledWidth = Math.round(MonitorThresholds.CanvasWidth4K * scale);
  const scaledHeight = Math.round(MonitorThresholds.CanvasHeight4K * scale);

  return (
    <div
      data-testid="adaptive-viewport-root"
      data-scale-mode={scaleMode}
      data-scale={scale.toFixed(4)}
      className="h-screen w-screen overflow-auto bg-canvas flex items-start"
    >
      <div
        className="mx-auto"
        style={{
          width: `${scaledWidth}px`,
          height: `${scaledHeight}px`,
          position: "relative",
          flexShrink: 0,
        }}
      >
        <div
          data-testid="canvas-4k"
          style={{
            width: `${MonitorThresholds.CanvasWidth4K}px`,
            height: `${MonitorThresholds.CanvasHeight4K}px`,
            transform: `scale(${scale})`,
            transformOrigin: "top left",
          }}
          className="bg-canvas text-text-primary font-mono flex flex-col"
        >
          {children}
        </div>
      </div>
    </div>
  );
}
