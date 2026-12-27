import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { App, type AppProps } from "./App";
import { loadBuiltInReplayFixture } from "./protocol/demoReplayFixture";
import { MonitorThresholds } from "./protocol/monitorConstants";
import "./index.css";

function nonEmptyParam(params: URLSearchParams, key: string): string | undefined {
  const raw = params.get(key);
  return raw !== null && raw.trim().length > 0 ? raw.trim() : undefined;
}

function resolveBootstrapProps(): AppProps {
  const params = new URLSearchParams(window.location.search);
  const readToken = nonEmptyParam(params, "token");
  const controlToken = nonEmptyParam(params, "ctrlToken");
  const baseUrl = params.get("api") ?? "";
  const controlBaseUrl = params.get("ctrlApi") ?? "";
  const controlArmed = params.get("ctrl") === "1" || controlToken !== undefined;
  const commonProps: AppProps = {
    ...(controlToken === undefined
      ? {}
      : { controlConfig: { baseUrl: controlBaseUrl, controlToken } }),
    initialControlTokenValid: controlArmed,
    initialControlTokenRoleMatches: controlArmed,
  };

  if (readToken !== undefined) {
    return {
      ...commonProps,
      liveConfig: {
        baseUrl,
        readToken,
        pageLimit: MonitorThresholds.DefaultPageLimit,
      },
    };
  }
  const replayFixture = loadBuiltInReplayFixture();
  return replayFixture === undefined
    ? commonProps
    : { ...commonProps, initialReplayFixture: replayFixture };
}

const rootEl = document.getElementById("root");
if (rootEl !== null) {
  createRoot(rootEl).render(
    <StrictMode>
      <App {...resolveBootstrapProps()} />
    </StrictMode>
  );
}
