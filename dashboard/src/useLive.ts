import { useEffect, useRef, useState } from "react";
import type { Alert, Snapshot } from "./types";

export type ConnState = "connecting" | "open" | "closed";

/** Subscribes to /ws/live and reconnects with backoff. */
export function useLive(farmId: string | null, onAlert: (a: Alert) => void) {
  const [snapshot, setSnapshot] = useState<Snapshot | null>(null);
  const [state, setState] = useState<ConnState>("connecting");
  const alertRef = useRef(onAlert);
  alertRef.current = onAlert;

  useEffect(() => {
    let ws: WebSocket | null = null;
    let retry = 0;
    let timer: number | undefined;
    let stopped = false;

    const connect = () => {
      const proto = location.protocol === "https:" ? "wss" : "ws";
      const q = farmId ? `?farm_id=${encodeURIComponent(farmId)}` : "";
      ws = new WebSocket(`${proto}://${location.host}/ws/live${q}`);
      setState("connecting");
      ws.onopen = () => {
        retry = 0;
        setState("open");
      };
      ws.onmessage = (ev) => {
        const msg = JSON.parse(ev.data);
        if (msg.type === "snapshot") setSnapshot(msg);
        else if (msg.type === "alert") alertRef.current(msg);
      };
      ws.onclose = () => {
        setState("closed");
        if (stopped) return;
        retry = Math.min(retry + 1, 6);
        timer = window.setTimeout(connect, 500 * 2 ** retry);
      };
    };
    connect();
    return () => {
      stopped = true;
      window.clearTimeout(timer);
      ws?.close();
    };
  }, [farmId]);

  return { snapshot, state };
}
