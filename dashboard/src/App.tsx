import { useCallback, useEffect, useMemo, useState } from "react";
import {
  CartesianGrid, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis,
} from "recharts";
import { useLive } from "./useLive";
import { METRICS, METRIC_LABEL, type Alert, type HistoryPoint, type Metric } from "./types";

const LIVE_POINTS = 120;

interface LivePoint {
  t: number;
  rate: number;
  value: number | null;
}

function fmtTime(ms: number) {
  return new Date(ms).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
}

function weightedAverage(farms: Record<string, { n: number } & Record<Metric, number>>, metric: Metric) {
  let n = 0;
  let sum = 0;
  for (const f of Object.values(farms)) {
    n += f.n;
    sum += f[metric] * f.n;
  }
  return n ? sum / n : null;
}

export default function App() {
  const [farmId, setFarmId] = useState<string | null>(null);
  const [metric, setMetric] = useState<Metric>("soil_moisture");
  const [series, setSeries] = useState<LivePoint[]>([]);
  const [alerts, setAlerts] = useState<Alert[]>([]);
  const [history, setHistory] = useState<HistoryPoint[]>([]);
  const [farmIds, setFarmIds] = useState<string[]>([]);

  const onAlert = useCallback((a: Alert) => setAlerts((prev) => [a, ...prev].slice(0, 100)), []);
  const { snapshot, state } = useLive(farmId, onAlert);

  // Live series from the 1-second snapshots.
  useEffect(() => {
    if (!snapshot) return;
    const value = weightedAverage(snapshot.farms, metric);
    setSeries((prev) => [...prev, { t: snapshot.ts, rate: snapshot.msgs_per_sec, value }].slice(-LIVE_POINTS));
    if (!farmId) {
      setFarmIds((prev) => {
        const ids = Object.keys(snapshot.farms);
        return ids.length > prev.length ? ids.sort() : prev;
      });
    }
  }, [snapshot]); // eslint-disable-line react-hooks/exhaustive-deps

  useEffect(() => setSeries([]), [farmId, metric]);

  // Recent alerts on load.
  useEffect(() => {
    const q = farmId ? `?farm_id=${farmId}&limit=50` : "?limit=50";
    fetch(`/api/alerts${q}`).then((r) => (r.ok ? r.json() : [])).then(setAlerts).catch(() => {});
  }, [farmId]);

  // Per-minute history from TimescaleDB continuous aggregates.
  useEffect(() => {
    if (!farmId) {
      setHistory([]);
      return;
    }
    const load = () =>
      fetch(`/api/farms/${farmId}/history?minutes=60`)
        .then((r) => (r.ok ? r.json() : { points: [] }))
        .then((d) => setHistory(d.points))
        .catch(() => {});
    load();
    const id = window.setInterval(load, 30_000);
    return () => window.clearInterval(id);
  }, [farmId]);

  const farms = snapshot?.farms ?? {};
  const sensorsReporting = useMemo(() => Object.values(farms).reduce((a, f) => a + f.n, 0), [farms]);
  const historyData = history.map((p) => ({ t: new Date(p.bucket).getTime(), value: p[metric] }));

  return (
    <div className="page">
      <header>
        <h1>FarmStream</h1>
        <span className={`conn ${state}`}>{state === "open" ? "live" : state}</span>
        <div className="controls">
          <select value={farmId ?? ""} onChange={(e) => setFarmId(e.target.value || null)}>
            <option value="">All farms</option>
            {farmIds.map((f) => (
              <option key={f} value={f}>{f}</option>
            ))}
          </select>
          <select value={metric} onChange={(e) => setMetric(e.target.value as Metric)}>
            {METRICS.map((m) => (
              <option key={m} value={m}>{METRIC_LABEL[m]}</option>
            ))}
          </select>
        </div>
      </header>

      <section className="tiles">
        <Tile label="Messages / second" value={snapshot ? Math.round(snapshot.msgs_per_sec).toLocaleString() : "–"} />
        <Tile label="Readings in last second" value={sensorsReporting.toLocaleString()} />
        <Tile label="Processors" value={snapshot ? String(snapshot.processors) : "–"} />
        <Tile label="Alerts shown" value={String(alerts.length)} />
      </section>

      <section className="grid">
        <div className="card wide">
          <h2>{METRIC_LABEL[metric]}, live ({farmId ?? "all farms"})</h2>
          <ResponsiveContainer width="100%" height={260}>
            <LineChart data={series}>
              <CartesianGrid strokeDasharray="3 3" stroke="var(--grid)" />
              <XAxis dataKey="t" tickFormatter={fmtTime} minTickGap={40} stroke="var(--muted)" />
              <YAxis domain={["auto", "auto"]} stroke="var(--muted)" width={50}
                     tickFormatter={(v: number) => v.toFixed(1)} />
              <Tooltip labelFormatter={(v) => fmtTime(Number(v))}
                       formatter={(v: number) => v?.toFixed(2)} />
              <Line type="monotone" dataKey="value" stroke="var(--accent)" dot={false} isAnimationActive={false} />
            </LineChart>
          </ResponsiveContainer>
        </div>

        <div className="card">
          <h2>Throughput (msg/s)</h2>
          <ResponsiveContainer width="100%" height={260}>
            <LineChart data={series}>
              <CartesianGrid strokeDasharray="3 3" stroke="var(--grid)" />
              <XAxis dataKey="t" tickFormatter={fmtTime} minTickGap={40} stroke="var(--muted)" />
              <YAxis stroke="var(--muted)" width={60} />
              <Tooltip labelFormatter={(v) => fmtTime(Number(v))} />
              <Line type="monotone" dataKey="rate" stroke="var(--accent2)" dot={false} isAnimationActive={false} />
            </LineChart>
          </ResponsiveContainer>
        </div>

        {farmId && (
          <div className="card wide">
            <h2>{METRIC_LABEL[metric]}, last 60 minutes (1-minute buckets)</h2>
            <ResponsiveContainer width="100%" height={220}>
              <LineChart data={historyData}>
                <CartesianGrid strokeDasharray="3 3" stroke="var(--grid)" />
                <XAxis dataKey="t" tickFormatter={(v) => new Date(v).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" })}
                       stroke="var(--muted)" />
                <YAxis domain={["auto", "auto"]} stroke="var(--muted)" width={50}
                       tickFormatter={(v: number) => v.toFixed(1)} />
                <Tooltip labelFormatter={(v) => new Date(Number(v)).toLocaleTimeString()}
                         formatter={(v: number) => v?.toFixed(2)} />
                <Line type="monotone" dataKey="value" stroke="var(--accent)" dot={false} />
              </LineChart>
            </ResponsiveContainer>
          </div>
        )}

        <div className="card">
          <h2>Alerts</h2>
          <ul className="alerts">
            {alerts.length === 0 && <li className="muted">No anomalies yet.</li>}
            {alerts.map((a, i) => (
              <li key={`${a.sensor_id}-${a.ts ?? a.time}-${a.metric}-${i}`}>
                <span className="time">{a.ts ? fmtTime(a.ts) : a.time ? fmtTime(Date.parse(a.time)) : ""}</span>
                <b>{a.sensor_id}</b> on {a.farm_id}: {METRIC_LABEL[a.metric] ?? a.metric} {a.value.toFixed(2)}
                <span className="muted"> (mean {a.mean.toFixed(2)}, z {a.zscore.toFixed(1)})</span>
              </li>
            ))}
          </ul>
        </div>

        <div className="card wide">
          <h2>Farms, last second</h2>
          <table>
            <thead>
              <tr>
                <th>Farm</th><th>Readings</th>
                {METRICS.map((m) => <th key={m}>{METRIC_LABEL[m]}</th>)}
              </tr>
            </thead>
            <tbody>
              {Object.entries(farms).map(([id, f]) => (
                <tr key={id} onClick={() => setFarmId(id)} className={id === farmId ? "selected" : ""}>
                  <td>{id}</td><td>{f.n}</td>
                  {METRICS.map((m) => <td key={m}>{f[m].toFixed(2)}</td>)}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>
    </div>
  );
}

function Tile({ label, value }: { label: string; value: string }) {
  return (
    <div className="tile">
      <div className="tile-value">{value}</div>
      <div className="tile-label">{label}</div>
    </div>
  );
}
