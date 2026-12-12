export const METRICS = ["soil_moisture", "temperature", "humidity", "ph"] as const;
export type Metric = (typeof METRICS)[number];

export const METRIC_LABEL: Record<Metric, string> = {
  soil_moisture: "Soil moisture (%)",
  temperature: "Temperature (°C)",
  humidity: "Humidity (%)",
  ph: "Soil pH",
};

export type FarmValues = { n: number } & Record<Metric, number>;

export interface Snapshot {
  type: "snapshot";
  ts: number;
  msgs_per_sec: number;
  processors: number;
  farms: Record<string, FarmValues>;
}

export interface Alert {
  type?: "alert";
  ts?: number;
  time?: string;
  sensor_id: string;
  farm_id: string;
  metric: Metric;
  value: number;
  mean: number;
  std: number;
  zscore: number;
}

export interface HistoryPoint extends Record<Metric, number> {
  bucket: string;
  samples: number;
}
