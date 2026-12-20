// Mirrors the JSON in internal/view/view.go, internal/server/server.go and internal/prom/prom.go.

export type Unit = "seconds" | "usd" | "count";

export interface Chart {
  buckets?: boolean;
  // level: per-interval peaks of a level (Instances), which do not add up like amounts do.
  level?: boolean;
  // dims: the labels the chart may be broken down by, the first the default.
  dims?: string[];
  id: string;
  group: string;
  title: string;
  // source: the metric the chart reads, shown under its title.
  source: string;
  unit: Unit;
  stacked: boolean;
  description: string;
  legend: string[];
}

export interface Config {
  selectionGate: string;
  prometheus: boolean;
  charts: Chart[];
  ranges: string[];
}

export interface Series {
  labels: Record<string, string>;
  points: [number, number][];
}

export interface ChartResponse {
  partial?: boolean;
  start: number;
  end: number;
  chart: Chart;
  step: number;
  series: Series[];
}

export interface Breakdown {
  key: string;
  instances: number;
  burnUSDPerHour: number;
  unpriced: number;
  untracked: number;
}

export interface Overview {
  openCostUSDPerHour?: number;
  instances: number;
  byStatus: Record<string, number>;
  burnUSDPerHour: number;
  estimatedUSD: number;
  unpriced: number;
  untracked: number;
  waiting: number;
  providers: number;
  providersReady: number;
  pools: number;
  poolsReady: number;
  byProvider: Breakdown[];
  byAccelerator: Breakdown[];
}

export interface Instance {
  name: string;
  namespace: string;
  pod: string;
  provider: string;
  region: string;
  capacityType: string;
  accelerator: string;
  pool: string;
  // The claim's STATUS word: Provisioning, Allocated or Terminating while live, Reclaimed or Failed once ended.
  status: string;
  instanceID: string;
  // null is unpriced, never free.
  priceUSDPerHour: number | null;
  costTracked: boolean;
  costSource?: "catalog" | "opencost";
  estimatedCostUSD: number;
  created: string;
  allocatedAt?: string;
  costLabels?: Record<string, string>;
}

export interface PoolProvider {
  name: string;
  weight?: number;
  regions?: string[];
}

export interface Pool {
  allocated: number;
  waiting: number;
  name: string;
  providers: PoolProvider[];
  capacityTypes: string[];
  strategy: string;
  ready: string;
  readyReason: string;
  readyMessage: string;
  placed: Record<string, number> | null;
  instances: number;
  burnUSDPerHour: number;
  unpriced: number;
  untracked: number;
}

export interface Offering {
  accelerator: string;
  acceleratorID: string;
  gpuCount: number;
  capacityType: string;
  region: string;
  pricePerHour: number;
  available: boolean;
}

export type AuthState = "ok" | "failing" | "unknown";

export interface Provider {
  name: string;
  registered: boolean;
  nodeName: string;
  nodeReady: boolean;
  auth: AuthState;
  pools: string[];
  instances: number;
  byStatus: Record<string, number>;
  burnUSDPerHour: number;
  unpriced: number;
  untracked: number;
  offerings: Offering[];
}

export interface Cluster {
  name: string;
  provider: string;
  region: string;
  geography: string;
  nodeAutoscaler?: string;
  instances: number;
}

export interface WaitingPod {
  namespace: string;
  name: string;
  pool: string;
  accelerator: string;
  created: string;
}

export interface Snapshot {
  generatedAt: string;
  overview: Overview;
  instances: Instance[];
  pools: Pool[];
  providers: Provider[];
  clusters: Cluster[];
  waiting: WaitingPod[];
}

// ended is a claim whose instance is gone: history, never counted as live.
export const ended = (status: string) => status === "Reclaimed" || status === "Failed";
