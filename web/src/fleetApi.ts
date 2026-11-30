// Client for GET /v1/fleet: live resource use of every running (and staging) job, with totals.
// api.ts keeps its request helper private, so this mirrors it: the same token, the same errors.
import { ApiError, type JobState, token } from "./api";

export interface FleetGpu {
  index: number | null;
  util_pct: number | null;
  mem_used_mb: number | null;
  mem_total_mb: number | null;
  power_w: number | null;
  temp_c: number | null;
}

export interface FleetSample {
  /** Unix seconds. */
  t: number;
  /** Percent of one core, summed over the job's processes. */
  cpu_pct: number;
  rss_mb: number;
  gpus: FleetGpu[];
  disk_free_gb: number | null;
  host: string | null;
  /** The backend didn't answer this time; this is its last sample. */
  stale: boolean;
}

export interface FleetJob {
  id: number;
  title: string;
  state: Extract<JobState, "running" | "staging">;
  stage?: string;
  user: string;
  backend: string;
  backend_kind: string;
  started_at: string | null;
  nodes: number;
  cpus: number;
  mem_mb: number;
  gpus: number;
  gpu_type: string | null;
  peak_tflops_per_gpu: number | null;
  sample: FleetSample | null;
  sample_error?: string;
  cpu_cores_busy: number | null;
  power_w: number | null;
  vram_used_mb: number | null;
  vram_total_mb: number | null;
  /** Σ GPU utilisation × the model's peak: an estimate, not measured FLOPs. */
  est_tflops: number | null;
  usd_per_hour: number | null;
  cost_usd: number | null;
}

export interface FleetTotals {
  jobs: number;
  running: number;
  staging: number;
  cpus_requested: number;
  cpu_cores_busy: number;
  ram_used_mb: number;
  ram_requested_mb: number;
  gpus: number;
  gpus_busy: number;
  vram_used_mb: number;
  vram_total_mb: number;
  power_w: number;
  est_tflops: number;
  peak_tflops: number;
  gpus_unknown_model: number;
  usd_per_hour: number;
  cost_usd: number;
  disk_free_gb: number;
}

export interface Fleet {
  generated_at: string;
  jobs: FleetJob[];
  totals: FleetTotals;
  by_user: (FleetTotals & { name: string })[];
  by_backend: (FleetTotals & { name: string; kind: string })[];
}

export async function getFleet(): Promise<Fleet> {
  const headers = new Headers();
  const t = token.get();
  if (t) headers.set("Authorization", `Bearer ${t}`);
  const res = await fetch("/v1/fleet", { headers, credentials: "same-origin" });
  const body = await res.json().catch(() => null);
  if (!res.ok) {
    const e = body?.error;
    throw new ApiError(res.status, e?.code ?? "http", e?.message ?? `${res.status} ${res.statusText}`, e?.hint ?? "");
  }
  return body as Fleet;
}
