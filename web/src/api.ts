// Client for the compute daemon's /v1/ API. In the browser, Cloudflare Access authenticates every
// request; on the tailnet, a pasted API session token (from ~/.config/compute/session) works too.

export type JobState =
  | "waiting"
  | "queued"
  | "staging"
  | "pending"
  | "running"
  | "succeeded"
  | "failed"
  | "cancelled"
  | "timeout"
  | "lost"
  | "dependency_failed";

export const ACTIVE: JobState[] = ["waiting", "queued", "staging", "pending", "running"];
export const PROBLEM: JobState[] = ["failed", "timeout", "lost", "dependency_failed"];

export function isActive(s: JobState) {
  return ACTIVE.includes(s);
}

export interface JobRow {
  id: number;
  array_id: number | null;
  array_index: number | null;
  title: string;
  state: JobState;
  backend: string | null;
  reason: string | null;
  created_at: string;
  started_at: string | null;
  ended_at: string | null;
  estimated_start: string | null;
  estimated_finish: string | null;
  time_s: number;
  exit_code: number | null;
  /** The name of the key that submitted it (its fingerprint if the key is gone). */
  submitted_by: string;
  /** Cloud jobs: the instance's rate and what it cost (so far, while it runs). */
  usd_per_hour?: number;
  cost_usd?: number;
  /** What a staging job is doing now, on cloud backends. */
  stage?: string;
}

export interface Job extends Omit<JobRow, "time_s" | "cost_usd" | "usd_per_hour"> {
  description: string;
  estimated_start_source: string | null;
  resources: { nodes: number; cpus: number; mem_gb: number; gpus: number; gpu_type: string | null; time_s: number; regions?: string[] };
  secrets: string[];
  retries_left: number;
  priority: number;
  after_ok?: (number | { array: number })[];
  after_any?: (number | { array: number })[];
  inputs?: { from_job: number; glob?: string | null; as: string }[];
  datasets?: string[];
  image?: string | null;
  max_cost_usd?: number | null;
  /** Cloud jobs: so far while the instance runs, else the final cost. */
  cost_usd?: number | null;
  /** Cloud jobs: so far plus the rate up to the expected end; the final cost once ended. */
  estimated_cost_usd?: number | null;
  usd_per_hour?: number;
}

export interface BackendSummary {
  name: string;
  kind: "local" | "slurm" | "runpod" | "lambda" | "modal";
  transport: "rex" | "ssh";
  enabled: boolean;
  enabled_until: string | null;
  reachable: boolean;
  hardware: string;
  active_jobs: number;
  paid?: boolean;
  runtimes?: string[];
}

/** A local host's sensors (`availability.temperature`): the hottest CPU sensor on Linux; on
 * macOS, how far thermal throttling holds the CPU (100 = full speed). */
export interface Temperature {
  cpu_c: number | null;
  cpu_speed_limit_pct: number | null;
  gpus: { index: number; temp_c: number }[];
}

export interface BackendDetail extends Omit<BackendSummary, "hardware" | "active_jobs"> {
  last_error: string | null;
  hardware: Record<string, unknown> | null;
  availability: Record<string, unknown> | null;
  restrictions: string[];
  refreshed_at: { hardware: string | null; availability: string | null };
}

export interface LogChunk {
  data: string;
  next_offset: number;
  eof: boolean;
  size?: number;
}

export class ApiError extends Error {
  constructor(
    public status: number,
    public code: string,
    message: string,
    public hint = "",
  ) {
    super(message);
  }
}

const TOKEN_KEY = "compute.token";
export const token = {
  get: () => localStorage.getItem(TOKEN_KEY),
  set: (t: string) => localStorage.setItem(TOKEN_KEY, t.trim()),
  clear: () => localStorage.removeItem(TOKEN_KEY),
};

async function api<T>(path: string, init: RequestInit = {}): Promise<T> {
  const headers = new Headers(init.headers);
  const t = token.get();
  if (t) headers.set("Authorization", `Bearer ${t}`);
  if (init.body) headers.set("Content-Type", "application/json");
  const res = await fetch(path, { ...init, headers, credentials: "same-origin" });
  const body = await res.json().catch(() => null);
  if (!res.ok) {
    const e = body?.error;
    throw new ApiError(res.status, e?.code ?? "http", e?.message ?? `${res.status} ${res.statusText}`, e?.hint ?? "");
  }
  return body as T;
}

export const whoami = () => api<{ identity: string; name?: string; scope: "full" | "guest" | "dashboard" }>("/v1/whoami");

/** A key in allowed_signers: someone who may use the API. */
export interface User {
  name: string;
  fingerprint: string;
  key_type: string;
  comment: string;
  /** Why this key can't sign in (an unsupported option, or outside its validity window). */
  note?: string;
  /** Not a guest: a principal in `owners` (or no owners are set). */
  owner?: boolean;
  access?: UserAccess;
}

/** Caps on one paid backend; null or missing: no cap of that kind. */
export interface SpendLimit {
  usd_per_hour?: number | null;
  usd_per_month?: number | null;
}

/** What the owner set for a key. `backends: null` is the default: owners every backend, guests the free ones. */
export interface KeyPolicy {
  backends: string[] | null;
  limits?: Record<string, SpendLimit>;
  /** Owner keys' secrets shared with this key: its jobs may use them, it can't change them. */
  secrets?: SecretRef[];
}

/** One key's secret: `key` is its owner's fingerprint. */
export interface SecretRef {
  key: string;
  name: string;
}

/** An owner key's secret the owner may share, with that key's name. */
export interface ShareableSecret extends SecretRef {
  key_name: string;
}

export interface UserAccess {
  policy: KeyPolicy;
  /** The backends the key may use now. */
  allowed: string[];
  /** For each paid backend it may use: its caps and this month's spend. */
  limits: Record<
    string,
    {
      usd_per_hour: number | null;
      usd_per_month: number | null;
      in_use_usd_per_hour: number;
      spent_this_month_usd: number;
      committed_this_month_usd: number;
    }
  >;
}

export interface BackendRef {
  name: string;
  paid: boolean;
}

export const listUsers = () => api<{ users: User[]; backends: BackendRef[]; secrets: ShareableSecret[] }>("/v1/users");
export const setUserAccess = (fingerprint: string, policy: KeyPolicy) =>
  api<User>(`/v1/users/access?fingerprint=${encodeURIComponent(fingerprint)}`, {
    method: "PUT",
    body: JSON.stringify(policy),
  });
export const addUser = (name: string, public_key: string) =>
  api<User>("/v1/users", { method: "POST", body: JSON.stringify({ name, public_key }) });
export const removeUser = (fingerprint: string) =>
  api<{ removed: User[]; sessions_ended: number }>(`/v1/users?fingerprint=${encodeURIComponent(fingerprint)}`, {
    method: "DELETE",
  });

export const listJobs = (params: { state?: JobState[]; q?: string; limit?: number; before?: number }) => {
  const sp = new URLSearchParams({ limit: String(params.limit ?? 300) });
  if (params.state?.length) sp.set("state", params.state.join(","));
  if (params.q) sp.set("q", params.q);
  if (params.before !== undefined) sp.set("before", String(params.before));
  return api<{ jobs: JobRow[] }>(`/v1/jobs?${sp}`).then((r) => r.jobs);
};

/** Every job matching `state`, newest first, paging back 1000 at a time. */
export async function listAllJobs(state?: JobState[]): Promise<JobRow[]> {
  const out: JobRow[] = [];
  for (;;) {
    const page = await listJobs({ state, limit: 1000, before: out.at(-1)?.id });
    out.push(...page);
    if (page.length < 1000) return out;
  }
}

/** The newest 300 jobs plus every active one, however old: the dashboard's working set. */
export async function listWorkingJobs(): Promise<JobRow[]> {
  const [recent, active] = await Promise.all([listJobs({ limit: 300 }), listAllJobs(ACTIVE)]);
  const byId = new Map<number, JobRow>();
  for (const j of [...active, ...recent]) byId.set(j.id, j);
  return [...byId.values()].sort((a, b) => b.id - a.id);
}

export const getJob = (id: number) => api<Job>(`/v1/jobs/${id}`);
export const getLogs = (id: number, offset: number, maxBytes = 262144) =>
  api<LogChunk>(`/v1/jobs/${id}/logs?offset=${offset}&max_bytes=${maxBytes}`);

/** The whole log as it stands now, 1 MB per request. `progress` gets the bytes read so far. */
export async function fetchWholeLog(id: number, progress?: (bytes: number) => void): Promise<string[]> {
  const parts: string[] = [];
  for (let offset = 0; ; ) {
    const c = await getLogs(id, offset, 1_048_576);
    parts.push(c.data);
    progress?.(c.next_offset);
    if (!c.data || c.next_offset >= (c.size ?? 0)) return parts;
    offset = c.next_offset;
  }
}
export const cancelJob = (id: number) =>
  api<{ cancelled: number; errors: string[] }>(`/v1/jobs/${id}/cancel`, { method: "POST" });

export const listBackends = () => api<{ backends: BackendSummary[] }>("/v1/backends").then((r) => r.backends);
export const getBackend = (name: string) => api<BackendDetail>(`/v1/backends/${encodeURIComponent(name)}`);
export const enableBackend = (name: string, until?: string) =>
  api<BackendSummary>(`/v1/backends/${encodeURIComponent(name)}/enable`, {
    method: "POST",
    body: JSON.stringify(until ? { until } : {}),
  });
export const disableBackend = (name: string) =>
  api<BackendSummary>(`/v1/backends/${encodeURIComponent(name)}/disable`, { method: "POST" });

export const outputsUrl = (id: number) => `/v1/jobs/${id}/outputs`;

export interface GpuSample {
  index: number;
  util_pct: number | null;
  mem_used_mb: number | null;
  mem_total_mb: number | null;
  power_w: number | null;
  /** Missing from samples written by runners older than temperature support. */
  temp_c?: number | null;
}
export interface Sample {
  t: number;
  cpu_pct: number;
  rss_mb: number;
  gpus: GpuSample[];
  disk_free_gb: number | null;
  host: string;
}
export interface Metrics {
  latest: Sample | null;
  history: Sample[];
  requested: { cpus: number; mem_mb: number; gpus: number };
}
/** Where a dataset version came from; only the Hugging Face kind is read by the dashboard. */
export interface DatasetSource {
  hf?: { repo: string; revision: string; repo_type?: string | null; commit?: string | null };
  [kind: string]: unknown;
}
export interface DatasetDetail {
  name: string;
  versions: { version: string; source: DatasetSource }[];
}
export const getDataset = (name: string) => api<DatasetDetail>(`/v1/datasets/${encodeURIComponent(name)}`);

/** `history`: how many past samples to include, oldest first (none by default). */
export const getMetrics = (id: number, history = 0) =>
  api<Metrics>(`/v1/jobs/${id}/metrics${history ? `?history=${history}` : ""}`);

/** Cloud spend: the hourly limit, what's running against it, and this month's total. */
export interface Budget {
  hourly_usd: number;
  in_use_usd_per_hour: number;
  remaining_usd_per_hour: number;
  spent_this_month_usd: number;
}
export const getBudget = () => api<Budget>("/v1/budget");

/** A job in a Slurm backend's queue; `compute_job` is set when compute submitted it. */
export interface QueuedJob {
  slurm_id: string;
  name: string;
  state: string;
  partition: string;
  start: string | null;
  end: string | null;
  time_limit_s: number | null;
  elapsed_s: number | null;
  gres: string | null;
  cpus: number | null;
  reason: string;
  compute_job: number | null;
}
export const getQueue = (name: string) =>
  api<{ jobs: QueuedJob[] }>(`/v1/backends/${encodeURIComponent(name)}/queue`).then((r) => r.jobs);

/** A GPU coming into stock for a watch (and going again). */
export interface Sighting {
  at: string;
  backend: string;
  gpu_type: string;
  gpus: number;
  usd_per_hour: number;
  region?: string | null;
  gone_at: string | null;
}

/** A GPU watch: polls RunPod/Lambda for a GPU and notifies, holds or deploys when it's in stock. */
export interface Watch {
  id: number;
  title: string;
  state: "watching" | "renting" | "holding" | "done" | "expired" | "cancelled" | "failed";
  action: "notify" | "hold" | "deploy";
  backends: string[];
  want: {
    gpu_type?: string | null;
    gpus: number;
    cpus: number;
    mem_gb: number;
    disk_gb: number;
    regions?: string[];
    max_usd_per_hour?: number | null;
    image?: string | null;
  };
  count: number;
  left: number;
  hold_for_s: number;
  owner: string;
  created_at: string;
  expires_at: string;
  ended_at: string | null;
  in_stock: boolean;
  seen_count: number;
  /** Newest first. */
  sightings: Sighting[];
  renting_on: string | null;
  hold?: {
    backend: string;
    instance: string;
    gpu_type: string;
    gpus: number;
    region: string | null;
    usd_per_hour: number;
    since: string;
    release_at: string;
    reserved_for: number | null;
  };
  jobs: number[];
  job?: { title: string; command: string; max_cost_usd: number | null };
  note: string | null;
}

export const LIVE_WATCH = ["watching", "renting", "holding"];
export const listWatches = (all = false) =>
  api<{ watches: Watch[] }>(`/v1/watches${all ? "?state=all&limit=30" : ""}`).then((r) => r.watches);
export const cancelWatch = (id: number) => api<Watch>(`/v1/watches/${id}/cancel`, { method: "POST" });
