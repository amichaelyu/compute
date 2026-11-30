import type { CSSProperties, ReactNode } from "react";
import { useEffect, useMemo, useRef, useState } from "react";
import type { CardState } from "./gpu3d";
import { ApiError } from "./api";
import { type Fleet as FleetData, type FleetGpu, type FleetJob, type FleetTotals, getFleet } from "./fleetApi";
import { Meter } from "./Meter";
import { clock, usePoll, who } from "./util";

// ---------------------------------------------------------------- formatting

const usd = (n: number) => `$${n.toFixed(2)}`;
const gb = (mb: number) => (mb >= 1024 ? `${(mb / 1024).toFixed(mb >= 102_400 ? 0 : 1)} GB` : `${Math.round(mb)} MB`);
/** VRAM used of total, short: "15/48 GB", "2 MB/20 GB", "1.4/8 GB" (decimals under 10 GB). */
const vramPair = (used: number, total: number) => {
  const g = (mb: number) => (mb / 1024).toFixed(mb >= 10_240 ? 0 : 1).replace(/\.0$/, "");
  return used >= 1024 ? `${g(used)}/${g(total)} GB` : `${Math.round(used)} MB/${g(total)} GB`;
};
const watts = (w: number) => (w >= 1000 ? `${(w / 1000).toFixed(2)} kW` : `${Math.round(w)} W`);
const flops = (tf: number) => (tf >= 1000 ? `${(tf / 1000).toFixed(2)} PFLOPS` : `${tf.toFixed(tf >= 100 ? 0 : 1)} TFLOPS`);
const cores = (c: number) => c.toFixed(c >= 10 ? 0 : 1);

/** "NVIDIA GeForce RTX 4090" → "RTX 4090": the part people call it by. */
const shortModel = (m: string | null) =>
  m ? m.replace(/^NVIDIA\s+/i, "").replace(/^GeForce\s+/i, "").replace(/\s+Generation$/i, "") : "GPU";

/** GPUs warm up from 80 °C and slow themselves down in the high 80s (as in the job panel). */
const tempTone = (c: number) => (c >= 88 ? "hot" : c >= 80 ? "warm" : "ok");


const EMPTY: FleetTotals = {
  jobs: 0,
  running: 0,
  staging: 0,
  cpus_requested: 0,
  cpu_cores_busy: 0,
  ram_used_mb: 0,
  ram_requested_mb: 0,
  gpus: 0,
  gpus_busy: 0,
  vram_used_mb: 0,
  vram_total_mb: 0,
  power_w: 0,
  est_tflops: 0,
  peak_tflops: 0,
  gpus_unknown_model: 0,
  usd_per_hour: 0,
  cost_usd: 0,
  disk_free_gb: 0,
};

// ---------------------------------------------------------------- user colours

const HUES = 6;
const hash = (s: string) => [...s].reduce((h, c) => (h * 31 + c.charCodeAt(0)) >>> 0, 7);

/** One colour per user, the same one every visit while there are no more users than colours. */
function userHues(names: string[]): Map<string, number> {
  const out = new Map<string, number>();
  const taken = new Set<number>();
  for (const n of [...new Set(names)].sort()) {
    let h = hash(n) % HUES;
    for (let k = 0; k < HUES && taken.has(h); k++) h = (h + 1) % HUES;
    taken.add(h);
    out.set(n, h);
  }
  return out;
}

const userStyle = (hue: number | undefined) => ({ "--user": `var(--user-${hue ?? 0})` }) as CSSProperties;

function UserName({ name, hue }: { name: string; hue: number | undefined }) {
  return (
    <span className="fleet-user" style={userStyle(hue)}>
      <span className="fleet-dot" aria-hidden="true" />
      {who(name)}
    </span>
  );
}

const jobHref = (id: number) => `#/fleet/jobs/${id}`;

// ---------------------------------------------------------------- GPU boards

/** Segments in the utilisation bar under each card. */
const CHIPS = 8;

/** How the card is cooled, from its model: data-centre parts are passive heatsinks (the
 * server's fans push air through them), workstation cards have one blower at the end, and
 * GeForce cards two open fans. */
type Cooler = "passive" | "blower" | "fans";
function cooler(model: string | null): Cooler {
  const m = (model ?? "").toLowerCase();
  if (/geforce|rtx\s*[2345]0[5-9]0/.test(m)) return "fans";
  if (/rtx|quadro|a[456]000/.test(m)) return "blower";
  return "passive";
}

type Gl = { update: (s: CardState) => void; stop: () => void };

/** Draws the card photoreal in WebGL on `canvas` (three.js, loaded on first use). True where
 * WebGL isn't available (or three.js fails to load): the CSS card is drawn instead then. */
function useGpu3d(canvas: React.RefObject<HTMLCanvasElement | null>, state: CardState): boolean {
  const gl = useRef<Gl | null>(null);
  const latest = useRef(state);
  latest.current = state;
  const [fallback, setFallback] = useState(false);
  useEffect(() => {
    let alive = true;
    import("./gpu3d").then(
      (mod) => {
        if (!alive || !canvas.current) return;
        const color = getComputedStyle(canvas.current).getPropertyValue("--user").trim() || "#7ea2ee";
        const h = mod.mount(canvas.current, { ...latest.current, color });
        if (h) gl.current = h;
        else setFallback(true);
      },
      () => {
        if (alive) setFallback(true);
      },
    );
    return () => {
      alive = false;
      gl.current?.stop();
      gl.current = null;
    };
  }, [canvas, state.kind, state.model]);
  useEffect(() => {
    if (!gl.current || !canvas.current) return;
    const color = getComputedStyle(canvas.current).getPropertyValue("--user").trim() || "#7ea2ee";
    gl.current.update({ ...state, color });
  });
  return fallback;
}

function Fan({ big }: { big?: boolean }) {
  return (
    <span className={`gpu-fan${big ? " gpu-fan-big" : ""}`} aria-hidden="true">
      <span className="gpu-rotor" />
      <span className="gpu-blur" />
      <span className="gpu-hub" />
    </span>
  );
}

/** One GPU, drawn as the card it is: a brushed-metal shroud with its fans (or a passive
 * heatsink whose fins glow with the heat), a bracket, a backplate edge and gold fingers. Its
 * fans or airflow speed up with power, the fins glow with load, and the light strip is in its
 * user's colour. The live numbers sit under it. */
function GpuBoard({ job, gpu, slot, hue }: { job: FleetJob; gpu: FleetGpu | null; slot: number; hue: number | undefined }) {
  const util = gpu?.util_pct ?? null;
  const load = util === null ? 0 : Math.min(1, Math.max(0, util / 100));
  // Fans and airflow follow power when it's known (450 W is a big card flat out), else load.
  const spinLoad = gpu?.power_w != null ? Math.min(1, gpu.power_w / 450) : load;
  const lit = load * CHIPS;
  const staging = job.state === "staging";
  const stale = job.sample?.stale ?? false;
  const kind = cooler(job.gpu_type);
  const style = {
    ...userStyle(hue),
    "--load": load.toFixed(3),
    "--spin": `${(2.6 - 2.45 * spinLoad).toFixed(2)}s`,
    "--flow": `${(3.2 - 2.6 * spinLoad).toFixed(2)}s`,
    "--blur": spinLoad.toFixed(3),
    "--sway-delay": `${-(((job.id * 7 + slot * 13) % 40) / 10)}s`,
    "--sheen-delay": `${-(((job.id * 11 + slot * 5) % 90) / 10)}s`,
  } as CSSProperties;
  const idx = gpu?.index ?? slot;
  const label = [
    `${shortModel(job.gpu_type)} GPU ${idx} of job ${job.id}`,
    staging ? "staging" : util === null ? "no reading yet" : `${util}% busy`,
    gpu?.mem_total_mb ? `${gb(gpu.mem_used_mb ?? 0)} of ${gb(gpu.mem_total_mb)} VRAM` : null,
    gpu?.power_w != null ? `${Math.round(gpu.power_w)} W` : null,
    gpu?.temp_c != null ? `${gpu.temp_c} °C` : null,
  ]
    .filter(Boolean)
    .join(", ");
  const state = staging ? " gpu-staging" : util === null ? " gpu-unread" : load < 0.05 ? " gpu-idle" : "";
  const canvas = useRef<HTMLCanvasElement | null>(null);
  const [hover, setHover] = useState(false);
  const css = useGpu3d(canvas, {
    kind,
    model: shortModel(job.gpu_type),
    load,
    spin: spinLoad,
    color: "",
    ghost: staging,
    idle: util === null || load < 0.05,
    hover,
    phase: (job.id * 7 + slot * 13) % 40,
  });
  return (
    <li className={`gpu gpu-kind-${kind}${state}${stale ? " gpu-stale" : ""}${css ? " gpu-css" : ""}`} style={style}>
      <a
        href={jobHref(job.id)}
        aria-label={label}
        title={label}
        onPointerEnter={() => setHover(true)}
        onPointerLeave={() => setHover(false)}
        onFocus={() => setHover(true)}
        onBlur={() => setHover(false)}
      >
        <canvas ref={canvas} className="gpu-canvas" aria-hidden="true" />
        <span className="gpu-stage" aria-hidden="true">
          <span className="gpu-sway">
            <span className="gpu-body">
              <span className="gpu-card">
                <span className="gpu-bracket" />
                <span className="gpu-shroud">
                  <span className="gpu-led" />
                  {kind === "fans" ? (
                    <span className="gpu-fans">
                      <Fan />
                      <Fan />
                    </span>
                  ) : (
                    <span className="gpu-grille">
                      <span className="gpu-heat" />
                      <span className="gpu-air" />
                    </span>
                  )}
                  {kind === "blower" && <Fan big />}
                  <span className="gpu-badge">{shortModel(job.gpu_type)}</span>
                  <span className="gpu-sheen" />
                </span>
                <span className="gpu-fingers" />
              </span>
              <span className="gpu-edge-top" />
              <span className="gpu-edge-end" />
            </span>
          </span>
        </span>
        <span className="gpu-hud">
          <span className="gpu-hud-top">
            <b className="gpu-util">{staging ? "…" : util === null ? "–" : `${Math.round(util)}%`}</b>
            <span className="gpu-idx">GPU {idx}</span>
          </span>
          <span className="gpu-bar">
            {Array.from({ length: CHIPS }, (_, i) => (
              <span key={i} className="gpu-chip" style={{ "--fill": Math.min(1, Math.max(0, lit - i)).toFixed(2) } as CSSProperties} />
            ))}
          </span>
          <span className="gpu-foot">
            {staging ? (
              <span className="gpu-mem">{job.stage ?? "staging"}</span>
            ) : (
              <>
                <span className="gpu-mem">{gpu?.mem_total_mb ? vramPair(gpu.mem_used_mb ?? 0, gpu.mem_total_mb) : "VRAM –"}</span>
                <span className="gpu-power">
                  {gpu?.power_w != null ? `${Math.round(gpu.power_w)} W` : "– W"}{" "}
                  {gpu?.temp_c != null ? <span className={`gpu-temp gpu-temp-${tempTone(gpu.temp_c)}`}>{gpu.temp_c} °C</span> : "– °C"}
                </span>
              </>
            )}
          </span>
        </span>
      </a>
    </li>
  );
}

/** A job's GPUs, under its title, user and where it runs. */
function GpuGroup({ job, hue }: { job: FleetJob; hue: number | undefined }) {
  const sampled = job.sample?.gpus ?? [];
  const boards: (FleetGpu | null)[] = sampled.length ? sampled : Array.from({ length: job.gpus }, () => null);
  return (
    <section
      className="gpu-group"
      style={{ ...userStyle(hue), "--cards": Math.min(boards.length, 8) } as CSSProperties}
      aria-label={`Job ${job.id}: ${job.title}`}
    >
      <header>
        <a href={jobHref(job.id)} className="gpu-group-title" title={job.title}>
          <span className="muted">{job.id}</span> {job.title}
        </a>
        <span className="gpu-group-meta">
          <UserName name={job.user} hue={hue} />
          <span title={job.sample?.host ? `on ${job.sample.host}` : undefined}>{job.backend}</span>
          <span>
            {boards.length}× {shortModel(job.gpu_type)}
          </span>
          {job.state === "staging" && <span className="state state-waiting">staging</span>}
          {job.sample?.stale && (
            <span className="state state-waiting" title={job.sample_error}>
              last reading {clock(job.sample.t * 1000)}
            </span>
          )}
        </span>
      </header>
      <ul className="gpu-rack">
        {boards.map((g, i) => (
          <GpuBoard key={i} job={job} gpu={g} slot={i} hue={hue} />
        ))}
      </ul>
    </section>
  );
}

function GpuView({ jobs, hues }: { jobs: FleetJob[]; hues: Map<string, number> }) {
  const gpuJobs = jobs.filter((j) => j.gpus > 0 || (j.sample?.gpus.length ?? 0) > 0);
  const cpuOnly = jobs.length - gpuJobs.length;
  return (
    <div className="fleet-gpus">
      {gpuJobs.length ? (
        gpuJobs.map((j) => <GpuGroup key={j.id} job={j} hue={hues.get(j.user)} />)
      ) : (
        <p className="empty">No GPUs in use.</p>
      )}
      {cpuOnly > 0 && (
        <p className="muted small">
          {cpuOnly} {cpuOnly === 1 ? "job runs" : "jobs run"} on CPUs only; see the table.
        </p>
      )}
    </div>
  );
}

// ---------------------------------------------------------------- numbers

/** A big number with its unit set small: "1.24 kW" → 1.24 and kW. */
function Readout({ label, value, note }: { label: string; value: string; note?: ReactNode }) {
  const m = /^(.*?[\d.]+)\s*(.*)$/.exec(value);
  return (
    <div className="readout">
      <dt>{label}</dt>
      <dd>
        <span className="readout-value">
          {m ? m[1] : value}
          {m?.[2] && <small>{m[2]}</small>}
        </span>
        {note && <span className="readout-note">{note}</span>}
      </dd>
    </div>
  );
}

function Totals({ t }: { t: FleetTotals }) {
  const unknown = t.gpus_unknown_model;
  return (
    <section aria-label="Totals" className="fleet-totals">
      <dl className="readouts">
        <Readout label="Power" value={watts(t.power_w)} note={`drawn by ${t.gpus} GPU${t.gpus === 1 ? "" : "s"}`} />
        <Readout
          label="Compute"
          value={t.gpus > unknown ? `≈ ${flops(t.est_tflops)}` : "—"}
          note={
            <>
              estimated: utilisation × peak BF16{t.peak_tflops ? ` (${flops(t.peak_tflops)} flat out)` : ""}
              {unknown > 0 && `; leaves out ${unknown} GPU${unknown === 1 ? "" : "s"} of unknown model`}
            </>
          }
        />
        <Readout label="Cost" value={`${usd(t.usd_per_hour)} /h`} note={`${usd(t.cost_usd)} so far`} />
      </dl>
      <dl className="facts fleet-meters">
        <div>
          <dt>GPUs busy</dt>
          <dd>
            <Meter tone="gpu" used={t.gpus_busy} total={t.gpus} text={`${t.gpus_busy} of ${t.gpus}`} />
          </dd>
        </div>
        <div>
          <dt>VRAM</dt>
          <dd>
            <Meter tone="gpu" used={t.vram_used_mb} total={t.vram_total_mb} text={`${gb(t.vram_used_mb)} of ${gb(t.vram_total_mb)}`} />
          </dd>
        </div>
        <div>
          <dt>CPU</dt>
          <dd>
            <Meter used={t.cpu_cores_busy} total={t.cpus_requested} text={`${cores(t.cpu_cores_busy)} of ${t.cpus_requested} cores`} />
          </dd>
        </div>
        <div>
          <dt>Memory</dt>
          <dd>
            <Meter used={t.ram_used_mb} total={t.ram_requested_mb} text={`${gb(t.ram_used_mb)} of ${gb(t.ram_requested_mb)}`} />
          </dd>
        </div>
        <div>
          <dt>Disk free</dt>
          <dd>{t.disk_free_gb ? `${Math.round(t.disk_free_gb)} GB on the hosts in use` : "–"}</dd>
        </div>
        <div>
          <dt>Jobs</dt>
          <dd>
            {t.running} running{t.staging ? `, ${t.staging} staging` : ""}
          </dd>
        </div>
      </dl>
    </section>
  );
}

function PerUser({ rows, hues, pick }: { rows: FleetData["by_user"]; hues: Map<string, number>; pick: (u: string) => void }) {
  return (
    <section className="fleet-section" aria-labelledby="fleet-users">
      <h3 id="fleet-users">By user</h3>
      <div className="fleet-scroll">
        <table className="fleet-table fleet-users">
          <thead>
            <tr>
              <th>User</th>
              <th>Jobs</th>
              <th>GPUs</th>
              <th>Power</th>
              <th>Compute, est.</th>
              <th>Cost</th>
              <th>So far</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((u) => (
              <tr key={u.name}>
                <td>
                  <button className="link fleet-pick" onClick={() => pick(u.name)} title={`Show only ${who(u.name)}`}>
                    <UserName name={u.name} hue={hues.get(u.name)} />
                  </button>
                </td>
                <td data-label="Jobs">{u.jobs}</td>
                <td data-label="GPUs">{u.gpus}</td>
                <td data-label="Power">{watts(u.power_w)}</td>
                <td data-label="Compute, est.">{u.gpus > u.gpus_unknown_model ? flops(u.est_tflops) : "—"}</td>
                <td data-label="Cost">{usd(u.usd_per_hour)}/h</td>
                <td data-label="So far">{usd(u.cost_usd)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </section>
  );
}

// ---------------------------------------------------------------- view

/** The page's shape while the first reading loads: the readouts, the meters, then a few jobs'
 * GPU cards, each as a card-shaped block with its readout lines. */
function FleetSkeleton() {
  const groups = [3, 1, 1, 2, 1];
  return (
    <div className="fleet" aria-busy="true" aria-label="Loading the fleet">
      <div className="fleet-bar">
        <span className="skel skel-word" />
      </div>
      <div className="fleet-cols">
        <div className="fleet-numbers">
          <section className="fleet-totals">
            <div className="readouts">
              {[0, 1, 2].map((i) => (
                <div key={i} className="readout">
                  <span className="skel skel-word" />
                  <span className="skel fleet-skel-value" />
                </div>
              ))}
            </div>
            <div className="facts fleet-meters">
              {[0, 1, 2, 3, 4, 5].map((i) => (
                <div key={i}>
                  <span className="skel skel-word" />
                  <span className="skel skel-phrase" />
                </div>
              ))}
            </div>
          </section>
        </div>
        <div className="fleet-gpus">
          {groups.map((n, g) => (
            <section key={g} className="gpu-group fleet-skel-group" style={{ "--cards": n } as CSSProperties}>
              <header>
                <span className="skel skel-phrase" />
                <span className="skel skel-word" />
              </header>
              <ul className="gpu-rack">
                {Array.from({ length: n }, (_, i) => (
                  <li key={i} className="gpu">
                    <span className="skel fleet-skel-card" />
                    <span className="skel skel-line" />
                    <span className="skel skel-line" />
                  </li>
                ))}
              </ul>
            </section>
          ))}
        </div>
      </div>
    </div>
  );
}

/** Everything running now: the numbers on top, then each GPU drawn, for the whole fleet or one
 * user. */
export function Fleet() {
  const { data, error } = usePoll(getFleet, 5000, [], "fleet");
  const [user, setUser] = useState<string | null>(null);
  const hues = useMemo(() => userHues((data?.jobs ?? []).map((j) => j.user)), [data]);

  if (!data) {
    if (error)
      return <p className="error">{error instanceof ApiError && error.status === 404 ? "This daemon doesn't serve the fleet view yet; update it." : error.message}</p>;
    return <FleetSkeleton />;
  }

  const users = data.by_user.map((u) => u.name);
  const jobs = user ? data.jobs.filter((j) => j.user === user) : data.jobs;
  const totals = user ? (data.by_user.find((u) => u.name === user) ?? EMPTY) : data.totals;

  return (
    <div className="fleet">
      <div className="fleet-bar">
        <div className="tabs" role="tablist" aria-label="Whose jobs">
          <button role="tab" aria-selected={user === null} onClick={() => setUser(null)}>
            Everyone<span className="count">{data.totals.jobs}</span>
          </button>
          {data.by_user.map((u) => (
            <button key={u.name} role="tab" aria-selected={user === u.name} onClick={() => setUser(u.name)}>
              <UserName name={u.name} hue={hues.get(u.name)} />
              <span className="count">{u.jobs}</span>
            </button>
          ))}
          {user && !users.includes(user) && (
            <button role="tab" aria-selected onClick={() => setUser(null)}>
              {who(user)}
              <span className="count">0</span>
            </button>
          )}
        </div>
        <span className="muted small" aria-live="polite">
          {error ? "Can't reach the daemon; showing the last reading. " : ""}
          Updated {clock(Date.parse(data.generated_at))}
        </span>
      </div>
      {jobs.length === 0 ? (
        <p className="empty">{user ? `${who(user)} has nothing running.` : "Nothing is running. Jobs show up here while they run."}</p>
      ) : (
        <div className="fleet-cols">
          <div className={`fleet-numbers${!user && data.by_user.length > 1 ? " fleet-numbers-split" : ""}`}>
            <Totals t={totals} />
            {!user && data.by_user.length > 1 && <PerUser rows={data.by_user} hues={hues} pick={setUser} />}
          </div>
          <GpuView jobs={jobs} hues={hues} />
        </div>
      )}
    </div>
  );
}
