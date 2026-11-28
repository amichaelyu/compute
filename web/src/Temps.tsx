import { type BackendSummary, type JobRow, type Temperature, getBackend, getMetrics } from "./api";
import { usePoll } from "./util";

type Tone = "ok" | "warm" | "hot";
type Reading = { name: string; text: string; tone: Tone; title?: string };
type Source = { key: string; label: string; href: string; readings: Reading[] };

/** Warm and hot from these °C: GPUs start slowing themselves down in the high 80s, CPUs run hotter. */
const LIMITS = { gpu: [80, 88], cpu: [85, 95] } as const;
const tone = (kind: "gpu" | "cpu", c: number): Tone => (c >= LIMITS[kind][1] ? "hot" : c >= LIMITS[kind][0] ? "warm" : "ok");
const worst = (tones: Tone[]): Tone => (tones.includes("hot") ? "hot" : tones.includes("warm") ? "warm" : "ok");

/** At most this many running jobs have their GPU samples read, to keep the poll light. */
const MAX_JOBS = 8;

/** One reading for a machine's GPUs: each one when there are two at most, else the range. */
function gpuReadings(gpus: { index: number; temp_c: number }[]): Reading[] {
  if (gpus.length <= 2) return gpus.map((g) => ({ name: `GPU ${g.index}`, text: `${g.temp_c}\u00a0°C`, tone: tone("gpu", g.temp_c) }));
  const ts = gpus.map((g) => g.temp_c);
  const [lo, hi] = [Math.min(...ts), Math.max(...ts)];
  return [
    {
      name: `${gpus.length} GPUs`,
      text: lo === hi ? `${hi}\u00a0°C` : `${lo}–${hi}\u00a0°C`,
      tone: tone("gpu", hi),
      title: gpus.map((g) => `GPU ${g.index}: ${g.temp_c}\u00a0°C`).join("\n"),
    },
  ];
}

export function hostReadings(t: Temperature): Reading[] {
  const out: Reading[] = [];
  if (t.cpu_c != null) out.push({ name: "CPU", text: `${t.cpu_c}\u00a0°C`, tone: tone("cpu", t.cpu_c) });
  else if (t.cpu_speed_limit_pct != null) {
    const limit = t.cpu_speed_limit_pct;
    out.push({
      name: "CPU",
      text: limit >= 100 ? "full speed" : `throttled to ${limit}%`,
      tone: limit >= 100 ? "ok" : limit >= 80 ? "warm" : "hot",
      title: "macOS doesn't expose CPU temperature; this is how far heat holds the CPU back",
    });
  }
  return [...out, ...gpuReadings(t.gpus)];
}

/** A machine's readings in a row, each coloured by how hot it is. */
export function Readings({ readings }: { readings: Reading[] }) {
  return (
    <>
      {readings.map((r) => (
        <span key={r.name} className={`temp temp-${r.tone}`} title={r.title}>
          {r.name} <b>{r.text}</b>
        </span>
      ))}
    </>
  );
}

/** Local hosts' sensors, then the GPUs of running jobs elsewhere (Slurm nodes, cloud machines),
 * from the runner's latest sample. */
async function loadTemps(hosts: string[], jobs: { id: number; backend: string }[]): Promise<Source[]> {
  const [fromHosts, fromJobs] = await Promise.all([
    Promise.all(
      hosts.map((name) =>
        getBackend(name).then(
          (b) => {
            const t = (b.availability?.temperature ?? null) as Temperature | null;
            return t ? { key: `b:${name}`, label: name, href: "#/backends", readings: hostReadings(t) } : null;
          },
          () => null,
        ),
      ),
    ),
    Promise.all(
      jobs.map((j) =>
        getMetrics(j.id).then(
          (m) => {
            const gpus = (m.latest?.gpus ?? []).flatMap((g) => (g.temp_c != null ? [{ index: g.index, temp_c: g.temp_c }] : []));
            return gpus.length ? { key: `j:${j.id}`, label: `job ${j.id} on ${j.backend}`, href: `#/jobs/${j.id}`, readings: gpuReadings(gpus) } : null;
          },
          () => null,
        ),
      ),
    ),
  ]);
  return [...fromHosts, ...fromJobs].filter((s): s is Source => s !== null && s.readings.length > 0);
}

/** Temperatures at a glance, hottest-first colouring: warm in amber, hot in red. */
export function Temps({ backends, jobs }: { backends: BackendSummary[]; jobs: JobRow[] }) {
  const local = new Set(backends.filter((b) => b.kind === "local").map((b) => b.name));
  const hosts = backends.filter((b) => b.kind === "local" && b.enabled && b.reachable).map((b) => b.name);
  const running = jobs
    .filter((j) => j.state === "running" && j.backend && !local.has(j.backend))
    .slice(0, MAX_JOBS)
    .map((j) => ({ id: j.id, backend: j.backend! }));
  const key = `${hosts.join(",")}|${running.map((j) => j.id).join(",")}`;
  const { data } = usePoll(() => loadTemps(hosts, running), 60_000, [key]);
  if (!backends.length) return null;
  return (
    <section className="strip temps" aria-label="Temperatures" aria-busy={!data}>
      <span className="strip-label">Temperature</span>
      {!data ? (
        <>
          <span className="skel skel-phrase" />
          <span className="skel skel-word" />
        </>
      ) : data.length === 0 ? (
        <span>no sensors on the machines that are on</span>
      ) : (
        data.map((s) => (
          <span key={s.key} className={`temp-src temp-${worst(s.readings.map((r) => r.tone))}`}>
            <a href={s.href}>{s.label}</a>
            <Readings readings={s.readings} />
          </span>
        ))
      )}
    </section>
  );
}
