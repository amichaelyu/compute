import { type Job, type Sample, type Temperature, getBackend } from "./api";
import { usePoll } from "./util";

type Tone = "ok" | "warm" | "hot";
type Kind = "gpu" | "cpu";
type Reading = { name: string; text: string; tone: Tone; title?: string };

/** Warm and hot from these °C: GPUs start slowing themselves down in the high 80s, CPUs run hotter. */
const LIMITS = { gpu: [80, 88], cpu: [85, 95] } as const;
const tone = (kind: Kind, c: number): Tone => (c >= LIMITS[kind][1] ? "hot" : c >= LIMITS[kind][0] ? "warm" : "ok");

/** The gauges run from room temperature to past the hot mark. */
const SCALE = [20, 100] as const;
const pos = (c: number) => Math.min(100, Math.max(0, ((c - SCALE[0]) / (SCALE[1] - SCALE[0])) * 100));

/** One reading for a machine's GPUs: each one when there are two at most, else the range. */
function gpuReadings(gpus: { index: number; temp_c: number }[]): Reading[] {
  if (gpus.length <= 2) return gpus.map((g) => ({ name: `GPU ${g.index}`, text: `${g.temp_c} °C`, tone: tone("gpu", g.temp_c) }));
  const ts = gpus.map((g) => g.temp_c);
  const [lo, hi] = [Math.min(...ts), Math.max(...ts)];
  return [
    {
      name: `${gpus.length} GPUs`,
      text: lo === hi ? `${hi} °C` : `${lo}–${hi} °C`,
      tone: tone("gpu", hi),
      title: gpus.map((g) => `GPU ${g.index}: ${g.temp_c} °C`).join("\n"),
    },
  ];
}

/** macOS doesn't expose CPU temperature, only how far heat holds the CPU back. */
const speedLimit = (pct: number): Reading => ({
  name: "CPU",
  text: pct >= 100 ? "full speed" : `throttled to ${pct}%`,
  tone: pct >= 100 ? "ok" : pct >= 80 ? "warm" : "hot",
  title: "macOS doesn't expose CPU temperature; this is how far heat holds the CPU back",
});

export function hostReadings(t: Temperature): Reading[] {
  const out: Reading[] = [];
  if (t.cpu_c != null) out.push({ name: "CPU", text: `${t.cpu_c} °C`, tone: tone("cpu", t.cpu_c) });
  else if (t.cpu_speed_limit_pct != null) out.push(speedLimit(t.cpu_speed_limit_pct));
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

/** A bar from 20 to 100 °C, filled to the reading, with the warm and hot marks drawn on it. */
function Gauge({ kind, c }: { kind: Kind; c: number }) {
  const [warm, hot] = LIMITS[kind];
  return (
    <span
      className={`tgauge temp-${tone(kind, c)}`}
      role="meter"
      aria-valuemin={SCALE[0]}
      aria-valuemax={SCALE[1]}
      aria-valuenow={c}
      aria-valuetext={`${c} °C; warm from ${warm}, hot from ${hot}`}
    >
      <span className="tgauge-fill" style={{ width: `${pos(c)}%` }} />
      <span className="tgauge-mark" style={{ left: `${pos(warm)}%` }} />
      <span className="tgauge-mark tgauge-mark-hot" style={{ left: `${pos(hot)}%` }} />
    </span>
  );
}

/** The temperature over the job's recent samples, scaled to its own range so drift shows. */
function Trend({ values, minutes }: { values: number[]; minutes: number }) {
  if (values.length < 2) return <span className="ttrend" />;
  const lo = Math.min(...values);
  const hi = Math.max(...values);
  const mid = (lo + hi) / 2;
  const span = Math.max(10, hi - lo);
  const y = (v: number) => 18 - ((v - (mid - span / 2)) / span) * 16;
  const pts = values.map((v, i) => `${((i / (values.length - 1)) * 100).toFixed(1)},${y(v).toFixed(1)}`).join(" ");
  return (
    <svg className="ttrend" viewBox="0 0 100 20" preserveAspectRatio="none" role="img" aria-label={`recent range ${lo}–${hi} °C`}>
      <title>{`Last ${minutes} min: ${lo}–${hi} °C`}</title>
      <polyline points={pts} fill="none" stroke="currentColor" strokeWidth="1.5" vectorEffect="non-scaling-stroke" strokeLinejoin="round" />
    </svg>
  );
}

type Row = { name: string; kind: Kind; c: number | null; text: string; tone: Tone; trend: number[]; title?: string };

/** How many past samples the trend lines draw (about ten minutes at the runner's pace). */
export const TREND = 60;

/** The machine's temperatures while a job runs: its GPUs from the job's samples (with their recent
 * trend), and on a local host the CPU from the host's own sensors. */
export function JobTemps({ job, latest, history }: { job: Job; latest: Sample; history: Sample[] }) {
  const { data: host } = usePoll(
    () => (job.backend ? getBackend(job.backend).catch(() => null) : Promise.resolve(null)),
    60_000,
    [job.backend],
  );
  const rows: Row[] = [];
  const t = host?.kind === "local" ? ((host.availability?.temperature ?? null) as Temperature | null) : null;
  if (t?.cpu_c != null) rows.push({ name: "CPU", kind: "cpu", c: t.cpu_c, text: `${t.cpu_c} °C`, tone: tone("cpu", t.cpu_c), trend: [] });
  else if (t?.cpu_speed_limit_pct != null) rows.push({ ...speedLimit(t.cpu_speed_limit_pct), kind: "cpu", c: null, trend: [] });
  const recent = history.slice(-TREND);
  const minutes = Math.max(1, Math.round((latest.t - (recent[0]?.t ?? latest.t)) / 60));
  for (const g of latest.gpus) {
    if (g.temp_c == null) continue;
    const trend = recent.flatMap((s) => {
      const v = s.gpus.find((x) => x.index === g.index)?.temp_c;
      return v != null ? [v] : [];
    });
    rows.push({ name: `GPU ${g.index}`, kind: "gpu", c: g.temp_c, text: `${g.temp_c} °C`, tone: tone("gpu", g.temp_c), trend });
  }
  if (!rows.length) return null;
  return (
    <div>
      <dt>Temperature</dt>
      <dd>
        <ul className="temps">
          {rows.map((r) => (
            <li key={r.name} className={`temp-${r.tone}`} title={r.title}>
              <span className="temps-name">{r.name}</span>
              <b className="temps-value">
                {r.text}
                {r.tone === "hot" && r.c != null && <span className="temps-flag">hot</span>}
              </b>
              {r.c != null ? <Gauge kind={r.kind} c={r.c} /> : <span />}
              <Trend values={r.trend} minutes={minutes} />
            </li>
          ))}
        </ul>
      </dd>
    </div>
  );
}
