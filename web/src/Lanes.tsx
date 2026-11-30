import { useLayoutEffect, useRef, useState } from "react";
import type { BackendSummary, JobRow, QueuedJob } from "./api";
import { ms, when, who } from "./util";

/** "22:00", or "Tue 00:00" where a new day starts ("Tue" alone when hours are narrow). */
function tickLabel(t: number, wide: boolean) {
  const d = new Date(t);
  const hh = `${String(d.getHours()).padStart(2, "0")}:00`;
  if (d.getHours() !== 0) return hh;
  const day = d.toLocaleDateString(undefined, { weekday: "short" });
  return wide ? `${day} ${hh}` : day;
}

// The schedule: one lane per backend with a now line, opening on 2 h ago to 6 h ahead and
// scrolling sideways over the last day and as far ahead as anything is expected to run.
const HOUR = 3600_000;
const BEFORE = 2 * HOUR;
const AFTER = 6 * HOUR;
const HISTORY = 24 * HOUR;
const MAX_AHEAD = 72 * HOUR;
/** Narrowest an hour gets: enough for its label, so phones scroll instead of squeezing. */
const MIN_HOUR_PX = 64;
/** How far the Earlier/Later buttons move the view. */
const STEP = 3 * HOUR;
/** How near (px) the view must sit to its home position to follow now as time passes. */
const HOME_SLOP_PX = 4;
const MAX_ROWS = 5;

type Bar = {
  job: JobRow;
  from: number;
  to: number;
  split?: number; // running jobs: elapsed until here, expected after
  kind: "running" | "waiting" | "done" | "failed";
};

function barFor(j: JobRow, now: number): Bar | null {
  const start = ms(j.started_at);
  const end = ms(j.ended_at);
  const est = ms(j.estimated_start);
  const estEnd = ms(j.estimated_finish);
  const len = j.time_s * 1000;
  switch (j.state) {
    case "running": {
      const from = Number.isFinite(start) ? start : now;
      return { job: j, from, to: Math.max(now + 60_000, from + len), split: now, kind: "running" };
    }
    case "waiting":
    case "queued":
    case "staging":
    case "pending": {
      const from = Number.isFinite(est) ? Math.max(est, now) : now;
      const to = Number.isFinite(estEnd) ? Math.max(estEnd, from + 60_000) : from + len;
      return { job: j, from, to, kind: "waiting" };
    }
    default: {
      if (!Number.isFinite(start) || !Number.isFinite(end)) return null;
      const failed = j.state === "failed" || j.state === "timeout" || j.state === "lost" || j.state === "dependency_failed";
      return { job: j, from: start, to: end, kind: failed ? "failed" : "done" };
    }
  }
}

/** Packs bars into rows so overlapping jobs stack instead of hiding each other. */
function pack<T extends { from: number; to: number }>(bars: T[]): T[][] {
  const rows: T[][] = [];
  const ends: number[] = [];
  for (const b of [...bars].sort((a, c) => a.from - c.from)) {
    const i = ends.findIndex((e) => e <= b.from);
    if (i >= 0) {
      rows[i]!.push(b);
      ends[i] = b.to;
    } else {
      rows.push([b]);
      ends.push(b.to);
    }
  }
  return rows;
}

function laneNote(b: BackendSummary | undefined, bars: Bar[]) {
  if (b && !b.enabled) return "off";
  if (b && !b.reachable) return "can't reach it";
  const running = bars.filter((x) => x.kind === "running").length;
  const waiting = bars.filter((x) => x.kind === "waiting").length;
  if (!running && !waiting) return "idle";
  return [running && `${running} running`, waiting && `${waiting} waiting`].filter(Boolean).join(", ");
}

/** A Slurm job of the user's that compute didn't submit, as a bar: running from its start,
 * pending from its estimated start, for its time limit. */
type Ext = { q: QueuedJob; from: number; to: number; running: boolean };

function extBar(q: QueuedJob, now: number): Ext | null {
  if (q.compute_job !== null) return null;
  const running = q.state === "running";
  const start = ms(q.start);
  const limit = (q.time_limit_s ?? 3600) * 1000;
  const from = running ? (Number.isFinite(start) ? start : now - (q.elapsed_s ?? 0) * 1000) : Number.isFinite(start) ? Math.max(start, now) : now;
  const end = ms(q.end);
  const to = Number.isFinite(end) && end > from ? end : from + limit;
  return { q, from, to, running };
}

/** Width of the schedule's visible track (the lanes minus their name column), kept current. */
function useTrackWidth() {
  const ref = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(0);
  useLayoutEffect(() => {
    const el = ref.current;
    if (!el) return;
    const measure = () => {
      const name = parseFloat(getComputedStyle(el).getPropertyValue("--lane-name")) || 0;
      const rem = parseFloat(getComputedStyle(document.documentElement).fontSize) || 16;
      setWidth(Math.max(0, el.clientWidth - name * rem));
    };
    measure();
    const ro = new ResizeObserver(measure);
    ro.observe(el);
    return () => ro.disconnect();
  }, []);
  return { ref, width };
}

export function Lanes({
  jobs,
  backends,
  queues,
  now,
}: {
  jobs: JobRow[];
  backends: BackendSummary[];
  queues: Record<string, QueuedJob[]>;
  now: number;
}) {
  // Lanes opened to show every row instead of the first MAX_ROWS.
  const [expanded, setExpanded] = useState<Set<string>>(new Set());
  const toggle = (name: string) =>
    setExpanded((s) => {
      const n = new Set(s);
      if (!n.delete(name)) n.add(name);
      return n;
    });

  const { ref: scroller, width: view } = useTrackWidth();
  // The default window fills the visible track; narrow screens keep hours readable and scroll.
  const hourPx = Math.max(MIN_HOUR_PX, view / ((BEFORE + AFTER) / HOUR));
  const bars = jobs.map((j) => barFor(j, now)).filter((b): b is Bar => b !== null);
  const exts = Object.values(queues)
    .flat()
    .map((q) => extBar(q, now))
    .filter((x): x is Ext => x !== null);
  // Hour-aligned, so the track only shifts when the hour turns.
  const start = Math.floor((now - HISTORY) / HOUR) * HOUR;
  const lastEnd = Math.max(now + AFTER, ...bars.filter((b) => b.kind === "running" || b.kind === "waiting").map((b) => b.to), ...exts.map((x) => x.to));
  const end = Math.ceil((Math.min(lastEnd, now + MAX_AHEAD) + HOUR / 2) / HOUR) * HOUR;
  const trackPx = ((end - start) / HOUR) * hourPx;
  const px = (t: number) => ((Math.min(Math.max(t, start), end) - start) / HOUR) * hourPx;
  const nowPx = px(now);

  // The time at the left edge of the visible track, kept across re-renders, resizes and the
  // track's hourly shift. Starts 2 h before now.
  const leftTime = useRef<number | null>(null);
  const [atNow, setAtNow] = useState(true);
  const home = () => now - BEFORE;
  useLayoutEffect(() => {
    const el = scroller.current;
    if (!el || !view) return;
    leftTime.current ??= home();
    el.scrollLeft = ((leftTime.current - start) / HOUR) * hourPx;
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [start, hourPx, view]);
  const onScroll = () => {
    const el = scroller.current;
    if (!el) return;
    leftTime.current = start + (el.scrollLeft / hourPx) * HOUR;
    // Only the home position itself counts. With a wider margin (it was half an hour), the
    // follow below snapped a view the user had scrolled a little way back home on the next
    // tick, and cut off touch and trackpad momentum mid-fling.
    setAtNow(Math.abs(el.scrollLeft - ((home() - start) / HOUR) * hourPx) <= HOME_SLOP_PX);
  };
  const scrollTo = (t: number) => scroller.current?.scrollTo({ left: ((t - start) / HOUR) * hourPx, behavior: "smooth" });
  // Keep following now while the view sits at its home position.
  useLayoutEffect(() => {
    if (atNow && leftTime.current !== null && scroller.current) {
      leftTime.current = home();
      scroller.current.scrollLeft = ((leftTime.current - start) / HOUR) * hourPx;
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [now]);

  const byLane = new Map<string, Bar[]>();
  for (const b of backends) byLane.set(b.name, []);
  for (const bar of bars) {
    if (bar.to < start || bar.from > end) continue;
    const lane = bar.job.backend ?? "not placed yet";
    if (!byLane.has(lane)) byLane.set(lane, []);
    byLane.get(lane)!.push(bar);
  }

  const ticks: number[] = [];
  for (let t = start; t <= end; t += HOUR) ticks.push(t);

  return (
    <section className="lanes" aria-label="Schedule">
      <div className="lanes-scroll" ref={scroller} onScroll={onScroll} tabIndex={0} aria-label="Schedule, scrolls sideways to earlier and later times">
        <div className="lanes-inner" style={{ width: `calc(var(--lane-name) + ${trackPx}px)` }}>
          <div className="lanes-head">
            <div className="lanes-nav">
              <button className="btn btn-small" onClick={() => scrollTo((leftTime.current ?? home()) - STEP)} aria-label="Earlier" title="Earlier">
                ‹
              </button>
              <button className="btn btn-small" onClick={() => scrollTo(home())} disabled={atNow}>
                Now
              </button>
              <button className="btn btn-small" onClick={() => scrollTo((leftTime.current ?? home()) + STEP)} aria-label="Later" title="Later">
                ›
              </button>
            </div>
            <div className="lanes-axis" aria-hidden="true">
              {ticks
                .filter((t) => Math.abs(px(t) - nowPx) > 36)
                .map((t) => (
                  <span
                    key={t}
                    className={`tick${px(t) > trackPx - 24 ? " tick-end" : px(t) < 24 ? " tick-start" : ""}`}
                    style={{ left: `${px(t)}px` }}
                  >
                    {tickLabel(t, hourPx >= 90)}
                  </span>
                ))}
              <span className="lanes-now" style={{ left: `${nowPx}px` }}>
                now
              </span>
            </div>
          </div>
          {[...byLane.entries()].map(([name, laneBars]) => {
            const backend = backends.find((b) => b.name === name);
            const past = laneBars.filter((b) => b.kind === "done" || b.kind === "failed");
            const ext = (queues[name] ?? []).map((q) => extBar(q, now)).filter((x): x is Ext => x !== null && x.to >= start && x.from <= end);
            // Rows of compute's own active jobs, then rows of the user's other Slurm jobs.
            const rows: (Bar | Ext)[][] = [...pack(laneBars.filter((b) => b.kind === "running" || b.kind === "waiting")), ...pack(ext)];
            const open = expanded.has(name);
            const visible = open ? rows : rows.slice(0, MAX_ROWS);
            const hidden = rows.slice(MAX_ROWS).reduce((n, r) => n + r.length, 0);
            // Finished jobs take a thin strip at the top; active bars sit below it.
            const offset = past.length ? 1.1 : 0.25;
            return (
              <div key={name} className={`lane${backend && !backend.enabled ? " lane-off" : ""}`}>
                <div className="lane-name">
                  <a href="#/backends">{name}</a>
                  <span>{laneNote(backend, laneBars)}</span>
                  {ext.length > 0 && <span>{ext.length} of yours outside compute</span>}
                  {(hidden > 0 || open) && rows.length > MAX_ROWS && (
                    <button className="lane-more link" onClick={() => toggle(name)} aria-expanded={open}>
                      {open ? "Show fewer" : `${hidden} more`}
                    </button>
                  )}
                </div>
                <div className="lane-track" style={{ minHeight: `${Math.max(1, visible.length) * 1.75 + offset + 0.25}rem` }}>
                  {ticks.map((t) => (
                    <span key={t} className="gridline" style={{ left: `${px(t)}px` }} />
                  ))}
                  <span className="nowline" style={{ left: `${nowPx}px` }} />
                  {past.map((b) => {
                    const left = px(b.from);
                    return (
                      <a
                        key={b.job.id}
                        href={`#/jobs/${b.job.id}`}
                        className={`bar bar-past bar-${b.kind}`}
                        style={{ left: `${left}px`, width: `${Math.max(0, px(b.to) - left)}px` }}
                        title={`#${b.job.id} ${b.job.title}\nfrom ${who(b.job.submitted_by)}, ${b.job.state}, ${when(b.job, now)}`}
                        aria-label={`job ${b.job.id}, ${b.job.state}`}
                      />
                    );
                  })}
                  {visible.map((row, r) =>
                    row.map((b) => {
                      if ("q" in b) {
                        const x = b;
                        const left = px(x.from);
                        const width = Math.max(8, px(x.to) - left);
                        const gres = x.q.gres ? `, ${x.q.gres.replace("gres/", "")}` : "";
                        return (
                          <span
                            key={`s${x.q.slurm_id}`}
                            className={`bar bar-external${x.running ? " bar-ext-running" : ""}`}
                            style={{ left: `${left}px`, width: `${width}px`, top: `${r * 1.75 + offset}rem` }}
                            title={`Slurm ${x.q.slurm_id} ${x.q.name} (not from compute)\n${x.q.state}${gres}${x.running ? "" : `, ${x.q.reason}`}`}
                          >
                            {width > 40 && <span>{x.q.name}</span>}
                          </span>
                        );
                      }
                      const left = px(b.from);
                      const width = Math.max(8, px(b.to) - left);
                      const elapsed = b.split !== undefined ? ((px(b.split) - left) / width) * 100 : 0;
                      return (
                        <a
                          key={b.job.id}
                          href={`#/jobs/${b.job.id}`}
                          className={`bar bar-${b.kind}`}
                          style={{
                            left: `${left}px`,
                            width: `${width}px`,
                            top: `${r * 1.75 + offset}rem`,
                            ...(b.split !== undefined ? { ["--elapsed" as string]: `${Math.max(0, Math.min(100, elapsed))}%` } : {}),
                          }}
                          title={`#${b.job.id} ${b.job.title}\nfrom ${who(b.job.submitted_by)}, ${b.job.state}, ${when(b.job, now)}`}
                        >
                          {width > 40 && (
                            <span>
                              <span className="id">{b.job.id}</span> {b.job.title}
                            </span>
                          )}
                        </a>
                      );
                    }),
                  )}
                </div>
              </div>
            );
          })}
        </div>
      </div>
    </section>
  );
}
