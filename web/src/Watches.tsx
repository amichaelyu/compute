// GPU watches (`compute gpu-watch`): the live ones, then the ones that ended most recently.
import { useState } from "react";
import { LIVE_WATCH, type Watch, cancelWatch, listWatches } from "./api";
import { ago, clock, ms, usePoll } from "./util";

const WATCH_STATE: Record<Watch["state"], string> = {
  watching: "watching",
  renting: "renting",
  holding: "holding a machine",
  done: "done",
  expired: "expired",
  cancelled: "cancelled",
  failed: "failed",
};

function watchWant(w: Watch) {
  const parts = [`${w.want.gpus} x ${w.want.gpu_type ?? "any GPU"}`];
  if (w.want.max_usd_per_hour) parts.push(`up to $${w.want.max_usd_per_hour.toFixed(2)}/h`);
  if (w.want.regions?.length) parts.push(`in ${w.want.regions.join(", ")}`);
  parts.push(`on ${w.backends.join(", ")}`);
  return parts.join(" ");
}

function lastSeen(w: Watch) {
  const s = w.sightings[0];
  if (!s) return "Not seen in stock yet.";
  const where = `${s.backend}${s.region ? ` (${s.region})` : ""}`;
  const times = `${w.seen_count} ${w.seen_count === 1 ? "time" : "times"}`;
  const now = s.gone_at ? `gone ${ago(ms(s.gone_at))}` : "still in stock";
  return `Seen ${times}; last ${ago(ms(s.at))}: ${s.gpu_type} x${s.gpus} at $${s.usd_per_hour.toFixed(2)}/h on ${where}, ${now}.`;
}

function WatchCard({ w, onChange }: { w: Watch; onChange: () => void }) {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const live = LIVE_WATCH.includes(w.state);
  const action =
    w.action === "notify"
      ? "tell when in stock"
      : w.action === "hold"
        ? `rent and hold up to ${Math.round(w.hold_for_s / 60)} min`
        : "rent and deploy a job";
  const cancel = () => {
    setBusy(true);
    setError(null);
    cancelWatch(w.id)
      .then(onChange, (e: unknown) => setError(e instanceof Error ? e.message : String(e)))
      .finally(() => setBusy(false));
  };
  return (
    <li className={`watch${live ? "" : " watch-ended"}`}>
      <div className="watch-head">
        <span className={`watch-dot${w.in_stock && live ? " on" : ""}`} title={w.in_stock ? "in stock now" : "not in stock"} />
        <strong>{w.title}</strong>
        <span className={`watch-state watch-${w.state}`}>{WATCH_STATE[w.state]}</span>
        {live && (
          <button className="btn" disabled={busy} onClick={cancel}>
            Cancel
          </button>
        )}
      </div>
      <p className="muted small">
        #{w.id} · {watchWant(w)} · {action}
        {w.action !== "notify" && w.count > 1 && ` · ${w.count - w.left} of ${w.count} rented`} · by {w.owner}
      </p>
      <p className="small">{lastSeen(w)}</p>
      {w.hold && (
        <p className="small">
          Holding {w.hold.instance} ({w.hold.gpu_type} x{w.hold.gpus}) on {w.hold.backend} at ${w.hold.usd_per_hour.toFixed(2)}/h
          since {clock(ms(w.hold.since))}, released at {clock(ms(w.hold.release_at))}
          {w.hold.reserved_for ? `, kept for job ${w.hold.reserved_for}` : " unless a job takes it"}.
        </p>
      )}
      {w.jobs.length > 0 && <p className="small">Jobs on its machines: {w.jobs.map((j) => `#${j}`).join(", ")}</p>}
      {w.note && <p className="muted small">{w.note}</p>}
      {live && <p className="muted small">Watching until {clock(ms(w.expires_at))}</p>}
      {error && <p className="error small">{error}</p>}
    </li>
  );
}

/** Every live watch, then the ended ones the daemon still lists. */
export function Watches() {
  const { data, error, refresh } = usePoll(() => listWatches(true), 10_000, [], "watches");
  if (!data) {
    if (error) return <p className="error">{error.message}</p>;
    return (
      <div className="watches-page" aria-busy="true">
        <section className="backend">
          <header>
            <span className="skel skel-word skel-heading" />
          </header>
          {[0, 1, 2].map((i) => (
            <div key={i} className="watch">
              <span className="skel skel-line" />
              <span className="skel skel-line" />
            </div>
          ))}
        </section>
      </div>
    );
  }
  const live = data.filter((w) => LIVE_WATCH.includes(w.state));
  const ended = data.filter((w) => !LIVE_WATCH.includes(w.state));
  return (
    <div className="watches-page">
      <section className="backend">
        <header>
          <h2>Live</h2>
          <span className="muted">{live.length ? `${live.length} watching` : "none"}</span>
        </header>
        {live.length ? (
          <ul className="watch-list">
            {live.map((w) => (
              <WatchCard key={w.id} w={w} onChange={refresh} />
            ))}
          </ul>
        ) : (
          <p className="muted">
            No GPU is being watched. Start a watch with <code>compute gpu-watch</code>: it tells you when a GPU is in stock on RunPod or
            Lambda, or rents it for your next job.
          </p>
        )}
      </section>
      {ended.length > 0 && (
        <section className="backend">
          <header>
            <h2>Ended</h2>
            <span className="muted">the {ended.length} most recent</span>
          </header>
          <ul className="watch-list">
            {ended.map((w) => (
              <WatchCard key={w.id} w={w} onChange={refresh} />
            ))}
          </ul>
        </section>
      )}
    </div>
  );
}
