import { useMemo, useState } from "react";
import { ACTIVE, type BackendSummary, type JobRow, type JobState, PROBLEM, listAllJobs, listJobs } from "./api";
import { type Chip, JobSearch, chipsMatch } from "./JobSearch";
import { State } from "./State";
import { dateClock, ms, usePoll, when, who } from "./util";

type Filter = "active" | "recent" | "problems" | "all";

const FILTERS: { key: Filter; label: string; states: JobState[] | null }[] = [
  { key: "active", label: "Active", states: ACTIVE },
  { key: "recent", label: "Recent", states: null },
  { key: "problems", label: "Problems", states: PROBLEM },
  { key: "all", label: "All", states: null },
];

type Item = { kind: "job"; job: JobRow } | { kind: "array"; id: number; jobs: JobRow[] };

type Sort = "newest" | "status" | "provider";
const SORTS: { key: Sort; label: string }[] = [
  { key: "newest", label: "Newest first" },
  { key: "status", label: "By status" },
  { key: "provider", label: "By provider" },
];
const SORT_KEY = "compute.jobs.sort";

/** Status order: what's happening now, then what's coming, then what went wrong, then the rest. */
const STATE_ORDER: JobState[] = [
  "running",
  "staging",
  "queued",
  "pending",
  "waiting",
  "failed",
  "timeout",
  "lost",
  "dependency_failed",
  "cancelled",
  "succeeded",
];

const itemJobs = (it: Item) => (it.kind === "job" ? [it.job] : it.jobs);
/** An array's state is its most pressing task's: running if any runs, else waiting, failed... */
const arrayState = (jobs: JobRow[]) => STATE_ORDER[Math.min(...jobs.map((j) => STATE_ORDER.indexOf(j.state)))]!;
const stateRank = (it: Item) => STATE_ORDER.indexOf(arrayState(itemJobs(it)));
/** The backend's name; an array spread over several sorts by its first task's. */
const provider = (it: Item) => itemJobs(it).find((j) => j.backend)?.backend ?? null;

/** Sorted copy of `items` (newest first within a status or provider; unplaced jobs last). */
function sortItems(items: Item[], sort: Sort): Item[] {
  if (sort === "newest") return items;
  const by =
    sort === "status"
      ? (a: Item, b: Item) => stateRank(a) - stateRank(b)
      : (a: Item, b: Item) => {
          const [pa, pb] = [provider(a), provider(b)];
          return pa === pb ? 0 : pa === null ? 1 : pb === null ? -1 : pa.localeCompare(pb);
        };
  return [...items].sort(by); // stable: keeps newest first within each group
}

function group(jobs: JobRow[]): Item[] {
  const items: Item[] = [];
  const arrays = new Map<number, JobRow[]>();
  for (const j of jobs) {
    if (j.array_id === null) {
      items.push({ kind: "job", job: j });
      continue;
    }
    let list = arrays.get(j.array_id);
    if (!list) {
      list = [];
      arrays.set(j.array_id, list);
      items.push({ kind: "array", id: j.array_id, jobs: list });
    }
    list.push(j);
  }
  for (const list of arrays.values()) list.sort((a, b) => (a.array_index ?? 0) - (b.array_index ?? 0));
  return items;
}

/** "$3.40", "$3.40 so far" while it runs, or nothing for a free backend. */
export function costText(jobs: JobRow[]) {
  const paid = jobs.filter((j) => j.cost_usd !== undefined);
  if (!paid.length) return "";
  const usd = paid.reduce((n, j) => n + (j.cost_usd ?? 0), 0);
  const open = paid.some((j) => ACTIVE.includes(j.state));
  return `$${usd.toFixed(2)}${open ? " so far" : ""}`;
}

function Row({ j, now, task }: { j: JobRow; now: number; task?: boolean }) {
  const cost = costText([j]);
  const started = ms(j.started_at);
  return (
    <a className={`row${task ? " row-task" : ""}`} href={`#/jobs/${j.id}`}>
      <span className="row-name">
        <span className="row-id">{j.id}</span>
        <span className="row-title">{task ? `Task ${j.array_index}` : j.title}</span>
      </span>
      <State state={j.state} />
      <span className="row-backend">{j.backend ?? "not placed"}</span>
      <span className="row-cost" title={j.usd_per_hour !== undefined ? `$${j.usd_per_hour.toFixed(2)}/h` : undefined}>
        {cost}
      </span>
      <span className="row-who" title="Submitted by">
        {who(j.submitted_by)}
      </span>
      <span className="row-started" title="Started">
        {Number.isFinite(started) ? dateClock(started, now) : ""}
      </span>
      <span className="row-when">
        {when(j, now)}
        {j.exit_code !== null && j.exit_code !== 0 ? `, exit ${j.exit_code}` : ""}
      </span>
    </a>
  );
}

/** When the array's first task started, or nothing before any has. */
function arrayStart(jobs: JobRow[], now: number) {
  const t = Math.min(...jobs.map((j) => ms(j.started_at)).filter(Number.isFinite));
  return Number.isFinite(t) ? dateClock(t, now) : "";
}

function ArrayRows({ id, jobs, now }: { id: number; jobs: JobRow[]; now: number }) {
  const [open, setOpen] = useState(false);
  const counts = new Map<JobState, number>();
  for (const j of jobs) counts.set(j.state, (counts.get(j.state) ?? 0) + 1);
  const summary = [...counts.entries()].map(([s, n]) => `${n} ${s}`).join(", ");
  const backends = [...new Set(jobs.map((j) => j.backend ?? "not placed"))].join(", ");
  const people = [...new Set(jobs.map((j) => who(j.submitted_by)))].join(", ");
  const cost = costText(jobs);
  const first = jobs[0]!;
  return (
    <>
      <button className="row row-array" onClick={() => setOpen(!open)} aria-expanded={open}>
        <span className="row-name">
          <span className="row-id">a{id}</span>
          <span className="row-title">
            {first.title}
            <span className="row-sub">
              {jobs.length} tasks: {summary}
            </span>
          </span>
        </span>
        <State state={arrayState(jobs)} />
        <span className="row-backend">{backends}</span>
        <span className="row-cost">{cost}</span>
        <span className="row-who" title="Submitted by">
          {people}
        </span>
        <span className="row-started" title="First task started">
          {arrayStart(jobs, now)}
        </span>
        <span className="row-when">{open ? "Hide tasks" : "Show tasks"}</span>
      </button>
      {open && jobs.map((j) => <Row key={j.id} j={j} now={now} task />)}
    </>
  );
}

export function JobList({ jobs, backends, now }: { jobs: JobRow[]; backends: BackendSummary[]; now: number }) {
  const [chosen, setChosen] = useState<Filter | null>(null);
  const anyActive = jobs.some((j) => ACTIVE.includes(j.state));
  const filter: Filter = chosen ?? (anyActive || jobs.length === 0 ? "active" : "recent");
  const setFilter = setChosen;
  const [query, setQuery] = useState("");
  const [sort, setSortState] = useState<Sort>(() => {
    const saved = localStorage.getItem(SORT_KEY);
    return SORTS.some((x) => x.key === saved) ? (saved as Sort) : "newest";
  });
  const setSort = (v: Sort) => {
    setSortState(v);
    localStorage.setItem(SORT_KEY, v);
  };
  // Provider, status, user and date filters picked from the search box's suggestions.
  const [chips, setChips] = useState<Chip[]>([]);
  const q = query.trim();
  // Searching asks the daemon, so older jobs beyond the loaded window are found too.
  const search = usePoll(() => (q ? listJobs({ q, limit: 1000 }) : Promise.resolve(null)), 10_000, [q]);
  // Every job ever, loaded only while the All tab is open or a filter chip could reach past the
  // loaded window.
  const needAll = filter === "all" || chips.length > 0;
  const all = usePoll(() => (needAll ? listAllJobs() : Promise.resolve(null)), 30_000, [needAll]);

  const people = useMemo(() => [...new Set([...jobs, ...(all.data ?? [])].map((j) => j.submitted_by))].sort(), [jobs, all.data]);
  const shown = useMemo(() => {
    let list = q && search.data ? search.data : needAll ? (all.data ?? jobs) : jobs;
    if (chips.length) list = list.filter((j) => chipsMatch(chips, j, now));
    const f = FILTERS.find((x) => x.key === filter)!;
    if (f.states) list = list.filter((j) => f.states!.includes(j.state));
    else if (filter === "recent") list = list.slice(0, 100);
    return sortItems(group(list), sort);
  }, [jobs, filter, q, search.data, all.data, needAll, chips, now, sort]);

  const count = (key: Filter, states: JobState[] | null) =>
    key === "all" ? (all.data?.length ?? null) : states ? jobs.filter((j) => states.includes(j.state)).length : null;

  return (
    <section className="jobs">
      <div className="jobs-bar">
        <div className="tabs" role="tablist" aria-label="Which jobs">
          {FILTERS.map((f) => {
            const n = count(f.key, f.states);
            return (
              <button key={f.key} role="tab" aria-selected={filter === f.key} onClick={() => setFilter(f.key)}>
                {f.label}
                {n !== null && <span className="count">{n}</span>}
              </button>
            );
          })}
        </div>
        <select value={sort} onChange={(e) => setSort(e.target.value as Sort)} aria-label="Sort jobs">
          {SORTS.map((x) => (
            <option key={x.key} value={x.key}>
              {x.label}
            </option>
          ))}
        </select>
        <JobSearch
          query={query}
          setQuery={setQuery}
          chips={chips}
          setChips={setChips}
          // A status filter reaches past the tab's own states, so show it across all jobs.
          onPick={(c) => c.kind === "state" && setFilter("all")}
          backends={backends}
          jobs={all.data ?? jobs}
          people={people}
          now={now}
        />
      </div>
      <div className="rows">
        {shown.length === 0 ? (
          <p className="empty">
            {filter === "active"
              ? "Nothing is running or waiting. Agents submit jobs through the compute skill."
              : filter === "problems"
                ? "No failed, timed-out or lost jobs."
                : "No jobs match."}
          </p>
        ) : (
          shown.map((it) =>
            it.kind === "job" ? (
              <Row key={it.job.id} j={it.job} now={now} />
            ) : (
              <ArrayRows key={`a${it.id}`} id={it.id} jobs={it.jobs} now={now} />
            ),
          )
        )}
      </div>
    </section>
  );
}
