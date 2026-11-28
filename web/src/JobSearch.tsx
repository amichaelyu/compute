import { useId, useMemo, useRef, useState } from "react";
import type { BackendSummary, JobRow, JobState } from "./api";
import { ms, who } from "./util";

/** A filter picked from the search box's suggestions. Chips of one kind are alternatives (any
 * of them matches); chips of different kinds all have to match. */
export type Chip =
  | { kind: "backend"; value: string }
  | { kind: "state"; value: JobState }
  | { kind: "user"; value: string }
  /** Jobs active at some point in [from, to): queued, staging or running then. */
  | { kind: "date"; from: number; to: number; label: string };

const STATES: JobState[] = [
  "running",
  "staging",
  "queued",
  "pending",
  "waiting",
  "succeeded",
  "failed",
  "timeout",
  "lost",
  "dependency_failed",
  "cancelled",
];

const KIND_LABEL: Record<Chip["kind"], string> = { backend: "Provider", state: "Status", user: "User", date: "Date" };

const chipKey = (c: Chip) => (c.kind === "date" ? `date:${c.from}-${c.to}` : `${c.kind}:${c.value}`);
const chipText = (c: Chip) =>
  c.kind === "date" ? c.label : c.kind === "user" ? who(c.value) : c.kind === "state" ? c.value.replace("_", " ") : c.value;

/** Whether `job` passes every kind of chip. */
export function chipsMatch(chips: Chip[], j: JobRow, now: number) {
  const of = <K extends Chip["kind"]>(k: K) => chips.filter((c): c is Extract<Chip, { kind: K }> => c.kind === k);
  const backends = of("backend");
  const states = of("state");
  const users = of("user");
  const dates = of("date");
  if (backends.length && !backends.some((c) => c.value === j.backend)) return false;
  if (states.length && !states.some((c) => c.value === j.state)) return false;
  if (users.length && !users.some((c) => c.value === j.submitted_by)) return false;
  if (dates.length) {
    const start = ms(j.started_at ?? j.created_at);
    const end = j.ended_at ? ms(j.ended_at) : now;
    if (!dates.some((c) => start < c.to && end >= c.from)) return false;
  }
  return true;
}

/** How well `text` matches what was typed: 0 starts with it, 1 a word starts with it, 2 contains
 * it, null not at all. */
function score(text: string, q: string): number | null {
  const t = text.toLowerCase();
  if (t.startsWith(q)) return 0;
  if (t.split(/[\s_\-.:@/]+/).some((w) => w.startsWith(q))) return 1;
  return q.length > 1 && t.includes(q) ? 2 : null;
}

const MONTHS = ["january", "february", "march", "april", "may", "june", "july", "august", "september", "october", "november", "december"];
const WEEKDAYS = ["sunday", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday"];

const midnight = (t: number) => {
  const d = new Date(t);
  d.setHours(0, 0, 0, 0);
  return d.getTime();
};
const addDays = (t: number, n: number) => {
  const d = new Date(t);
  d.setDate(d.getDate() + n);
  return d.getTime();
};
type DateChip = Extract<Chip, { kind: "date" }>;
const dayChip = (from: number, label: string): DateChip => ({ kind: "date", from, to: addDays(from, 1), label });
const dayLabel = (t: number, now: number) => {
  const d = new Date(t);
  const year = d.getFullYear() !== new Date(now).getFullYear() ? "numeric" : undefined;
  return d.toLocaleDateString(undefined, { weekday: "short", month: "short", day: "numeric", year });
};
/** The day `month`/`day` (0-based month) in `year`, or the latest one not after today. */
function pastDay(month: number, day: number, year: number | null, now: number): number | null {
  const y = year ?? new Date(now).getFullYear();
  let t = new Date(y, month, day).getTime();
  if (year === null && t > now) t = new Date(y - 1, month, day).getTime();
  const d = new Date(t);
  return d.getMonth() === month && d.getDate() === day ? t : null;
}
const monthChip = (month: number, year: number | null, now: number): Chip => {
  const cur = new Date(now);
  const y = year ?? (month > cur.getMonth() ? cur.getFullYear() - 1 : cur.getFullYear());
  const from = new Date(y, month, 1).getTime();
  const label = new Date(from).toLocaleDateString(undefined, {
    month: "long",
    year: y !== cur.getFullYear() ? "numeric" : undefined,
  });
  return { kind: "date", from, to: new Date(y, month + 1, 1).getTime(), label };
};
const fullYear = (s: string | undefined) => (s === undefined ? null : s.length === 2 ? 2000 + Number(s) : Number(s));

/** Date ranges matching what was typed: "tod", "yesterday", "last 7", "mon", "nov", "nov 27",
 * "27 nov", "11/27", "2026-11-27". */
function dateChips(q: string, now: number): Chip[] {
  const today = midnight(now);
  const out: Chip[] = [];
  const weekStart = addDays(today, -((new Date(today).getDay() + 6) % 7));
  const cur = new Date(now);
  const presets: DateChip[] = [
    dayChip(today, "today"),
    dayChip(addDays(today, -1), "yesterday"),
    { kind: "date", from: weekStart, to: addDays(today, 1), label: "this week" },
    { kind: "date", from: addDays(today, -6), to: addDays(today, 1), label: "last 7 days" },
    { kind: "date", from: addDays(today, -29), to: addDays(today, 1), label: "last 30 days" },
    { kind: "date", from: new Date(cur.getFullYear(), cur.getMonth(), 1).getTime(), to: addDays(today, 1), label: "this month" },
  ];
  for (const p of presets) {
    const s = score(p.label, q);
    if (s !== null && s < 2) out.push(p);
  }

  if (q.length >= 2)
    WEEKDAYS.forEach((name, i) => {
      if (!name.startsWith(q)) return;
      const t = addDays(today, -((new Date(today).getDay() - i + 7) % 7));
      out.push(dayChip(t, dayLabel(t, now)));
    });

  let m: RegExpMatchArray | null;
  const push = (t: number | null) => t !== null && out.push(dayChip(t, dayLabel(t, now)));
  if ((m = q.match(/^(\d{4})-(\d{1,2})-(\d{1,2})$/))) push(pastDay(Number(m[2]) - 1, Number(m[3]), Number(m[1]), now));
  else if ((m = q.match(/^(\d{4})-(\d{1,2})$/)) && Number(m[2]) >= 1 && Number(m[2]) <= 12)
    out.push(monthChip(Number(m[2]) - 1, Number(m[1]), now));
  else if ((m = q.match(/^(\d{1,2})\/(\d{1,2})(?:\/(\d{2}|\d{4}))?$/)))
    push(pastDay(Number(m[1]) - 1, Number(m[2]), fullYear(m[3]), now));
  else if ((m = q.match(/^([a-z]{3,})\.?\s+(\d{1,2})(?:,?\s+(\d{4}))?$/)) || (m = q.match(/^(\d{1,2})\s+([a-z]{3,})\.?(?:\s+(\d{4}))?$/))) {
    const [word, day] = /^\d/.test(m[1]!) ? [m[2]!, m[1]!] : [m[1]!, m[2]!];
    const month = MONTHS.findIndex((n) => n.startsWith(word));
    if (month >= 0) push(pastDay(month, Number(day), fullYear(m[3]), now));
  } else if ((m = q.match(/^([a-z]{2,})(?:\s+(\d{4}))?$/)))
    MONTHS.forEach((name, i) => name.startsWith(m![1]!) && out.push(monthChip(i, fullYear(m![2]), now)));
  return out;
}

type Suggestion = { chip: Chip; hint?: string; rank: number };

function suggest(q: string, now: number, backends: { name: string; kind?: string }[], people: string[]): Suggestion[] {
  const out: Suggestion[] = [];
  for (const b of backends) {
    const s = Math.min(score(b.name, q) ?? 9, b.kind ? (score(b.kind, q) ?? 9) : 9);
    if (s < 9) out.push({ chip: { kind: "backend", value: b.name }, hint: b.kind && b.kind !== b.name ? b.kind : undefined, rank: s });
  }
  for (const st of STATES) {
    const s = score(st.replace("_", " "), q);
    if (s !== null) out.push({ chip: { kind: "state", value: st }, rank: s });
  }
  for (const p of people) {
    const s = Math.min(score(p, q) ?? 9, score(who(p), q) ?? 9);
    if (s < 9) out.push({ chip: { kind: "user", value: p }, rank: s });
  }
  for (const c of dateChips(q, now)) out.push({ chip: c, rank: 1 });
  return out.sort((a, b) => a.rank - b.rank).slice(0, 8);
}

/** The jobs search box: free text searches titles and descriptions, and typing a provider,
 * status, user or date offers it as a filter chip. */
export function JobSearch({
  query,
  setQuery,
  chips,
  setChips,
  onPick,
  backends,
  jobs,
  people,
  now,
}: {
  query: string;
  setQuery: (q: string) => void;
  chips: Chip[];
  setChips: (c: Chip[]) => void;
  onPick?: (c: Chip) => void;
  backends: BackendSummary[];
  jobs: JobRow[];
  people: string[];
  now: number;
}) {
  const [open, setOpen] = useState(false);
  const [active, setActive] = useState(0);
  const input = useRef<HTMLInputElement>(null);
  const listId = useId();
  const q = query.trim().toLowerCase();

  // Configured backends, plus any that only old jobs remember.
  const known = useMemo(() => {
    const list: { name: string; kind?: string }[] = backends.map((b) => ({ name: b.name, kind: b.kind }));
    for (const j of jobs) if (j.backend && !list.some((b) => b.name === j.backend)) list.push({ name: j.backend });
    return list;
  }, [backends, jobs]);
  const taken = new Set(chips.map(chipKey));
  const options = q ? suggest(q, now, known, people).filter((s) => !taken.has(chipKey(s.chip))) : [];
  const showing = open && options.length > 0;
  const current = Math.min(active, options.length - 1);

  const pick = (c: Chip) => {
    setChips([...chips, c]);
    setQuery("");
    setActive(0);
    onPick?.(c);
    input.current?.focus();
  };
  const remove = (c: Chip) => setChips(chips.filter((x) => chipKey(x) !== chipKey(c)));

  const onKeyDown = (e: React.KeyboardEvent<HTMLInputElement>) => {
    if (e.key === "ArrowDown" && options.length) {
      e.preventDefault();
      setOpen(true);
      setActive((current + 1) % options.length);
    } else if (e.key === "ArrowUp" && options.length) {
      e.preventDefault();
      setActive((current - 1 + options.length) % options.length);
    } else if (e.key === "Enter" && showing) {
      e.preventDefault();
      pick(options[current]!.chip);
    } else if (e.key === "Escape" && showing) {
      e.preventDefault();
      setOpen(false);
    } else if (e.key === "Backspace" && !query && chips.length) {
      setChips(chips.slice(0, -1));
    }
  };

  return (
    <div className="search">
      <div className="search-box" onClick={() => input.current?.focus()}>
        {chips.map((c) => (
          <span key={chipKey(c)} className="chip">
            <span className="chip-kind">{KIND_LABEL[c.kind]}</span>
            {chipText(c)}
            <button type="button" aria-label={`Remove filter ${KIND_LABEL[c.kind]} ${chipText(c)}`} onClick={() => remove(c)}>
              ×
            </button>
          </span>
        ))}
        <input
          ref={input}
          type="search"
          role="combobox"
          aria-expanded={showing}
          aria-controls={listId}
          aria-activedescendant={showing ? `${listId}-${current}` : undefined}
          aria-autocomplete="list"
          placeholder={chips.length ? "Add a filter or search" : "Search, or filter by provider, status, user, date"}
          value={query}
          onChange={(e) => {
            setQuery(e.target.value);
            setActive(0);
            setOpen(true);
          }}
          onFocus={() => setOpen(true)}
          onBlur={() => setOpen(false)}
          onKeyDown={onKeyDown}
          aria-label="Search jobs"
        />
      </div>
      {showing && (
        <ul className="suggest" role="listbox" id={listId}>
          {options.map((s, i) => (
            <li
              key={chipKey(s.chip)}
              id={`${listId}-${i}`}
              role="option"
              aria-selected={i === current}
              onMouseDown={(e) => e.preventDefault()}
              onMouseEnter={() => setActive(i)}
              onClick={() => pick(s.chip)}
            >
              <span className="chip-kind">{KIND_LABEL[s.chip.kind]}</span>
              <span>{chipText(s.chip)}</span>
              {s.hint && <span className="muted">{s.hint}</span>}
            </li>
          ))}
        </ul>
      )}
    </div>
  );
}
