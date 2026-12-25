// The logic of the page "Backup" without DOM and without the frame: from the records of runs
// (`backup:Run`) and the tenants' highest transaction numbers it works out, per drone and target,
// the state of each tenant and how far it is behind. Pure functions, tested with node --test.

/** One tenant's entry in a record of a run. */
export interface TenantEntry {
  tenant: string;
  name?: string;
  shippedSeq: number;
  completeSeq: number;
  shippedAt?: string;
  redacted?: number;
  purged?: number;
  headSeq?: number;
  headAt?: string;
}

export interface Alert {
  id: string;
  level: string;
  since: string;
  detail?: string;
}

export interface SetEvent {
  kind: string;
  at: string;
  detail?: string;
}

/** A record of a run, as read from the object's part `backup:Run`. */
export interface RunRecord {
  id: string;
  drone: string;
  target: string;
  at: string;
  /** A full record names every tenant of the drone's scope for the target. */
  full: boolean;
  set?: string;
  setStartedAt?: string;
  tenants: TenantEntry[];
  events: SetEvent[];
  alerts: Alert[];
  hints: string[];
}

/** A tenant's highest transaction number and its commit time. */
export interface Head {
  seq: number;
  at: string | null;
  name?: string;
}

/**
 * Where the highest transaction number came from: `kernel` (read now from the kernel), `drone`
 * (as the drone saw it at the start of the run that reported the state), `none` (unknown).
 */
export type HeadSource = "kernel" | "drone" | "none";

/**
 * How far a tenant is behind on a target. `none`: nothing missing (records of runs written after
 * the state do not count). `behind`: `missing` transactions, the oldest of them at least
 * `minAgeMs` and at most `maxAgeMs` old (null where a time is unknown). `unknown`: no highest
 * number to compare with.
 */
export type Backlog =
  | { kind: "none" }
  | { kind: "behind"; missing: number; minAgeMs: number | null; maxAgeMs: number | null }
  | { kind: "unknown" };

export interface TenantRow {
  tenant: string;
  name: string | null;
  entry: TenantEntry;
  /** When the run that reported this state ended. */
  reportedAt: string;
  /** Whether the state was reported for the target's current set. */
  currentSet: boolean;
  head: Head | null;
  headSource: HeadSource;
  backlog: Backlog;
}

export interface TargetRow {
  drone: string;
  target: string;
  last: RunRecord;
  /** Age of the last record; a drone that stands still shows here. */
  lastAgeMs: number;
  /** Whether a full record of this drone and target was among the records read: then every
   *  tenant of its scope has a state. Without one, a quiet tenant may be missing. */
  complete: boolean;
  /** Whether the newest full record is older than STALE_MS: a target that was deleted or whose
   *  drone stopped. Its states are old. */
  stale: boolean;
  tenants: TenantRow[];
}

/** A value of a record as a whole number (the API gives integers as numbers or digit strings). */
function int(v: unknown): number | null {
  if (typeof v === "number" && Number.isFinite(v)) return Math.trunc(v);
  if (typeof v === "string" && /^-?\d+$/.test(v)) return Number(v);
  return null;
}

function str(v: unknown): string | undefined {
  return typeof v === "string" && v !== "" ? v : undefined;
}

function list(v: unknown): Record<string, unknown>[] {
  return Array.isArray(v) ? v.filter((x): x is Record<string, unknown> => !!x && typeof x === "object" && !Array.isArray(x)) : [];
}

/**
 * The record of a run from an object as `GET /v1/objects/{id}` or `POST /v1/objects/batch` gives
 * it (the attributes under `parts[].attributes` of `backup:Run`); null for an object without a
 * readable, well-formed record. Malformed entries inside a record are left out.
 */
export function runOf(object: unknown): RunRecord | null {
  if (!object || typeof object !== "object") return null;
  const o = object as { id?: unknown; parts?: unknown };
  const part = list(o.parts).find((p) => p["type"] === "backup:Run");
  const a = part && part["attributes"] && typeof part["attributes"] === "object" ? (part["attributes"] as Record<string, unknown>) : null;
  const id = str(o.id);
  if (!a || !id) return null;
  const drone = str(a["drone"]);
  const target = str(a["target"]);
  const at = str(a["at"]);
  if (!drone || !target || !at || Number.isNaN(Date.parse(at))) return null;
  const tenants: TenantEntry[] = [];
  for (const t of list(a["tenants"])) {
    const tenant = str(t["tenant"]);
    const shippedSeq = int(t["shippedSeq"]);
    const completeSeq = int(t["completeSeq"]);
    if (!tenant || shippedSeq === null || completeSeq === null) continue;
    const e: TenantEntry = { tenant, shippedSeq, completeSeq };
    const name = str(t["name"]);
    if (name) e.name = name;
    const shippedAt = str(t["shippedAt"]);
    if (shippedAt) e.shippedAt = shippedAt;
    const headAt = str(t["headAt"]);
    if (headAt) e.headAt = headAt;
    for (const k of ["redacted", "purged", "headSeq"] as const) {
      const n = int(t[k]);
      if (n !== null) e[k] = n;
    }
    tenants.push(e);
  }
  const alerts: Alert[] = [];
  for (const x of list(a["alerts"])) {
    const aid = str(x["id"]);
    const level = str(x["level"]);
    const since = str(x["since"]);
    if (!aid || !level || !since) continue;
    const al: Alert = { id: aid, level, since };
    const detail = str(x["detail"]);
    if (detail) al.detail = detail;
    alerts.push(al);
  }
  const events: SetEvent[] = [];
  for (const x of list(a["events"])) {
    const kind = str(x["kind"]);
    const eat = str(x["at"]);
    if (!kind || !eat) continue;
    const ev: SetEvent = { kind, at: eat };
    const detail = str(x["detail"]);
    if (detail) ev.detail = detail;
    events.push(ev);
  }
  const hints = Array.isArray(a["hints"]) ? a["hints"].filter((h): h is string => typeof h === "string") : [];
  const r: RunRecord = { id, drone, target, at, full: a["full"] === true, tenants, events, alerts, hints };
  const set = str(a["set"]);
  if (set) r.set = set;
  const setStartedAt = str(a["setStartedAt"]);
  if (setStartedAt) r.setStartedAt = setStartedAt;
  return r;
}

/** Milliseconds from `iso` to `now`, null for a missing or unreadable time. Never negative. */
export function ageMs(iso: string | null | undefined, now: number): number | null {
  if (!iso) return null;
  const t = Date.parse(iso);
  return Number.isNaN(t) ? null : Math.max(0, now - t);
}

/** Newest first; ties by id, so the order is stable. */
function newestFirst(a: RunRecord, b: RunRecord): number {
  const d = Date.parse(b.at) - Date.parse(a.at);
  return d !== 0 ? d : a.id < b.id ? -1 : a.id > b.id ? 1 : 0;
}

/**
 * The backlog of one tenant on one target.
 *
 * `ownRecords`: the number of records of runs written in that tenant after the run that reported
 * the state, that run included (only the operator tenant holds records). They are the drone's own
 * writes after its state and no backlog: when the gap is not larger than their number, nothing is
 * counted as missing. Only applied to heads read from the kernel; a head the drone reported was
 * read before its own record was written.
 *
 * This is an approximation: in the operator tenant other transactions of the backup itself
 * (attaching or detaching a task on a target, deleting old records, a record written in more than
 * one transaction) are not subtracted, so `missing` is an upper bound there and the page says
 * "up to". The ages are bounds in any case: the oldest missing change is at least as old as the
 * newest change and at most as old as the change at the state.
 */
export function backlogOf(entry: TenantEntry, head: Head | null, source: HeadSource, ownRecords: number, now: number): Backlog {
  if (!head || source === "none") return { kind: "unknown" };
  const missing = head.seq - entry.completeSeq;
  if (missing <= 0) return { kind: "none" };
  if (source === "kernel" && missing <= ownRecords) return { kind: "none" };
  // the oldest missing transaction is younger than the one at the state and not younger than
  // the newest one: at least as old as lastSeqAt, at most as old as the state's transaction
  return { kind: "behind", missing, minAgeMs: ageMs(head.at, now), maxAgeMs: ageMs(entry.shippedAt, now) };
}

/**
 * The rows of the page: one per drone and target, from the newest record of each, with the state
 * of every tenant taken from the newest record of that drone and target that names the tenant.
 *
 * `heads`: the tenants' highest numbers read from the kernel, or null when the page may not read
 * them (then the numbers the drone reported are used). `homeTenant`: the tenant the page runs in,
 * where the records lie.
 */
export function targetRows(runs: RunRecord[], heads: Map<string, Head> | null, homeTenant: string | null, now: number): TargetRow[] {
  const sorted = [...runs].sort(newestFirst);
  const groups = new Map<string, RunRecord[]>();
  for (const r of sorted) {
    const key = JSON.stringify([r.drone, r.target]);
    const g = groups.get(key);
    if (g) g.push(r);
    else groups.set(key, [r]);
  }
  const rows: TargetRow[] = [];
  for (const all of groups.values()) {
    const last = all[0]!;
    // nothing older than the newest full record is needed: it names every tenant
    const fullAt = all.findIndex((r) => r.full);
    const g = fullAt >= 0 ? all.slice(0, fullAt + 1) : all;
    const seen = new Map<string, TenantRow>();
    for (const r of g) {
      for (const e of r.tenants) {
        if (seen.has(e.tenant)) continue;
        let head: Head | null = null;
        let source: HeadSource = "none";
        const fromKernel = heads?.get(e.tenant);
        if (fromKernel) {
          head = fromKernel;
          source = "kernel";
        } else if (heads === null && e.headSeq !== undefined) {
          head = { seq: e.headSeq, at: e.headAt ?? null };
          source = "drone";
        }
        const own = e.tenant === homeTenant ? sorted.filter((x) => Date.parse(x.at) >= Date.parse(r.at)).length : 0;
        seen.set(e.tenant, {
          tenant: e.tenant,
          name: e.name ?? fromKernel?.name ?? null,
          entry: e,
          reportedAt: r.at,
          currentSet: r.set === last.set,
          head,
          headSource: source,
          backlog: backlogOf(e, head, source, own, now),
        });
      }
    }
    const tenants = [...seen.values()].sort((a, b) => (a.name ?? a.tenant).localeCompare(b.name ?? b.tenant));
    rows.push({
      drone: last.drone,
      target: last.target,
      last,
      lastAgeMs: ageMs(last.at, now) ?? 0,
      complete: fullAt >= 0,
      stale: fullAt >= 0 && (ageMs(all[fullAt]!.at, now) ?? 0) > STALE_MS,
      tenants,
    });
  }
  rows.sort((a, b) => a.drone.localeCompare(b.drone) || a.target.localeCompare(b.target));
  return rows;
}

/** A drone and target whose newest full record is older than this count as stale: a drone writes
 *  one at least every 24 hours. */
export const STALE_MS = 7 * 86400e3;

/**
 * Where the page must start reading records: the oldest of the newest full records per drone and
 * target (the newest full record of each group and everything after it are then read). Stale
 * groups (newest full record older than STALE_MS) do not pull the start back; when every group is
 * stale, the start is the newest of their full records. Null when there is no full record.
 */
export function windowStart(fullRecords: RunRecord[], now: number): string | null {
  const newest = new Map<string, number>();
  for (const r of fullRecords) {
    if (!r.full) continue;
    const key = JSON.stringify([r.drone, r.target]);
    const t = Date.parse(r.at);
    if (!newest.has(key) || t > newest.get(key)!) newest.set(key, t);
  }
  if (!newest.size) return null;
  const all = [...newest.values()];
  const fresh = all.filter((t) => now - t <= STALE_MS);
  return new Date(fresh.length ? Math.min(...fresh) : Math.max(...all)).toISOString();
}

/** A duration for people: `45 s`, `12 min`, `3 h 5 min`, `2 d 4 h`. */
export function formatAge(ms: number | null): string {
  if (ms === null) return "?";
  const s = Math.floor(ms / 1000);
  if (s < 60) return `${s} s`;
  const m = Math.floor(s / 60);
  if (m < 60) return `${m} min`;
  const h = Math.floor(m / 60);
  if (h < 24) return m % 60 ? `${h} h ${m % 60} min` : `${h} h`;
  const d = Math.floor(h / 24);
  return h % 24 ? `${d} d ${h % 24} h` : `${d} d`;
}

/** The highest alert level of a record: `alarm`, `warning`, `notice` or null. */
export function worstLevel(alerts: Alert[]): string | null {
  const order = ["alarm", "warning", "notice"];
  for (const l of order) if (alerts.some((a) => a.level === l)) return l;
  return alerts.length ? alerts[0]!.level : null;
}

/** What stands in the way of deleting an object, from the refusal `object.referenced` of the
 *  kernel: the objects that refer to it, each once; how many further references exist beyond those
 *  named; whether there are others the caller may not see. */
export interface InUse {
  by: string[];
  more: number;
  hidden: boolean;
}

/** Objects named in one cell of the page. */
export const IN_USE_SHOWN = 10;

export function inUseOf(params: Record<string, unknown>): InUse {
  const refs = Array.isArray(params["blockers"]) ? (params["blockers"] as Array<Record<string, unknown> | null>) : [];
  const ids = refs.map((r) => r?.["object"]).filter((x): x is string => typeof x === "string");
  const by = [...new Set(ids)].slice(0, IN_USE_SHOWN);
  const count = typeof params["total"] === "number" ? params["total"] : refs.length;
  return { by, more: Math.max(0, count - ids.filter((x) => by.includes(x)).length), hidden: params["more_hidden"] === true };
}
