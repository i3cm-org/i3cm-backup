// The logic of the page "Backup" (i3cm/ui/state.ts), without DOM. Node strips the types.
import { test } from "node:test";
import assert from "node:assert/strict";
import { runOf, targetRows, backlogOf, windowStart, STALE_MS, formatAge, worstLevel, ageMs, inUseOf } from "../i3cm/ui/state.ts";

const NOW = Date.parse("2026-12-20T12:00:00Z");
const OP = "00000000-0000-0000-0000-00000000000a";
const T1 = "00000000-0000-0000-0000-000000000001";

function obj(id, attrs) {
  return { id, parts: [{ type: "backup:Run", attributes: attrs }, { type: "other:X", attributes: {} }] };
}

function run(id, at, tenants, extra = {}) {
  return runOf(obj(id, { drone: "shipper", target: "s3-main", at, set: "set-1", tenants, ...extra }));
}

test("runOf reads a record and drops malformed entries", () => {
  const r = runOf(obj("r1", {
    drone: "shipper", target: "s3-main", at: "2026-12-20T11:55:00Z", set: "set-1", setStartedAt: "2026-12-01T00:00:00Z",
    tenants: [{ tenant: T1, shippedSeq: "12", completeSeq: 11, shippedAt: "2026-12-20T11:50:00Z", redacted: 2, headSeq: 12 }, { tenant: T1 }, "x"],
    alerts: [{ id: "backup.target_not_ready", level: "warning", since: "2026-12-20T10:00:00Z", detail: "credentials" }, { id: "x" }],
    events: [{ kind: "new_set", at: "2026-12-01T00:00:00Z" }],
    hints: ["waits for the operator", 3],
  }));
  assert.equal(r.tenants.length, 1);
  assert.deepEqual(r.tenants[0], { tenant: T1, shippedSeq: 12, completeSeq: 11, shippedAt: "2026-12-20T11:50:00Z", redacted: 2, headSeq: 12 });
  assert.equal(r.alerts.length, 1);
  assert.equal(r.alerts[0].detail, "credentials");
  assert.deepEqual(r.hints, ["waits for the operator"]);
  assert.equal(r.events[0].kind, "new_set");
});

test("runOf refuses objects without a readable record", () => {
  assert.equal(runOf(null), null);
  assert.equal(runOf({ id: "x", parts: [] }), null);
  assert.equal(runOf(obj("x", { drone: "d", target: "t", at: "not a time" })), null);
  assert.equal(runOf(obj("x", { drone: "d", at: "2026-12-20T11:00:00Z" })), null);
});

test("no backlog when the state reaches the highest number", () => {
  const e = { tenant: T1, shippedSeq: 10, completeSeq: 10 };
  assert.deepEqual(backlogOf(e, { seq: 10, at: null }, "kernel", 0, NOW), { kind: "none" });
  assert.deepEqual(backlogOf(e, null, "none", 0, NOW), { kind: "unknown" });
});

test("a backlog shows at least the age of the newest change and at most that of the state", () => {
  const e = { tenant: T1, shippedSeq: 10, completeSeq: 8, shippedAt: "2026-12-20T09:00:00Z" };
  const b = backlogOf(e, { seq: 12, at: "2026-12-20T11:00:00Z" }, "kernel", 0, NOW);
  assert.deepEqual(b, { kind: "behind", missing: 4, minAgeMs: 3600e3, maxAgeMs: 3 * 3600e3 });
});

test("the drone's own records after the state are no backlog, only with heads of the kernel", () => {
  const e = { tenant: OP, shippedSeq: 10, completeSeq: 10, shippedAt: "2026-12-20T11:00:00Z" };
  assert.deepEqual(backlogOf(e, { seq: 11, at: "2026-12-20T11:56:00Z" }, "kernel", 1, NOW), { kind: "none" });
  assert.equal(backlogOf(e, { seq: 12, at: "2026-12-20T11:56:00Z" }, "kernel", 1, NOW).kind, "behind");
  assert.equal(backlogOf(e, { seq: 11, at: "2026-12-20T11:56:00Z" }, "drone", 1, NOW).kind, "behind");
});

test("targetRows takes each tenant's state from the newest record that names it", () => {
  const runs = [
    run("a", "2026-12-20T10:00:00Z", [{ tenant: T1, shippedSeq: 5, completeSeq: 5 }, { tenant: OP, shippedSeq: 3, completeSeq: 3 }]),
    run("b", "2026-12-20T11:00:00Z", [{ tenant: T1, shippedSeq: 9, completeSeq: 9 }]),
    run("c", "2026-12-20T11:30:00Z", [], { alerts: [{ id: "backup.source_denied", level: "alarm", since: "2026-12-20T11:20:00Z" }] }),
    runOf(obj("d", { drone: "other", target: "s3-main", at: "2026-12-20T11:40:00Z", tenants: [] })),
  ];
  const heads = new Map([[T1, { seq: 9, at: "2026-12-20T11:00:00Z" }], [OP, { seq: 6, at: "2026-12-20T11:40:00Z" }]]);
  const rows = targetRows(runs, heads, OP, NOW);
  assert.deepEqual(rows.map((r) => [r.drone, r.target, r.last.id]), [["other", "s3-main", "d"], ["shipper", "s3-main", "c"]]);
  const s = rows[1];
  assert.equal(s.lastAgeMs, 30 * 60e3);
  assert.equal(worstLevel(s.last.alerts), "alarm");
  const t1 = s.tenants.find((t) => t.tenant === T1);
  assert.equal(t1.entry.completeSeq, 9);
  assert.equal(t1.reportedAt, "2026-12-20T11:00:00Z");
  assert.deepEqual(t1.backlog, { kind: "none" });
  // OP: state 3 from record a; records a, b, c, d were written from then on: 6 - 3 = 3 <= 4
  const op = s.tenants.find((t) => t.tenant === OP);
  assert.deepEqual(op.backlog, { kind: "none" });
  assert.equal(op.headSource, "kernel");
});

test("without heads from the kernel the drone's numbers are used", () => {
  const runs = [run("a", "2026-12-20T11:00:00Z", [{ tenant: T1, shippedSeq: 5, completeSeq: 4, shippedAt: "2026-12-20T10:00:00Z", headSeq: 7, headAt: "2026-12-20T10:30:00Z", name: "Acme" }])];
  const [row] = targetRows(runs, null, OP, NOW);
  const t = row.tenants[0];
  assert.equal(t.name, "Acme");
  assert.equal(t.headSource, "drone");
  assert.deepEqual(t.backlog, { kind: "behind", missing: 3, minAgeMs: 90 * 60e3, maxAgeMs: 2 * 3600e3 });
  const [row2] = targetRows([run("b", "2026-12-20T11:00:00Z", [{ tenant: T1, shippedSeq: 5, completeSeq: 5 }])], null, OP, NOW);
  assert.deepEqual(row2.tenants[0].backlog, { kind: "unknown" });
});

test("counts of an earlier set are not shown as current", () => {
  const runs = [
    run("a", "2026-12-20T10:00:00Z", [{ tenant: T1, shippedSeq: 5, completeSeq: 5, redacted: 3 }], { set: "old" }),
    run("b", "2026-12-20T11:00:00Z", [], { set: "new" }),
  ];
  const [row] = targetRows(runs, null, OP, NOW);
  assert.equal(row.tenants[0].currentSet, false);
});

test("a full record ends the reading back of its drone and target", () => {
  const runs = [
    run("old", "2026-12-19T08:00:00Z", [{ tenant: T1, shippedSeq: 1, completeSeq: 1 }, { tenant: "gone", shippedSeq: 1, completeSeq: 1 }]),
    run("full", "2026-12-20T00:00:00Z", [{ tenant: T1, shippedSeq: 4, completeSeq: 4 }], { full: true }),
    run("new", "2026-12-20T11:00:00Z", [{ tenant: OP, shippedSeq: 7, completeSeq: 7 }]),
  ];
  const [row] = targetRows(runs, null, OP, NOW);
  assert.equal(row.complete, true);
  assert.deepEqual(row.tenants.map((t) => t.tenant).sort(), [OP, T1].sort());
  assert.equal(row.tenants.find((t) => t.tenant === T1).entry.completeSeq, 4);
  const [partial] = targetRows([runs[0], runs[2]], null, OP, NOW);
  assert.equal(partial.complete, false);
});

test("windowStart is the oldest of the newest full records per drone and target", () => {
  const f = (id, drone, at) => runOf(obj(id, { drone, target: "s3-main", at, full: true }));
  assert.equal(windowStart([], NOW), null);
  assert.equal(windowStart([run("x", "2026-12-20T10:00:00Z", [])], NOW), null);
  const start = windowStart([
    f("a", "d1", "2026-12-18T00:00:00Z"),
    f("b", "d1", "2026-12-20T00:00:00Z"),
    f("c", "d2", "2026-12-19T06:00:00Z"),
  ], NOW);
  assert.equal(start, "2026-12-19T06:00:00.000Z");
});

test("a stale drone and target does not pull the window back and is marked", () => {
  const f = (id, drone, at) => runOf(obj(id, { drone, target: "s3-main", at, full: true, tenants: [{ tenant: T1, shippedSeq: 1, completeSeq: 1 }] }));
  const dead = f("dead", "gone", "2026-11-01T00:00:00Z");
  const live = f("live", "d1", "2026-12-20T00:00:00Z");
  assert.equal(windowStart([dead, live], NOW), "2026-12-20T00:00:00.000Z");
  // only stale groups: the newest of their full records
  assert.equal(windowStart([dead, f("dead2", "gone2", "2026-11-05T00:00:00Z")], NOW), "2026-11-05T00:00:00.000Z");
  const rows = targetRows([dead, live], null, OP, NOW);
  assert.deepEqual(rows.map((r) => [r.drone, r.stale]), [["d1", false], ["gone", true]]);
  // exactly at the limit it is not yet stale
  assert.equal(targetRows([f("edge", "d3", new Date(NOW - STALE_MS).toISOString())], null, OP, NOW)[0].stale, false);
});

test("runs in a row in the operator tenant: the drone's own records shipped next time leave no backlog", () => {
  // run 1 reports the operator tenant at 10 (head 10); its own record is transaction 11;
  // run 2 ships it and reports 11 with head 11 (read before its own record, transaction 12)
  const r1 = run("r1", "2026-12-20T11:00:00Z", [{ tenant: OP, shippedSeq: 10, completeSeq: 10, headSeq: 10, headAt: "2026-12-20T10:59:00Z" }]);
  const r2 = run("r2", "2026-12-20T11:05:00Z", [{ tenant: OP, shippedSeq: 11, completeSeq: 11, headSeq: 11, headAt: "2026-12-20T11:00:00Z" }]);
  assert.deepEqual(targetRows([r1], null, OP, NOW)[0].tenants[0].backlog, { kind: "none" });
  assert.deepEqual(targetRows([r1, r2], null, OP, NOW)[0].tenants[0].backlog, { kind: "none" });
  // with heads from the kernel (13: two records and one more transaction of the backup itself)
  const heads = new Map([[OP, { seq: 13, at: "2026-12-20T11:06:00Z" }]]);
  const b = targetRows([r1, r2], heads, OP, NOW)[0].tenants[0].backlog;
  assert.equal(b.kind, "behind");
  assert.equal(b.missing, 2);
  assert.deepEqual(targetRows([r1, r2], new Map([[OP, { seq: 12, at: null }]]), OP, NOW)[0].tenants[0].backlog, { kind: "none" });
});

test("edge cases of the backlog", () => {
  const e = { tenant: T1, shippedSeq: 10, completeSeq: 10 };
  // head below the state (a tenant restored to an earlier point): nothing missing
  assert.deepEqual(backlogOf(e, { seq: 7, at: null }, "kernel", 0, NOW), { kind: "none" });
  // no time at the state: no upper bound
  assert.deepEqual(backlogOf(e, { seq: 12, at: null }, "drone", 0, NOW), { kind: "behind", missing: 2, minAgeMs: null, maxAgeMs: null });
  // heads from the kernel without the tenant: unknown
  const [row] = targetRows([run("a", "2026-12-20T11:00:00Z", [e])], new Map(), OP, NOW);
  assert.deepEqual(row.tenants[0].backlog, { kind: "unknown" });
  // records with the same time: a stable order by id
  const same = [run("b", "2026-12-20T11:00:00Z", [{ ...e, completeSeq: 2 }]), run("a", "2026-12-20T11:00:00Z", [{ ...e, completeSeq: 1 }])];
  assert.equal(targetRows(same, null, OP, NOW)[0].tenants[0].entry.completeSeq, 1);
});

test("formatting", () => {
  assert.equal(formatAge(null), "?");
  assert.equal(formatAge(45e3), "45 s");
  assert.equal(formatAge(12 * 60e3), "12 min");
  assert.equal(formatAge(3 * 3600e3 + 5 * 60e3), "3 h 5 min");
  assert.equal(formatAge(2 * 86400e3 + 4 * 3600e3), "2 d 4 h");
  assert.equal(ageMs("2026-12-20T13:00:00Z", NOW), 0);
  assert.equal(worstLevel([]), null);
});

test("inUseOf names each referring object once, and says when there are more", () => {
  const r = (object) => ({ object, type: "backup:Target", field: "holders", target: "h" });
  assert.deepEqual(inUseOf({ total: 5, blockers: [r("a"), r("b"), r("a")], more_hidden: true }), { by: ["a", "b"], more: 2, hidden: true });
  assert.deepEqual(inUseOf({ total: 1, blockers: [r("a")] }), { by: ["a"], more: 0, hidden: false });
  assert.deepEqual(inUseOf({ total: 0, blockers: [], more_hidden: true }), { by: [], more: 0, hidden: true });
  assert.deepEqual(inUseOf({}), { by: [], more: 0, hidden: false });
  assert.deepEqual(inUseOf({ blockers: [null, { object: 3 }] }), { by: [], more: 2, hidden: false });
  // a holder of many targets: ten are named, the references of the others counted
  const many = Array.from({ length: 100 }, (_, i) => r(`t${i}`));
  const u = inUseOf({ total: 120, blockers: many });
  assert.deepEqual([u.by.length, u.more], [10, 110]);
});
