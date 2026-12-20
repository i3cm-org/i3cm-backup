// The logic of the page "Backup" (i3cm/ui/state.ts), without DOM. Node strips the types.
import { test } from "node:test";
import assert from "node:assert/strict";
import { runOf, targetRows, backlogOf, formatAge, worstLevel, ageMs } from "../i3cm/ui/state.ts";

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

test("formatting", () => {
  assert.equal(formatAge(null), "?");
  assert.equal(formatAge(45e3), "45 s");
  assert.equal(formatAge(12 * 60e3), "12 min");
  assert.equal(formatAge(3 * 3600e3 + 5 * 60e3), "3 h 5 min");
  assert.equal(formatAge(2 * 86400e3 + 4 * 3600e3), "2 d 4 h");
  assert.equal(ageMs("2026-12-20T13:00:00Z", NOW), 0);
  assert.equal(worstLevel([]), null);
});
