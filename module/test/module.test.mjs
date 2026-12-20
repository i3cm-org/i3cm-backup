// Checks of the module declaration read as text, without the kernel: what the kernel would refuse
// in profiles, what the drone may and may not do, the drone form, and that no type holds
// credentials. Run with: node --test test/*.test.mjs
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("..", import.meta.url));
const read = (p) => readFileSync(root + p, "utf8");
const moduleTs = read("i3cm/module.ts");
const typesTs = read("i3cm/types/backup.ts");

/** The text without block and line comments. */
function stripComments(text) {
  return text.replace(/\/\*[\s\S]*?\*\//g, "").replace(/(^|[^:"])\/\/.*$/gm, "$1");
}

/** The block `export const <name> … ];`. */
function block(text, name) {
  const code = stripComments(text);
  const m = new RegExp(`^export\\s+const\\s+${name}\\b`, "m").exec(code);
  assert.ok(m, `module.ts declares ${name}`);
  const end = code.indexOf("\n];", m.index);
  assert.notEqual(end, -1, `the block ${name} ends with "];"`);
  return code.slice(m.index, end + 3);
}

/** The rights of one profile: [{art: [...], types: [...], room}]. */
function rights(name) {
  const p = block(moduleTs, "profiles").match(new RegExp(`\\{ name: "${name}"[\\s\\S]*?\\] \\},`));
  assert.ok(p, `the profile ${name} is declared`);
  return [...p[0].matchAll(/\{ sign: "\+", art: \[([^\]]*)\], types: \[([^\]]*)\], room: "([^"]+)" \}/g)].map((m) => ({
    art: [...m[1].matchAll(/"([^"]+)"/g)].map((x) => x[1]),
    types: [...m[2].matchAll(/"([^"]+)"/g)].map((x) => x[1]),
    room: m[3],
  }));
}

test("profiles carry no conditions, no minus rights, no joker", () => {
  const p = block(moduleTs, "profiles");
  assert.doesNotMatch(p, /["']?\bwhen["']?\s*:/);
  assert.doesNotMatch(p, /sign["']?\s*:\s*["'](-|block)["']/);
  assert.doesNotMatch(p, /"\*"/);
});

test("every right acts at the module's room", () => {
  for (const name of ["admin", "instanceAdmin", "owner", "drone"]) {
    for (const r of rights(name)) assert.equal(r.room, "backup", name);
  }
});

test("the drone reads targets and holders, creates, reads and deletes records, handles tasks, nothing else", () => {
  const got = rights("drone");
  const flat = got.flatMap((r) => r.types.flatMap((t) => r.art.map((a) => `${a} ${t}`))).sort();
  assert.deepEqual(flat, [
    "create backup:Run",
    "create tasks:Task",
    "delete backup:Run",
    "delete tasks:Task",
    "read backup:Holder",
    "read backup:Run",
    "read backup:Target",
    "read tasks:Task",
    "write tasks:Task",
  ]);
  assert.match(block(moduleTs, "profiles"), /\{ name: "drone", assign: "account", rights:/);
});

test("the administrator may delete a target that carries a task, but not change tasks", () => {
  const flat = rights("admin").flatMap((r) => r.types.flatMap((t) => r.art.map((a) => `${a} ${t}`)));
  assert.ok(flat.includes("delete tasks:Task"));
  assert.ok(!flat.includes("write tasks:Task") && !flat.includes("create tasks:Task"));
});

test("the drone form of the package is the shipper's manifest", () => {
  const pkg = JSON.parse(read("i3cm/drones.json"));
  const shipper = JSON.parse(readFileSync(root + "../shipper/drone-manifest.json", "utf8"));
  assert.deepEqual(pkg, shipper);
  assert.equal(pkg.format, 2);
  const form = pkg.drones.shipper;
  assert.ok(form, "the form is named shipper");
  assert.deepEqual(form.profiles, ["base:backupReader", "backup:drone"]);
  assert.match(block(moduleTs, "profiles"), /name: "drone"/);
  const allowed = ["description", "image", "size", "tools", "egress", "egressDynamic", "data", "dataMb", "hostSecret", "secrets", "stopGrace", "profiles"];
  for (const k of Object.keys(form)) assert.ok(allowed.includes(k), `key ${k} of the drone form`);
  assert.doesNotMatch(form.image, /[:@][^/]*$/, "no tag or digest in the image");
  assert.ok(form.secrets.length <= 8);
});

test("no type holds credentials", () => {
  const code = stripComments(typesTs);
  assert.doesNotMatch(code, /\b(secret|password|accessKey|access_key|secretKey|token|privateKey)\w*[!?]?\s*:/i);
});

test("the attributes of the types are those of the specification", () => {
  const attrs = (cls) => {
    const code = stripComments(typesTs);
    const start = code.indexOf(`export class ${cls} {`);
    assert.notEqual(start, -1, cls);
    const body = code.slice(start, code.indexOf("\n}", start));
    return [...body.matchAll(/^\s*(?:@\w+(?:\([^)]*\))?\s+)*(\w+)[!?]:/gm)].map((m) => m[1]);
  };
  assert.deepEqual(attrs("Target"), ["name", "scope", "tenants", "endpoint", "bucket", "prefix", "virtualHost", "plaintext", "holders", "location", "avv", "policy"]);
  assert.deepEqual(attrs("Holder"), ["name", "recipient"]);
  assert.deepEqual(attrs("Run"), ["drone", "target", "at", "full", "set", "setStartedAt", "tenants", "events", "alerts", "hints"]);
  assert.match(typesTs, /scope!: Enum<"instance" \| "tenant">/);
  assert.match(typesTs, /endpoint!: Formatted<"url">/);
  // an unticked box or a missing value never means "unencrypted" or "virtual host"
  assert.match(typesTs, /plaintext\?: boolean;/);
  assert.match(typesTs, /virtualHost\?: boolean;/);
  assert.doesNotMatch(stripComments(typesTs), /\b(encrypt|pathStyle)[!?]?:/);
});

test("the page is an administration view, not an operator page, and needs the right to read records", () => {
  const p = block(moduleTs, "pages");
  assert.match(p, /level: "moduleadmin"/);
  assert.doesNotMatch(p, /level: "(operator|work|app|tab)"/);
  assert.match(p, /requires: \{ may: \{ art: "read", type: "backup:Run", room: "backup" \} \}/);
  assert.match(read("i3cm/ui/backup.html"), /<template data-page="backup" data-name="overview"/);
});

test("nothing the kernel 0.12.8 does not know", () => {
  const code = stripComments(moduleTs + typesTs);
  for (const x of ["@displays", "@displayKind", "@signals", "apps", "tabs", "instances"]) {
    assert.ok(!new RegExp(`${x.replace("@", "@")}\\b`).test(code), x);
  }
  assert.match(moduleTs, /minKernel: "0\.12\.8"/);
  assert.match(moduleTs, /requires: \["base", "tasks"\]/);
});

test("every text key the page uses is in en.ftl", () => {
  const ftl = read("i3cm/i18n/en.ftl");
  const keys = new Set([...ftl.matchAll(/^([a-zA-Z][\w-]*) =/gm)].map((m) => m[1]));
  const used = [...read("i3cm/ui/backup.ts").matchAll(/"(backup-(?:ui|page)-[a-z0-9-]+)"/g)].map((m) => m[1]);
  assert.ok(used.length > 10);
  for (const k of used) assert.ok(keys.has(k), k);
});
