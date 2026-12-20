// The page "Backup" (backup/overview), for the operator tenant: per drone and target the state of
// each tenant from the newest record of a run (`backup:Run`), compared with the tenant's highest
// transaction number; the targets and holders of the tenant with links to their objects, where the
// frame's form edits them. Everything goes through the public API with the caller's rights.
import { I3cmElement, ApiError, el, fetchAll, loadBatches, objectHref } from "@i3cm/ui";
import { runOf, targetRows, formatAge, worstLevel, ageMs } from "./state.ts";
import type { Head, RunRecord, TargetRow, TenantRow } from "./state.ts";

/** At most this many records of runs are read, newest first. */
const MAX_RUNS = 2000;
const PAGE = 500;

interface Summary {
  id: string;
  displayName?: string;
}

interface Part {
  type?: string;
  attributes?: Record<string, unknown>;
}

interface ObjectView {
  id: string;
  parts?: Part[];
}

function attrsOf(o: ObjectView, type: string): Record<string, unknown> {
  return (o.parts ?? []).find((p) => p.type === type)?.attributes ?? {};
}

function text(v: unknown): string {
  if (v === null || v === undefined) return "";
  if (Array.isArray(v)) return v.map(text).join(", ");
  if (typeof v === "object") return JSON.stringify(v);
  return String(v);
}

class Overview extends I3cmElement {
  private loaded = false;
  private note: HTMLElement = el("div", { class: "backup-note", role: "status" });
  private body: HTMLElement = el("div", {});

  override update(): void {
    if (!this.loaded) {
      this.loaded = true;
      this.replaceChildren(
        el("h2", {}, this.t("backup-page-overview")),
        el("p", {}, el("fluent-button", { onclick: () => void this.reload() }, this.t("backup-ui-reload"))),
        this.note,
        this.body,
      );
      void this.reload();
    }
  }

  private fail(e: unknown): void {
    let msg = String(e);
    if (e instanceof ApiError) msg = [e.description, e.hint].filter((x) => !!x).join(" ");
    this.note.replaceChildren(el("strong", {}, this.t("backup-ui-error")), ": ", msg);
  }

  private async json<T>(path: string): Promise<T> {
    const r = await this.api(path);
    return (await r.json()) as T;
  }

  /** The tenants' highest transaction numbers from the kernel, or null when the caller may not
   *  read them (the route is for backup readers only). */
  private async heads(): Promise<Map<string, Head> | null> {
    try {
      const a = await this.json<{ tenants?: Array<{ id?: string; name?: string; seq?: number; lastSeqAt?: string | null; purged?: boolean }> }>("/v1/backup/tenants");
      const m = new Map<string, Head>();
      for (const t of a.tenants ?? []) {
        if (!t.id || t.purged || typeof t.seq !== "number") continue;
        const h: Head = { seq: t.seq, at: t.lastSeqAt ?? null };
        if (t.name) h.name = t.name;
        m.set(t.id, h);
      }
      return m;
    } catch (e) {
      if (e instanceof ApiError && (e.status === 403 || e.status === 404)) return null;
      throw e;
    }
  }

  /** The newest records of runs, at most MAX_RUNS; `truncated` when there are more. */
  private async runs(): Promise<{ runs: RunRecord[]; truncated: boolean }> {
    const ids: string[] = [];
    let after: string | null = null;
    let truncated = false;
    for (;;) {
      const q: string = `/v1/types/backup%3ARun/objects?attr=at&desc=true&limit=${PAGE}` + (after ? `&after=${encodeURIComponent(after)}` : "");
      const page = await this.json<Summary[]>(q);
      for (const s of page) ids.push(s.id);
      if (page.length < PAGE) break;
      if (ids.length >= MAX_RUNS) {
        truncated = true;
        break;
      }
      after = page[page.length - 1]!.id;
    }
    const objects = await loadBatches<ObjectView>(this.api, ids);
    const runs: RunRecord[] = [];
    for (const o of objects) {
      const r = runOf(o);
      if (r) runs.push(r);
    }
    return { runs, truncated };
  }

  private async objects(type: string): Promise<{ items: ObjectView[]; truncated: boolean }> {
    const { items, truncated } = await fetchAll<Summary>(this.api, `/v1/types/${encodeURIComponent(type)}/objects`);
    return { items: await loadBatches<ObjectView>(this.api, items.map((s) => s.id)), truncated };
  }

  private async reload(): Promise<void> {
    this.note.replaceChildren(this.t("backup-ui-loading"));
    try {
      const me = await this.json<{ _tenant?: { id?: string } }>("/v1/me");
      const [heads, runs, targets, holders] = await Promise.all([this.heads(), this.runs(), this.objects("backup:Target"), this.objects("backup:Holder")]);
      const now = Date.now();
      const rows = targetRows(runs.runs, heads, me._tenant?.id ?? null, now);
      const holderNames = new Map<string, string>();
      for (const o of targets.items) {
        const { items } = await fetchAll<Summary>(this.api, `/v1/objects/${encodeURIComponent(o.id)}/ends/holders`);
        holderNames.set(o.id, items.map((h) => h.displayName ?? h.id).join(", "));
      }
      this.note.replaceChildren();
      this.body.replaceChildren(
        this.runsSection(rows, heads !== null, runs.truncated),
        this.targetsSection(targets.items, holderNames, targets.truncated),
        this.holdersSection(holders.items, holders.truncated),
      );
    } catch (e) {
      this.fail(e);
    }
  }

  private runsSection(rows: TargetRow[], fromKernel: boolean, truncated: boolean): HTMLElement {
    const now = Date.now();
    const s = el("section", {}, el("h3", {}, this.t("backup-ui-runs")));
    s.append(el("p", {}, this.t(fromKernel ? "backup-ui-heads-kernel" : "backup-ui-heads-drone")));
    s.append(el("p", {}, this.t("backup-ui-backlog-estimate")));
    if (truncated) s.append(el("p", {}, this.t("backup-ui-runs-truncated", { count: MAX_RUNS })));
    if (!rows.length) {
      s.append(el("p", {}, this.t("backup-ui-no-runs")));
      return s;
    }
    for (const r of rows) {
      const level = worstLevel(r.last.alerts);
      const box = el("div", { class: "backup-target", "data-level": level ?? "none" });
      box.append(
        el("h4", {}, `${r.drone} → ${r.target}`),
        el(
          "p",
          {},
          this.t("backup-ui-last-run", { age: formatAge(r.lastAgeMs), at: r.last.at }),
          r.last.set ? el("br", {}) : "",
          r.last.set ? this.t("backup-ui-set", { set: r.last.set, age: formatAge(ageMs(r.last.setStartedAt, now)) }) : "",
        ),
      );
      if (r.last.alerts.length) {
        box.append(
          el("p", {}, el("strong", {}, this.t("backup-ui-alerts"))),
          el("ul", {}, ...r.last.alerts.map((a) => el("li", {}, `${a.level}: ${a.id}`, a.detail ? ` (${a.detail})` : "", " ", this.t("backup-ui-since", { age: formatAge(ageMs(a.since, now)) })))),
        );
      } else {
        box.append(el("p", {}, this.t("backup-ui-no-alerts")));
      }
      if (r.last.hints.length) box.append(el("ul", {}, ...r.last.hints.map((h) => el("li", {}, h))));
      if (r.last.events.length) box.append(el("ul", {}, ...r.last.events.map((e) => el("li", {}, `${e.at} ${e.kind}`, e.detail ? `: ${e.detail}` : ""))));
      box.append(this.tenantTable(r.tenants, now));
      s.append(box);
    }
    return s;
  }

  private backlogText(t: TenantRow): string {
    const b = t.backlog;
    if (b.kind === "none") return this.t("backup-ui-backlog-none");
    if (b.kind === "unknown") return this.t("backup-ui-backlog-unknown");
    return this.t("backup-ui-backlog-behind", { missing: b.missing, min: formatAge(b.minAgeMs), max: formatAge(b.maxAgeMs) });
  }

  private tenantTable(tenants: TenantRow[], now: number): HTMLElement {
    const th = (k: string) => el("th", {}, this.t(k));
    return el(
      "table",
      {},
      el("thead", {}, el("tr", {}, th("backup-ui-col-tenant"), th("backup-ui-col-complete"), th("backup-ui-col-shipped"), th("backup-ui-col-head"), th("backup-ui-col-backlog"), th("backup-ui-col-redacted"), th("backup-ui-col-purged"), th("backup-ui-col-reported"))),
      el(
        "tbody",
        {},
        ...tenants.map((t) =>
          el(
            "tr",
            {},
            el("td", {}, t.name ? `${t.name} (${t.tenant})` : t.tenant),
            el("td", {}, String(t.entry.completeSeq), t.entry.shippedAt ? ` · ${t.entry.shippedAt}` : ""),
            el("td", {}, String(t.entry.shippedSeq)),
            el("td", {}, t.head ? `${t.head.seq}${t.head.at ? ` · ${t.head.at}` : ""}` : "?"),
            el("td", {}, this.backlogText(t)),
            el("td", {}, t.currentSet && t.entry.redacted !== undefined ? String(t.entry.redacted) : "–"),
            el("td", {}, t.currentSet && t.entry.purged !== undefined ? String(t.entry.purged) : "–"),
            el("td", {}, formatAge(ageMs(t.reportedAt, now))),
          ),
        ),
      ),
    );
  }

  private link(id: string, label: string): HTMLElement {
    return el("a", { href: objectHref(id) }, label);
  }

  private deleteButton(id: string, label: string): HTMLElement {
    return el(
      "fluent-button",
      {
        onclick: () => {
          if (!confirm(this.t("backup-ui-delete-confirm", { name: label }))) return;
          void (async () => {
            try {
              await this.api(`/v1/objects/${encodeURIComponent(id)}`, { method: "DELETE" });
              this.changed({ id });
              await this.reload();
            } catch (e) {
              this.fail(e);
            }
          })();
        },
      },
      this.t("backup-ui-delete"),
    );
  }

  private targetsSection(targets: ObjectView[], holderNames: Map<string, string>, truncated: boolean): HTMLElement {
    const s = el("section", {}, el("h3", {}, this.t("backup-ui-targets")), el("p", {}, this.t("backup-ui-create-hint")));
    if (truncated) s.append(el("p", {}, this.t("backup-ui-list-truncated")));
    if (!targets.length) {
      s.append(el("p", {}, this.t("backup-ui-no-targets")));
      return s;
    }
    const th = (k: string) => el("th", {}, this.t(k));
    const rows = targets.map((o) => {
      const a = attrsOf(o, "backup:Target");
      const task = attrsOf(o, "tasks:Task");
      const name = text(a["name"]) || o.id;
      return el(
        "tr",
        {},
        el("td", {}, this.link(o.id, name)),
        el("td", {}, text(a["scope"])),
        el("td", {}, text(a["endpoint"]), " / ", text(a["bucket"]), a["prefix"] ? ` / ${text(a["prefix"])}` : ""),
        el("td", {}, a["encrypt"] === false ? el("strong", {}, this.t("backup-ui-plain")) : holderNames.get(o.id) ?? ""),
        el("td", {}, task["subject"] ? `${text(task["status"])}: ${text(task["subject"])}` : ""),
        el("td", {}, this.deleteButton(o.id, name)),
      );
    });
    s.append(
      el(
        "table",
        {},
        el("thead", {}, el("tr", {}, th("backup-ui-col-name"), th("backup-ui-col-scope"), th("backup-ui-col-store"), th("backup-ui-col-holders"), th("backup-ui-col-task"), el("th", {}, ""))),
        el("tbody", {}, ...rows),
      ),
    );
    return s;
  }

  private holdersSection(holders: ObjectView[], truncated: boolean): HTMLElement {
    const s = el("section", {}, el("h3", {}, this.t("backup-ui-holders")));
    if (truncated) s.append(el("p", {}, this.t("backup-ui-list-truncated")));
    if (!holders.length) {
      s.append(el("p", {}, this.t("backup-ui-no-holders")));
      return s;
    }
    s.append(
      el(
        "ul",
        {},
        ...holders.map((o) => {
          const a = attrsOf(o, "backup:Holder");
          const name = text(a["name"]) || o.id;
          return el("li", {}, this.link(o.id, name), " ", el("code", {}, text(a["recipient"])), " ", this.deleteButton(o.id, name));
        }),
      ),
    );
    return s;
  }
}

customElements.define("backup-overview", Overview);
