// The page "Backup" (backup/overview), for the operator tenant: per drone and target the state of
// each tenant from the newest record of a run (`backup:Run`), compared with the tenant's highest
// transaction number; the targets and holders of the tenant with links to their objects, where the
// frame's form edits them. Everything goes through the public API with the caller's rights.
import { I3cmElement, ApiError, el, fetchAll, loadBatches, objectHref } from "@i3cm/ui";
import { runOf, targetRows, windowStart, formatAge, worstLevel, ageMs, inUseOf } from "./state.ts";
import type { Head, InUse, RunRecord, TargetRow, TenantRow } from "./state.ts";

/** Safety limits on the records read; reaching one is shown on the page. */
const MAX_FULL = 5000;
const MAX_RUNS = 20000;
/** Without full records: this many newest records are read. */
const MAX_FALLBACK = 2000;
const PAGE = 500;

/** How the records were read: back to the newest full record of each drone and target, or (while
 *  drones write no full records) only the newest ones. */
type ReadMode = "full" | "newest";

/** Whether an object may be deleted: yes, no without a reason worth showing (the right is
 *  missing), or no because others refer to it. */
type Deletable = "yes" | "no" | InUse;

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
  /** False once the kernel refused the caller its highest transaction numbers: not asked again. */
  private headsReadable = true;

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
   *  read them or the request fails (then the drones' numbers are used). The route answers backup readers; the kernel is to let operators of the operator
   *  tenant read it as well, and then this page uses it. Until then the page uses the numbers the
   *  drones reported. */
  private async heads(): Promise<Map<string, Head> | null> {
    if (!this.headsReadable) return null;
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
      if (e instanceof ApiError && e.error_id === "backup.right_required") {
        this.headsReadable = false;
      }
      return null;
    }
  }

  /** The ids of a list route paged by key, at most `max`; `truncated` only when more follow. */
  private async listIds(base: string, max: number): Promise<{ ids: string[]; truncated: boolean }> {
    const ids: string[] = [];
    let after: string | null = null;
    for (;;) {
      const room = max - ids.length;
      // one more than there is room for tells whether more follow
      const want = Math.min(PAGE, room + 1);
      const q: string = `${base}&limit=${want}` + (after ? `&after=${encodeURIComponent(after)}` : "");
      const page = await this.json<Summary[]>(q);
      for (const x of page.slice(0, room)) ids.push(x.id);
      if (page.length > room) return { ids, truncated: true };
      if (page.length < want) return { ids, truncated: false };
      after = page[page.length - 1]!.id;
    }
  }

  private async records(ids: string[]): Promise<RunRecord[]> {
    const out: RunRecord[] = [];
    for (const o of await loadBatches<ObjectView>(this.api, ids)) {
      const r = runOf(o);
      if (r) out.push(r);
    }
    return out;
  }

  /**
   * The records of runs the page needs: the full records, then every record from the oldest of
   * the newest full records per drone and target on, newest first, so that a safety limit drops
   * the oldest. Without any full record, the newest
   * MAX_FALLBACK records. `truncated` when a safety limit cut the reading short.
   */
  private async runs(): Promise<{ runs: RunRecord[]; truncated: boolean; mode: ReadMode }> {
    const list = "/v1/types/backup%3ARun/objects?";
    const full = await this.listIds(list + "where=" + encodeURIComponent("full = true"), MAX_FULL);
    const fulls = (await this.records(full.ids)).filter((r) => r.full);
    const start = windowStart(fulls, Date.now());
    const rest = start
      ? await this.listIds(list + "attr=at&desc=true&from=" + encodeURIComponent(start), MAX_RUNS)
      : await this.listIds(list + "attr=at&desc=true", MAX_FALLBACK);
    const have = new Set(fulls.map((r) => r.id));
    const runs = [...fulls, ...(await this.records(rest.ids.filter((id) => !have.has(id))))];
    return { runs, truncated: full.truncated || rest.truncated, mode: start ? "full" : "newest" };
  }

  /** Which of `ids` the caller may delete, asked with a dry run of the deletion. */
  private async deletable(ids: string[]): Promise<Map<string, Deletable>> {
    const ok = await Promise.all(
      ids.map(async (id): Promise<[string, Deletable]> => {
        try {
          await this.api(`/v1/objects/${encodeURIComponent(id)}?dry_run=true`, { method: "DELETE" });
          return [id, "yes"];
        } catch (e) {
          return [id, e instanceof ApiError && e.error_id === "object.referenced" ? inUseOf(e.params ?? {}) : "no"];
        }
      }),
    );
    return new Map(ok);
  }

  /** The button to delete an object, or what refers to it; empty when neither applies. */
  private deleteCell(id: string, label: string, may: Map<string, Deletable>, names: Map<string, string>): Node | string {
    const d = may.get(id);
    if (d === "yes") return this.deleteButton(id, label);
    if (!d || d === "no" || !(d.by.length || d.more || d.hidden)) return "";
    const parts: Array<Node | string> = d.by.flatMap((x, i) => [i ? ", " : " ", this.link(x, names.get(x) ?? x)]);
    if (d.more) parts.push(" ", this.t("backup-ui-in-use-more", { count: d.more }));
    if (d.hidden) parts.push(d.by.length ? ", " : " ", this.t("backup-ui-in-use-hidden"));
    return el("small", {}, this.t("backup-ui-in-use"), ...parts);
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
      const [holderLists, mayDelete] = await Promise.all([
        Promise.all(targets.items.map((o) => fetchAll<Summary>(this.api, `/v1/objects/${encodeURIComponent(o.id)}/ends/holders`))),
        this.deletable([...targets.items, ...holders.items].map((o) => o.id)),
      ]);
      const holderNames = new Map<string, string>();
      targets.items.forEach((o, i) => holderNames.set(o.id, holderLists[i]!.items.map((h) => h.displayName ?? h.id).join(", ")));
      const names = new Map<string, string>();
      for (const [type, list] of [["backup:Target", targets.items], ["backup:Holder", holders.items]] as const) {
        for (const o of list) names.set(o.id, text(attrsOf(o, type)["name"]) || o.id);
      }
      this.note.replaceChildren();
      this.body.replaceChildren(
        this.runsSection(rows, heads !== null, runs.truncated, runs.mode),
        this.targetsSection(targets.items, holderNames, mayDelete, names, targets.truncated),
        this.holdersSection(holders.items, mayDelete, names, holders.truncated),
      );
    } catch (e) {
      this.fail(e);
    }
  }

  private runsSection(rows: TargetRow[], fromKernel: boolean, truncated: boolean, mode: ReadMode): HTMLElement {
    const now = Date.now();
    const s = el("section", {}, el("h3", {}, this.t("backup-ui-runs")));
    s.append(el("p", {}, this.t(fromKernel ? "backup-ui-heads-kernel" : "backup-ui-heads-drone")));
    s.append(el("p", {}, this.t("backup-ui-backlog-estimate")));
    if (mode === "newest") s.append(el("p", { class: "backup-warning" }, this.t("backup-ui-no-full", { count: MAX_FALLBACK })));
    if (truncated) s.append(el("p", { class: "backup-warning" }, this.t("backup-ui-runs-truncated")));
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
      if (r.stale) box.append(el("p", { class: "backup-warning" }, this.t("backup-ui-stale")));
      if (!r.complete) box.append(el("p", { class: "backup-warning" }, this.t("backup-ui-incomplete")));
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
    return this.t(t.headSource === "kernel" ? "backup-ui-backlog-behind-upto" : "backup-ui-backlog-behind", { missing: b.missing, min: formatAge(b.minAgeMs), max: formatAge(b.maxAgeMs) });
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
              await this.reload();
            } catch (e) {
              if (e instanceof ApiError && e.error_id === "rights.denied") {
                this.note.replaceChildren(el("strong", {}, this.t("backup-ui-error")), ": ", this.t("backup-ui-delete-denied", { name: label }));
              } else {
                this.fail(e);
              }
            }
          })();
        },
      },
      this.t("backup-ui-delete"),
    );
  }

  private targetsSection(targets: ObjectView[], holderNames: Map<string, string>, mayDelete: Map<string, Deletable>, names: Map<string, string>, truncated: boolean): HTMLElement {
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
        el("td", {}, text(a["endpoint"]), " / ", text(a["bucket"]), a["prefix"] ? ` / ${text(a["prefix"])}` : "", a["virtualHost"] === true ? ` (${this.t("backup-ui-virtual-host")})` : ""),
        el("td", {}, a["plaintext"] === true ? el("strong", {}, this.t("backup-ui-plain")) : holderNames.get(o.id) ?? ""),
        el("td", {}, task["subject"] ? `${text(task["status"])}: ${text(task["subject"])}` : ""),
        el("td", {}, this.deleteCell(o.id, name, mayDelete, names)),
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

  private holdersSection(holders: ObjectView[], mayDelete: Map<string, Deletable>, names: Map<string, string>, truncated: boolean): HTMLElement {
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
          return el("li", {}, this.link(o.id, name), " ", el("code", {}, text(a["recipient"])), " ", this.deleteCell(o.id, name, mayDelete, names));
        }),
      ),
    );
    return s;
  }
}

customElements.define("backup-overview", Overview);
