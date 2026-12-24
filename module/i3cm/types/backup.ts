import { ns, indexed, unique, defaultView, iconWeight, Ref, Enum, DateTime, Int, Struct, Formatted } from "@i3cm/lib";

/**
 * A backup target: one S3-compatible bucket with Object Lock that a shipper drone writes backup
 * sets to. It carries no credentials: the operator keeps them in the drone's secret
 * `s3-credentials`, under the target's name.
 *
 * In the operator tenant a target is an instance target (`scope = "instance"`) and backs up the
 * tenants of the drone's scope, or the tenants in `tenants`. In any other tenant it is a tenant
 * target (`scope = "tenant"`) and backs up that tenant only; the drone finds it in the tenant's
 * change stream and uses it only once the operator has given it credentials matching `endpoint`
 * and `bucket`.
 *
 * What the kernel checks on write: `scope` is one of its values, `endpoint` is an http(s) address,
 * `name` is unique in the tenant. What the drone checks when it reads the target, and refuses
 * otherwise (alert `backup.config_invalid` or `backup.target_not_ready`): `name` matches
 * `[a-z0-9-]{1,40}`; `endpoint` is `https://<host name>` on port 443; `prefix` is set only in the
 * operator tenant (a tenant target always gets `<tenant id>/<name>/`); `tenants` is set only for
 * `scope = "instance"`; a target outside the operator tenant has `scope = "tenant"`; `policy` is
 * valid JSON with known keys and within the limits; at most five targets per tenant.
 */
@ns("backup")
@defaultView({ icon: "target.svg", iconRule: { attr: "scope", map: { tenant: "target-tenant.svg" } } })
@iconWeight(300)
export class Target {
  /** The target's name, `[a-z0-9-]{1,40}`; unique in the tenant. Names the entry in the drone's
   *  secret `s3-credentials` (for a tenant target `<tenant id>/<name>`). */
  @unique @indexed name!: string;
  /** `instance`: a target of the operator tenant, one chain per tenant backed up. `tenant`: a
   *  target of one tenant, only its own chain. */
  @indexed scope!: Enum<"instance" | "tenant">;
  /** Only with `scope = "instance"`: the ids of the tenants to back up; empty means every tenant
   *  of the drone's scope. */
  tenants?: string[];
  /** The address of the store, `https://<host name>` (port 443, no IP address). */
  endpoint!: Formatted<"url">;
  bucket!: string;
  /** Only in the operator tenant: the prefix of the target's keys in the bucket. */
  prefix?: string;
  /** `true`: the bucket goes into the host name (virtual-hosted style; every bucket then needs a
   *  host name of its own in the drone's egress). Missing or `false`: the bucket goes into the path
   *  (path style), the drone's default. */
  virtualHost?: boolean;
  /** `true`: write the backup sets UNENCRYPTED. Missing or `false`: encrypt them for the holders.
   *  Inverted so that an unticked box in a form never means "unencrypted"; it corresponds to
   *  `encrypt = !plaintext` in the shipper's configuration file. */
  plaintext?: boolean;
  /** Who can open the sets: the data key of each set is wrapped for these holders. */
  holders!: Ref<Holder, "targets">[];
  /** Where the store is, as shown in the set's descriptor (informative). */
  location?: string;
  /** The data processing agreement that covers the store (informative). */
  avv?: string;
  /** The target's policy as JSON text, the same keys as in the shipper's configuration file:
   *  `flush`, `binaries`, `lock`, `set` (for example `{"lock": {"days": 30}}`). Missing keys take
   *  the defaults of the drone's profile. */
  policy?: string;
}

/**
 * A holder: someone who can open the backup sets of the targets that name it. Only the public part
 * of the key is stored here; the private key never reaches the shipper or the kernel.
 */
@ns("backup")
@defaultView({ icon: "holder.svg" })
@iconWeight(200)
export class Holder {
  /** The holder's name; unique in the tenant. */
  @unique @indexed name!: string;
  /** The public `age` X25519 recipient (`age1…`). */
  recipient!: string;
}

/**
 * The record of one run of a shipper drone for one target, written by the drone in the operator
 * tenant. It is for display only: the drone keeps its working state in its volume and in the
 * target, never in objects. A run that only backed up such records writes none.
 *
 * `tenants` names the tenants whose state advanced since the drone's previous record for the
 * target; a tenant missing there keeps the state of an earlier record. A full record (`full`)
 * names every tenant of the drone's scope for the target; the drone writes one at least every 24
 * hours, so that a reader needs no record older than the newest full one. The drone deletes its
 * own records after its retention time, never the newest full one.
 */
@ns("backup")
@defaultView({ icon: "run.svg" })
export class Run {
  /** The drone's name. */
  @indexed drone!: string;
  /** The target's name (`<tenant id>/<name>` for a tenant target). */
  @indexed target!: string;
  /** When the run ended. */
  @indexed at!: DateTime;
  /** A full record: `tenants` names every tenant of the scope, advanced or not. */
  full?: boolean;
  /** The id of the target's current backup set. */
  set?: string;
  /** When the current backup set was started. */
  setStartedAt?: DateTime;
  /**
   * Per tenant whose state advanced: `shippedSeq` (the highest transaction written to the target),
   * `completeSeq` (the highest one that lies there completely, contents included), `shippedAt`
   * (the commit time of the transaction at `completeSeq`), `redacted` and `purged` (entries of
   * these kinds in the current set since it started). `headSeq` and `headAt`: the tenant's
   * highest transaction and its commit time as the drone saw them at the start of the run.
   * `name`: the tenant's name.
   */
  tenants?: Struct<{ tenant: string; name?: string; shippedSeq: Int; completeSeq: Int; shippedAt?: DateTime; redacted?: Int; purged?: Int; headSeq?: Int; headAt?: DateTime }>[];
  /** Events of the set during the run: `kind` is `new_set`, `holder_added`, `snapshot_complete` or `snapshot_incomplete`. */
  events?: Struct<{ kind: string; at: DateTime; detail?: string }>[];
  /** The alerts open at the end of the run: id (`backup.target_not_ready`, …), level (`notice`,
   *  `warning`, `alarm`), since when, and what it concerns (for `backup.target_not_ready` what is
   *  missing). */
  alerts?: Struct<{ id: string; level: string; since: DateTime; detail?: string }>[];
  /** Notes that are no alerts, such as a tenant target that waits for the operator. */
  hints?: string[];
}
