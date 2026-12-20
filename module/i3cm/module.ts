import type { ProfileDef, PageDef } from "@i3cm/lib";

/**
 * The module `backup`: targets and holders of the application backup as objects, the records of
 * the shipper drone's runs, the drone form of the shipper, and the administration page "Backup".
 * Installed in the operator tenant, and in every tenant that keeps a backup of its own.
 *
 * `tasks` is required for the part type `tasks:Task`: when a person must act on a target, the
 * shipper drone attaches it to the `backup:Target` with the role `backup:owner` and the message in
 * `subject`, and detaches it once the cause is gone.
 *
 * No module code (no operations, hooks, carriers or schedules): the kernel checks what the types
 * declare, the drone checks the rest when it reads a target.
 */
export const module = { name: "backup", requires: ["base", "tasks"], version: "0.1.0", minKernel: "0.12.8" };

/** `backup`: targets, holders, the records of runs, and the tasks attached to targets. */
export const rooms: string[] = ["backup"];

/**
 * Profiles carry no conditions and no minus rights. Every right acts at the module's room. A task
 * attached to a target lies where the target lies, so rights on `tasks:Task` at `backup` reach it.
 */
export const profiles: ProfileDef[] = [
  /** Who sets up the backup of a tenant (the tenant administrator; in the operator tenant the
   *  operator): creates, changes and deletes targets and holders, and reads the tasks on them.
   *  Deleting an object needs `delete` on every type it carries, so `delete` on `tasks:Task` lets
   *  a target with an attached task be deleted. */
  { name: "admin", assign: "person", rights: [
    { sign: "+", art: ["read", "create", "write", "delete"], types: ["backup:Target", "backup:Holder"], room: "backup" },
    { sign: "+", art: ["read", "delete"], types: ["tasks:Task"], room: "backup" } ] },
  /** The operator in the operator tenant: what `admin` may, and reading the records of the
   *  drones' runs (the page "Backup"). */
  { name: "instanceAdmin", assign: "person", includes: ["backup:admin"], rights: [
    { sign: "+", art: ["read"], types: ["backup:Run"], room: "backup" } ] },
  /** The responsible role of the backup ("backup owner"): whoever must act when a target needs a
   *  person. Named as `role` of the task the drone attaches to a target. Reads targets, holders and
   *  records, and works on the tasks (notes, status in progress). Nobody closes a task with a
   *  role (`tasks` 0.7 and later refuse it); it ends when the drone detaches it once the cause is
   *  gone. In the operator tenant the operator holds
   *  it; a tenant decides who holds it for its own targets. */
  { name: "owner", assign: "person", rights: [
    { sign: "+", art: ["read"], types: ["backup:Target", "backup:Holder", "backup:Run"], room: "backup" },
    { sign: "+", art: ["read", "write"], types: ["tasks:Task"], room: "backup" } ] },
  /** Only for the account of the shipper drone, assigned in the operator tenant beside
   *  `base:backupReader`: reads targets and holders; creates the records of its runs in the room
   *  `backup`, reads them (a list without `read` is empty) and deletes them after its retention
   *  time; attaches, updates and detaches the task
   *  on a target. Detaching a type needs `delete` on it, so the drone may delete any
   *  `tasks:Task` in the room `backup` (profiles carry no conditions). No change or deletion of
   *  targets or holders, no change of records. */
  { name: "drone", assign: "account", rights: [
    { sign: "+", art: ["read"], types: ["backup:Target", "backup:Holder"], room: "backup" },
    { sign: "+", art: ["read", "create", "delete"], types: ["backup:Run"], room: "backup" },
    { sign: "+", art: ["read", "create", "write", "delete"], types: ["tasks:Task"], room: "backup" } ] },
];

/**
 * The administration page "Backup" (template in ui/backup.html). Level `moduleadmin`: it belongs
 * to the administration of the module. Listed for whoever reads the records of runs, which in
 * practice is the operator tenant (the drone writes them there only).
 *
 * TODO(kernel 0.13): the tenant's own page for its targets and holders under "This tenant".
 * TODO(kernel 0.13): `@displays(tasks:Task)` on `backup:Target`, so that tasks attached to targets
 * show in the lists of tasks with the target's fields; kernel 0.12.8 does not know `@displays`.
 * TODO(@signals, once the kernel has it): map states to signal classes, not colours. Intended:
 * an open alert of level `warning` or `alarm` → `warning` (needs action); `notice` and a run
 * without alerts → no signal (the calm normal state). This needs the level as an enumeration
 * (today `alerts` is a list of records with the level as text).
 */
export const pages: PageDef[] = [
  { name: "overview", level: "moduleadmin", title: "Backup", titleKey: "backup-page-overview",
    requires: { may: { art: "read", type: "backup:Run", room: "backup" } } },
];

export { Target, Holder, Run } from "./types/backup";
