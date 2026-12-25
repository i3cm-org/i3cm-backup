# A tenant's own backup

Every tenant of an instance is in the operator's instance backup, in a chain of its own, and can
be restored alone. Beside that, a tenant can have a backup of its own: a target that receives only
that tenant's changes, under holders of the tenant's choosing.

## What a tenant backup is

- A target with `scope = "tenant"` and the tenant's id. It has its own sets, its own holders (or
  is plain, by the tenant's choice) and its own retention.
- It holds the same entries as the instance backup holds for that tenant, under a data key of its
  own. The running instance holds the key of the current set (as it holds the live data anyway);
  replaced sets can be opened by the listed holders only.
- A tenant's holder can fetch it: `fetch` against the tenant's target with one of their keys. The
  restore itself runs on an instance, by its operator: it needs an instance whose modules are
  installed in the same or newer versions. A tenant target holds no instance-wide data.

## How a tenant gets one

**With the module `backup`** installed in the operator tenant and active in the tenant, and the
tenant in the drone's scope:

1. The tenant's administrator (profile `backup:admin`) provides a bucket with Object Lock, creates
   holder keys on machines of their own (`i3cm-shipper holder-keygen`), and creates the
   `backup:Holder`s and a `backup:Target` with `scope = "tenant"` in the tenant's room `backup`.
   `prefix` stays empty: the backup lies below `<tenant id>/<name>/`.
2. They hand the operator the credentials for the bucket, which may add objects and extend
   retention but not delete (the exact list is in
   [shipper/README.md §11](../../shipper/README.md#11-store-permissions-and-state-files)).
3. The operator puts them into the drone's secret `s3-credentials` under `<tenant id>/<name>`, with
   the same endpoint and bucket, and allows the host on the way out. Until then the target waits.

A holder linked later is added to the running set. A holder unlinked, or a change of `plaintext`,
takes effect with the next set. After a change of endpoint or bucket the target waits until the
operator's entry follows, then a new set begins there. Limits and names:
[module/README.md](../../module/README.md).

**Without the module in the operator tenant**, the operator adds the target to the drone's settings
or, for a shipper run by hand, to its configuration file
([../operator/configuration.md](../operator/configuration.md)); the administrator hands over
bucket, credentials and the holders' recipients.

**Erasure.** Erased data leave the backup with a new set. It begins when `set.generation` in the
target's `policy` is raised, or by age with `set.max_age`, at most once a day. Retiring old sets is done by whoever holds the bucket's administrator credentials
([../operator/sets-and-erasure.md](../operator/sets-and-erasure.md)).

## What the tenant does not see yet

Records of runs and tasks lie in the operator tenant only. The tenant's administrator sees nothing
of the backup's state in the tenant: ask the operator, or check
the bucket with `watch` or `sets`. Both need a configuration file that names the target, with read
access to the bucket and the drone's public signing key in `trusted_heads_keys`; the operator can
give you the key.
