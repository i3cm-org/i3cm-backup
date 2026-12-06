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

## How a tenant gets one today

On `main`, tenant targets are entries of the operator's configuration (see
[../operator/configuration.md](../operator/configuration.md)). A tenant administrator who wants one:

1. provides a bucket with Object Lock and put-only credentials for it;
2. creates holder keys on machines of their own (`i3cm-shipper holder-keygen`) and hands the
   recipients (public keys) to the operator;
3. asks the operator to add the target; the first round starts the first set.

New sets for erasure, and the retirement of old sets, follow the same steps as for the instance
backup ([../operator/sets-and-erasure.md](../operator/sets-and-erasure.md)), done by the operator on
the tenant's target.

## Planned

The tenant administrator is meant to trigger a tenant backup. **Open question:** how, for kernel
0.12. Proposed: the tenant administrator asks the operator, with the store and the holders'
recipients, as today. The alternative: target and holders become objects in the tenant, while
credentials and the scope of what the drone may read stay with the operator.
