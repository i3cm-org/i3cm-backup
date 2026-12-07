# What the shipper reads

## On `main`: the journal stand-in

The shipper reads a change journal of the shape of a kernel draft, in one of two forms:

- **PostgreSQL** (`[source] kind = "pg"`): tables `journal_head`, `journal`, `journal_event`, `blob`
  and, if present, `journal_gap`; it writes its watermarks back into `journal_target` and
  `journal_ack`. For a new set it calls the base cut functions `journal_base_rows(chain)` and
  `journal_base_refs(chain)` in one read-only snapshot. `i3cm-shipper init-pg` creates these
  tables; `mock` fills them; the acceptance bench has a fuller stand-in in PL/pgSQL
  (`abnahme/sql/journal.sql`) that records every change of a small business schema by triggers.
- **A directory in the exchange format** (`kind = "dir"`): see [formats.md](formats.md).

Released kernels do not have this journal. It is kept on `main` because the bench and the tests
are built on it, until the source below replaces it.

## For kernel 0.12: the kernel's backup routes (in progress)

Kernel 0.12 numbers the transactions of each tenant without gaps, in commit order, and offers
them to an account with the right `backup`:

| Route | Gives |
|---|---|
| `GET /v1/backup/tenants` | The tenants the account may read, with their highest number |
| `GET /v1/backup/tenants/{id}/changes?after=N&maxRows=M` | The changed rows of whole transactions after number N, in order, as NDJSON; a transaction always comes whole |
| `GET /v1/objects/{id}/content?at=…&tenant=…` | The bytes of a content, through the normal download path, by the link a change row names |

What follows for the shipper:

- **Position.** It keeps, per tenant and target, the last number it has written; the kernel
  stores nothing about it and acknowledges nothing. Several shippers can read the same instance,
  each with its own position and targets. A shipper on an empty target starts at 0: a full backup.
- **Account.** The shipper runs as a drone with a backup credential of its own; one token may
  cover several tenants. Proposed, not yet confirmed: an ordinary account in the operator tenant
  with the right `backup` and a scope of tenants set by the operator.
- **Contents only by download link.** The shipper never asks for a content by its hash and never
  builds links itself; hashes do not appear in addresses or logs.
- **Deployment.** `i3cm-start` starts the drone with its token, data volume and the network names it
  may reach.
- **Erased and redacted data.** What the kernel has erased is no longer delivered. A redaction is
  a new transaction with a new number; the change rows say what was redacted.
- **Detecting a rolled-back source.** A source restored to an earlier state reuses numbers; the
  shipper must compare what it stored with what the source now says before it continues. How it
  does so reliably is not yet fixed.
- **Not yet fixed** with the kernel: the field names of the change rows, the link to the
  replacement content of a redaction, and the exact input of the kernel's restore.

Building against these routes starts once the kernel step that provides them is merged. For tests
without a kernel, the shipper's `mock` is to serve the three routes; the bench's journal stand-in
is then dropped and the bench runs against the real kernel. Large contents are to be streamed
(**planned**); on `main` the shipper holds segments, bases and contents in memory whole.
