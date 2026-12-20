# i3cm-backup

Due to limitations in my Claude plan, work on the next milestone is paused: this repo contains the current implementation plus the spec and decisions for the next milestone; its implementation will be delivered soon.

**i3cm brings agentic work to systems of record.** AI agents are fast, flexible and productive. Business software has to be traceable, true to its data and reliable. i3cm joins the two. Every change is a transaction and creates a new version, nothing is overwritten, and every state can be traced and restored. That makes it safe to let agents work directly on the data a business depends on. The same base scales from one person's knowledge store to replacing an ERP.

**Agents work the way they already do.** Today's agents are at home with Unix tools and file systems: `ls`, `cat`, `grep`, `find`, editors and pipes. i3cm meets them there instead of inventing a protocol of their own. The data appears as a file system, and Unix tools read and write it, with the same rights and the same versioning as the API. Agents need no adapter and no training on a new interface, so they work at full speed; our current tests confirm this.

**From notes to an application — if you want one.** Agents like to work in plain Markdown files: notes, decisions, task lists. In i3cm such a working folder is data from the first line — every file is an object with a type and a history — and it can stay that way: flexible, changed by agents and people as the work requires. When a way of working has proven itself, it can be turned into an application with rights, checks and a user interface, while the files remain the same objects. An existing wiki is brought in with one tool, and a mere pile of documents is first turned into such a wiki the way agents already do well.

**Quickstart.** One command starts i3cm on your machine: `podman run --rm -it -v $XDG_RUNTIME_DIR/podman/podman.sock:/run/podman.sock ghcr.io/i3cm-org/i3cm-start:<version> up single`. Details, Docker, macOS and Windows, and the start prompts for agents are in [i3cm-start](https://github.com/i3cm-org/i3cm-start) ([start prompts](https://github.com/i3cm-org/i3cm-start/tree/main/prompts)).

**Under heavy development.** i3cm is young and moves fast. Interfaces, data formats and module contracts are not stable yet, and by design they will change until 1.0. Pin exact versions and expect breaking changes.

**Built with agentic software engineering.** Agents write most of the code, tests and documentation. People set the direction, make the decisions and are responsible for the result. Agents built on other models than the one that wrote a change review it, and every design decision is recorded.

**Free as a base, open for business.** We believe that base software like this should be free: it opens up many possibilities and leaves users in control of their own systems. That is why i3cm is open source under Apache-2.0. We invite everyone to contribute general-purpose modules as open source too, and we also want specialised software on top of i3cm to be offered under commercial licenses. Apache-2.0 allows both, and its explicit patent grant protects everyone who uses or contributes to i3cm.

**Contributions welcome.** Ideas, questions, bug reports and code are all welcome. Topics where help is especially wanted are collected in the [Discussions](https://github.com/i3cm-org/i3cm-base/discussions). The [documentation](https://github.com/i3cm-org/i3cm-base/tree/main/docs) explains the concepts.

**This repository** is the application backup of [i3cm](https://github.com/i3cm-org/i3cm-base). Modules bring the business functions, such as tasks, documents and mail. The kernel provides objects, versions, rights and the interfaces for people and agents.

## What is in this repository

The application backup copies every change of an i3cm instance, tenant by tenant and in commit
order, into backup sets on S3-compatible object stores with Object Lock: encrypted with one data
key per set that several holders can open (or plain, by a switch per target), in house and out of
house, and fetches it back for the kernel's restore. It sits beside an infrastructure backup of the
database cluster and the file store, not in its place.

| Folder | What it is | State |
|---|---|---|
| [`shipper/`](shipper/README.md) | `i3cm-shipper`: writes backup sets to targets, replicates them, fetches them for a restore | built; its source interface is being changed (see below) |
| [`module/`](module/README.md) | the kernel module `backup`: targets, holders and run records as objects, profiles, the drone form, the administration page "Backup" | in progress |
| [`abnahme/`](abnahme/README.md) | `i3cm-abnahme`: acceptance bench (load, cut, reference restore, table-by-table comparison) | built, against a stand-in of the kernel |
| [`docs/`](docs/README.md) | Reference documentation: architecture, operation, formats, decisions | |

**What changes for kernel 0.12 (in progress).** The shipper on `main` reads a change journal of
the shape of a kernel draft; a PostgreSQL stand-in (`init-pg`, `mock`, `export-pg`) plays the
kernel's part. Kernel 0.12 has no such journal: it offers the changes of each tenant in commit
order through its API, numbered by the tenant's transaction sequence, and the shipper keeps its
own position per tenant. The shipper is being rebuilt as a drone that reads these routes; sets,
holders, targets, replicas and `fetch` stay. See [docs/architecture.md](docs/architecture.md).

## Building and testing

Both crates are plain Cargo projects (Rust 2024 edition). `cargo test` in each runs the unit and
flow tests; they need no database, store or network. The integration tests (`shipper/it/run.sh`,
`abnahme/it/run.sh`) start MinIO with Object Lock and PostgreSQL with Docker Compose or rootless
Podman and run the release binaries; see the READMEs of the two crates.

## License

Apache-2.0.
