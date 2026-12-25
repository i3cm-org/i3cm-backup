# Back up and restore a tenant, step by step

This page takes you through one complete backup of an instance, or of one tenant, and back again:
a snapshot written by hand to an object store, fetched, checked and restored. Use it before an
upgrade, for a restore drill, or to move a tenant. For a backup that runs all the time see
[README.md](README.md) and [drone.md](drone.md).

The steps were carried out with `v0.1.0-alpha.4`, from kernel 0.12.6 and 0.13.0-alpha.4 into
0.13.0-alpha.4, with MinIO as the store and a small amount of data; the kernel's commands ran with plain
`docker run` instead of the compose lines shown here. Large tenants were not measured.

Words used here: a **set** is one backup in the store; a **holder** is someone whose key can open it; a
**drone account** is an account for a program; a set is **sealed** when nothing more is written to it.

## Read this first

- **For the way back from a failed upgrade, take a dump of the whole instance as well.** Stop the
  kernel, then save the database (`pg_dump`), the data directory and the modules directory
  together, as the kernel's documentation describes under
  [Backups](https://github.com/i3cm-org/i3cm-base/blob/main/docs/operator/tokens-backup-fuse.md#backups).
  Going back to an older kernel means restoring that dump. This backup is the second line: it
  brings back tenants, not an instance.
- **What this backup does not hold:** generators and their templates, module packages, credentials for
  third-party systems, the volumes and secrets of drones, the instance's own secrets. After a
  restore from it these are set up again by hand. The full list is in the kernel's documentation
  under *What a backup holds and what it does not*.
- **A restore never overwrites.** A tenant whose id or name exists in the instance is refused
  (`restore.tenant_exists`, exit 1). There are three ways: into an instance without it, as a copy under
  a new name, or in its place after it was removed for good ([step 6](#6-restore)).
- **The kernel you restore into must be the same version or a newer one,** with the modules the
  tenant used installed in the same or a newer version. A backup taken after an upgrade does not go
  back into the older kernel.
- **Kernel version of the source.** 0.12.8 or later is supported. Kernel 0.12.6 works with one
  exception: when content was redacted with a replacement (`i3cm-server redact`), it does not
  hand out the replacement, and the snapshot of that tenant never becomes complete. 0.12.7 has
  that fixed but was not tested.
- **Space:** the store and the directory `export` each take about as much as the contents of the tenants, and so
  does the instance restored into. `export` is plain text: treat it like the database and delete it
  afterwards.

## 1. The program

There is no published build yet. Build it from the tag, on a build host with Docker or Podman, and copy the
one static program out of the image:

```sh
git clone --branch v0.1.0-alpha.4 https://github.com/i3cm-org/i3cm-backup
docker build -t i3cm-shipper i3cm-backup/shipper
c=$(docker create i3cm-shipper /i3cm/i3cm-drone) && docker cp "$c:/i3cm/i3cm-drone" ./i3cm-shipper && docker rm "$c"
./i3cm-shipper --version
```

The program runs on the processor architecture it was built on (x86-64 or ARM64).

Carry on in an empty directory that only you can read, on a host that reaches the kernel and the
store, with `i3cm-shipper` in the `PATH`:

```sh
umask 077
DIR=snapshot-$(date +%F)             # new for every backup
mkdir "$DIR" && cd "$DIR" || echo "STOP: $DIR exists already"
URL=https://erp.example.org          # the kernel
```

**One directory and one `prefix` in the store hold exactly one snapshot.** Repeated in a used directory
or with a used prefix, step 4 ends at once and leaves you with the old backup.

## 2. An account that may read the backup

Two credentials are needed: the token of a person who is administrator of the operator tenant and holds
`base:operator` (`PERSON`; `i3cm-server create-token <operator tenant> <login> --ttl 1` prints one), and
the operator secret of the kernel (`I3CM_OPERATOR_TOKEN`).

```sh
curl --fail-with-body -sS -X POST -H "Authorization: Bearer $PERSON" -H 'Content-Type: application/json' \
     -d "{\"name\": \"$DIR\", \"profiles\": [\"base:backupReader\"], \"ttl\": 7}" $URL/v1/drones > reader.json \
  && jq -r .id reader.json > drone-id && jq -rj .token.token reader.json > token && rm reader.json \
  || echo "STOP: no account, see reader.json"

curl --fail-with-body -sS -X PUT -H "Authorization: Bearer $I3CM_OPERATOR_TOKEN" -H 'Content-Type: application/json' \
     -d '{"allTenants": true}' $URL/v1/operator/backup-scopes/$(cat drone-id) || echo "STOP: no scope"

curl --fail-with-body -sS -H "Authorization: Bearer $(cat token)" $URL/v1/backup/tenants > tenants.json
jq -c '.tenants[] | {id, name, seq}' tenants.json
```

**The last command must list every tenant you want to back up.** An empty list means that the scope is
missing; a snapshot begun now would be empty. For one tenant only, give its id instead: `{"tenants": ["<tenant id>"]}`. To be able to
rebuild an instance from the backup, take every tenant, the operator tenant included.

## 3. Keys and configuration

```sh
i3cm-shipper holder-keygen  --out holder.key  > holder.pub      # opens the backup
i3cm-shipper signing-keygen --out signing.key > signing.pub     # signs it
```

**Keep a copy of `holder.key` away from this host now.** Without it nobody can read the backup.

Put the store's credentials into the files `s3-access` and `s3-secret`, without a line end, and write
`backup.toml`:

```sh
cat > backup.toml <<EOF
instance = "erp"
mode = "snapshot"
state_dir = "$PWD/state"
keys_dir = "$PWD/keys"
signing_key_file = "$PWD/signing.key"
trusted_heads_keys = ["$(cat signing.pub)"]

[[target]]
name = "inhouse"
holders = ["$(cat holder.pub)"]
s3 = { endpoint = "https://s3.example.org", bucket = "i3cm-snapshot", prefix = "$DIR/", access_key_file = "$PWD/s3-access", secret_key_file = "$PWD/s3-secret" }
policy = { lock = { mode = "governance", days = 30 } }
EOF
i3cm-shipper init-bucket --config backup.toml --target inhouse      # only for a new bucket
i3cm-shipper probe-lock  --config backup.toml --target inhouse      # "delete_refused": true
```

A store with a certificate of your own CA needs `ca_file = "/path/ca.pem"` at the top. Nothing in the
bucket can be deleted for `days`, and after that nothing protects the snapshot any more: its lock is not
renewed. Choose the number with both in mind.

## 4. The backup

Stop what writes, people as well as drones and importers, if the backup is to hold the very last state. The
snapshot fixes the last transaction of every tenant when it begins; what comes later is not in it.

```sh
sealed() { i3cm-shipper status --config backup.toml 2>/dev/null | jq -e '.state.cur.sealed' >/dev/null; }
until sealed; do
  i3cm-shipper once --config backup.toml --server $URL --token-file token || true
  sleep 2
done
```

Each round prints a line and reads up to 10,000 rows per tenant, so a large tenant takes many. The loop may
be interrupted and started again. **It does not end by itself when something is missing.** If the lines show
errors, or a `pending` that stands still over many rounds, stop it and look at

```sh
i3cm-shipper status --config backup.toml | jq '.state.alerts, .state.cur.chains'
```

No chains at all: the kernel was not reached or lists no tenant; `once` says which and ends with exit 1. Check
`URL` and step 2. A `pending` above 0 that does not change: the kernel does not hand out that many contents.

Sealed does not yet mean complete. This compares the backup with the list of step 2:

```sh
i3cm-shipper status --config backup.toml | jq -e --slurpfile want tenants.json '
  .state.cur as $c | ($want[0].tenants | map(select(.purged | not)))
  | length > 0 and $c.sealed
    and all(.[]; ($c.chains[.id].complete_seq // -1) >= .seq and $c.chains[.id].pending == 0)' >/dev/null \
  && i3cm-shipper status --config backup.toml \
     | jq -e '[.state.alerts[]? | select(.id == "backup.snapshot_incomplete")] == []' >/dev/null \
  && echo "COMPLETE" || echo "NOT COMPLETE: do not rely on this backup"
```

When you run the program yourself, as here, the kernel's address must be `https://`; on a trusted network
`--insecure-http` allows `http://`.

## 5. Fetch and check

Do this right after the backup, not only when you need it:

```sh
i3cm-shipper fetch --config backup.toml --target inhouse --identities holder.key --out export
i3cm-shipper verify-export --complete export
```

`fetch` must report `"ok": true` and exit 0, `verify-export` must print `ok`. `--tenant <id or name>`
fetches one tenant of several. `fetch` needs the files of step 3, not the kernel.

## 6. Restore

`i3cm-server restore` runs in the kernel image, with the database, the data directory and the
modules directory of the instance that receives the tenant, like every other command of
`i3cm-server`. It reads the directory as uid 10001. With the compose files of the kernel, and
`export` copied to `/srv/export` on its host, in the directory of the compose file and with the same `-f` and
`-p` options as the running instance (others would mean other volumes):

```sh
chown -R 10001:10001 /srv/export
docker compose run --rm -v /srv/export:/export:ro server restore --from /export --tenant acme
```

**a) Into another or a new instance.** Install the modules first, or start with a copy of the
source's modules directory. For a new instance start the server once, so that it creates its tables, and create no
tenant. Leave `--tenant` out to restore everything, with the operator tenant.

**b) As a copy beside the original,** to look something up or as a drill. It gets a new id, and
all its tokens are revoked:

```sh
docker compose run --rm -v /srv/export:/export:ro server restore --from /export --tenant acme --as acme=acme-check
docker compose run --rm server create-token acme-check <login> --ttl 1
```

**c) In place of the original.** This removes the tenant with everything written since the
backup, for good. If the restore is refused afterwards, the tenant is gone. So go on only when all of
this holds:

- step 4 said `COMPLETE`, and both commands of step 5 passed for this very directory;
- **b) succeeded with exit 0 in this same instance,** and you have looked at the copy;
- you have the dump of the whole instance.

Revoke tokens and stop drones and importers of the tenant, then:

```sh
docker compose run --rm server purge-tenant acme --confirm acme
docker compose run --rm -v /srv/export:/export:ro server restore --from /export --tenant acme
```

Keep `export` until you have looked at the restored tenant. Exit 0 means restored with every content; 1 a tenant was not restored; 8 contents were missing. The
report on standard output gives the reasons. To restore an earlier state, `fetch` it with `--until` or
`--until-time` ([restore.md](restore.md)).

## 7. Afterwards

- For a short time the tenant answers `503 tenant.syncing`, while its modules are brought up to date.
- Under its own id the tenant's tokens work again as they did at the time of the backup, also those revoked
  since: revoke them again, or restore with `--revoke-credentials`. When the operator tenant is restored, the
  tokens of backup readers are revoked: issue new ones.
- Look at a few objects with content, compare counts, then set up what the backup does not hold.
- A backup that runs all the time must begin a new set after a tenant was restored in place.
- Remove a copy made in b) when you are done with it. Read the name twice, the same command removes the
  original: `docker compose run --rm server purge-tenant acme-check --confirm acme-check`.
- Delete `export`. End the reader's scope
  (`curl -X DELETE -H "Authorization: Bearer $I3CM_OPERATOR_TOKEN" $URL/v1/operator/backup-scopes/$(cat drone-id)`),
  revoke its token and delete the file `token`.
- Keep `holder.key`, `backup.toml`, `signing.key` and the store's credentials: a later `fetch` needs them.
