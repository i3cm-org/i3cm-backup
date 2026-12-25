# Back up and restore a tenant, step by step

This page takes you through one complete backup of an instance, or of one tenant, and back again:
a snapshot written by hand to an object store, fetched, checked and restored. Use it before an
upgrade, for a restore drill, or to move a tenant. For a backup that runs all the time see
[README.md](README.md) and [drone.md](drone.md).

The steps were carried out with `v0.1.0-alpha.4`, from kernel 0.12.6 and 0.13.0-alpha.4 into
0.13.0-alpha.4, with MinIO as the store and a small amount of data; the kernel's commands ran with plain
`docker run` instead of the compose lines shown here. Large tenants were not measured.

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
  hand out the replacement, and the snapshot of that tenant never becomes complete. 0.12.7 was not
  tested.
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

Carry on in an empty directory that only you can read, on a host that reaches the kernel and the
store, with `i3cm-shipper` in the `PATH`:

```sh
umask 077; mkdir backup && cd backup
URL=https://erp.example.org          # the kernel
```

## 2. An account that may read the backup

Two credentials are needed: the token of a person with `base:operator` (`PERSON`), and the operator secret
of the kernel (`I3CM_OPERATOR_TOKEN`).

```sh
curl -sS -X POST -H "Authorization: Bearer $PERSON" -H 'Content-Type: application/json' \
     -d '{"name": "snapshot", "profiles": ["base:backupReader"], "ttl": 7}' $URL/v1/drones > reader.json
DRONE=$(jq -r .id reader.json); jq -rj .token.token reader.json > token; rm reader.json

curl -sS -X PUT -H "Authorization: Bearer $I3CM_OPERATOR_TOKEN" -H 'Content-Type: application/json' \
     -d '{"allTenants": true}' $URL/v1/operator/backup-scopes/$DRONE

curl -sS -H "Authorization: Bearer $(cat token)" $URL/v1/backup/tenants | jq '.tenants[] | {id, name, seq}'
```

For one tenant only, give its id instead: `{"tenants": ["<tenant id>"]}`. To be able to rebuild an
instance from the backup, take every tenant, the operator tenant included.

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
s3 = { endpoint = "https://s3.example.org", bucket = "i3cm-snapshot", prefix = "2026-12-26/", access_key_file = "$PWD/s3-access", secret_key_file = "$PWD/s3-secret" }
policy = { lock = { mode = "governance", days = 30 } }
EOF
i3cm-shipper init-bucket --config backup.toml --target inhouse
i3cm-shipper probe-lock  --config backup.toml --target inhouse      # "delete_refused": true
```

A store with a certificate of your own CA needs `ca_file = "/path/ca.pem"` at the top. Nothing in the
bucket can be deleted for `days`; choose the number with that in mind. A second snapshot takes a new
`prefix` and new, empty `state_dir` and `keys_dir`.

## 4. The backup

Stop what writes, people as well as drones and importers, if the backup is to hold the very last state. The
snapshot fixes the last transaction of every tenant when it begins; what comes later is not in it.

```sh
until [ "$(i3cm-shipper status --config backup.toml 2>/dev/null | jq -r '.state.cur.sealed')" = true ]; do
  i3cm-shipper once --config backup.toml --server $URL --token-file token || sleep 10
done
i3cm-shipper status --config backup.toml | jq '.state.alerts, (.state.cur.chains | map_values({shipped_seq, complete_seq, pending}))'
```

Each round reads up to 10,000 rows per tenant, so a large tenant takes many. The loop may be
interrupted and started again. If it does not come to an end, the output of `once` names the
reason. The backup is complete when `complete_seq` of every tenant has reached the `seq` of step 2,
`pending` is 0 and there is no alert `backup.snapshot_incomplete`. By hand the kernel's address must be
`https://`; on a trusted network `--insecure-http` allows `http://`.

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
`export` copied to `/srv/export` on its host:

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
backup, for good. Do a) or b) first and look at the result. Revoke tokens and stop drones
and importers of the tenant, then:

```sh
docker compose run --rm server purge-tenant acme --confirm acme
docker compose run --rm -v /srv/export:/export:ro server restore --from /export --tenant acme
```

Exit 0 means restored with every content; 1 a tenant was not restored; 8 contents were missing. The
report on standard output gives the reasons. To restore an earlier state, `fetch` it with `--until` or
`--until-time` ([restore.md](restore.md)).

## 7. Afterwards

- For a short time the tenant answers `503 tenant.syncing`, while its modules are brought up to date.
- Under its own id the tenant's tokens work again as they did at the time of the backup, also those revoked
  since: revoke them again, or restore with `--revoke-credentials`. The tokens of backup readers are
  always revoked: issue a new one before the next backup.
- Look at a few objects with content, compare counts, then set up what the backup does not hold.
- A backup that runs all the time must begin a new set after a tenant was restored in place.
- Delete `export` and `token`, end the reader's scope
  (`DELETE $URL/v1/operator/backup-scopes/$DRONE`) and keep `holder.key`, `signing.key` and `backup.toml`.
