---
title: Store artifacts in object storage
description: Publish, mirror and read Ptah migration and schema artifacts in an S3, Google Cloud Storage or Azure Blob Storage bucket.
type: how-to
audience:
  - "platform-engineer"
readerQuestion: "How do I keep Ptah migration and schema artifacts in a bucket instead of an OCI registry, with a backup?"
goal: "Publish an artifact to a bucket, mirror it to a backup, and apply migrations from it."
sourceOfTruth:
  - "internal/artifactstore"
  - "internal/ociartifact"
  - "internal/cli/internal/migrationsource"
generated: false
searchAliases:
  - "S3 artifacts"
  - "GCS artifacts"
  - "Azure Blob artifacts"
  - "artifact backup"
overlaps:
  - /operate/oci-registry/
disposition: keep
---

A bucket holds the same OCI artifact a registry does: the same manifest, the
same layers and the same digest. `migrations push` and `pull`, `schema push`
and `pull`, `oci copy`, the verbs that read a migration directory and the
verbs that read `--schema-file` take an `s3://`, `gs://` or `azureblob://`
reference where they take an `oci://` one, so a team without a registry can
keep migrations and desired schemas in the storage it already runs. The registry workflow itself is
described in [OCI registry artifacts](../oci-registry/).

## Choose a reference

```text
s3://acme-migrations/team/app:v1?region=eu-west-1
gs://acme-migrations/team/app:v1
azureblob://migrations/team/app:v1?storage_account=acme
s3://acme-migrations/team/app@sha256:<64-lowercase-hex-characters>
```

The first path segment is the bucket or container, the rest up to `:` or `@`
is the repository, and the selector is a tag or a manifest digest, as in an
`oci://` reference. The query carries provider parameters, never credentials:

| Scheme | Parameters | Credentials |
| --- | --- | --- |
| `s3://` | `region`; `endpoint` and `use_path_style=true` reach an S3-compatible service | The AWS SDK's default chain: environment, shared configuration and SSO, then instance or task roles |
| `gs://` | None | Application Default Credentials; `STORAGE_EMULATOR_HOST` reaches an emulator |
| `azureblob://` | `storage_account` | `AZURE_STORAGE_CONNECTION_STRING`; else the account from `storage_account` or `AZURE_STORAGE_ACCOUNT` with `AZURE_STORAGE_KEY` or `AZURE_STORAGE_SAS_TOKEN`; else the Azure SDK's default credential chain |

A repository is stored as `<path>/<repository>/blobs/sha256/<digest>` and
`<path>/<repository>/tags/<tag>`. Nothing else is written, so a bucket policy
can scope a pipeline to one repository prefix.

## Publish and pull

```bash
ptah migrations push "s3://acme-migrations/team/app:prod?region=eu-west-1" \
  --migrations-dir ./migrations --version v20261210000000

ptah migrations pull "s3://acme-migrations/team/app:prod?region=eu-west-1" \
  --out ./pulled
```

`ptah schema push` and `ptah schema pull` take the same references for a
desired schema. A version tag is created with the provider's conditional
write, so a second push of different content under the same version is
refused, as a registry refuses it. A moving tag such as `prod` is overwritten.

`ptah oci copy` moves an artifact between a registry and a bucket, in either
direction, and keeps its digest, so a digest pinned against the registry also
pins the copy.

## Mirror to a backup

`--backup` names a repository, without a tag, that receives every push after
the primary does. It is repeatable, and a backup may be another bucket, another
provider, or an `oci://` repository:

```bash
ptah migrations push "s3://acme-migrations/team/app:prod?region=eu-west-1" \
  --migrations-dir ./migrations \
  --backup "gs://acme-migrations-backup/team/app"
```

A failed backup write fails the push. A backup missing an artifact is found
out only when the primary is down, which is the moment it is needed. To
complete a backup after a failure, run `ptah oci copy` from the primary to it.

On a pull, a backup serves only when the primary cannot answer: a refused or
reset connection, a timeout, or a server error. A store that answers "not
found" or "access denied" ends the read, so a backup never serves a version
the primary does not hold. Every layer is checked against its digest,
whichever store served it.

A pull that names a backup reports which store served it:

```text
Served by: primary
Served by: backup gs://acme-migrations-backup/team/app:prod (the primary was unavailable)
```

`--json` carries the same as `served_by` (`primary` or `backup`) and `backup`,
the reference that was read. A store found unavailable is not asked again
during the pull, so every read after the fallback came from the store the
receipt names.

## Apply from a bucket

The verbs that read a migration directory, including `migrations up`,
`migrations status`, `migrations lint` and `migrations rollout`, take a bucket
reference as `--migrations-dir` or `--dir`. They pull it with the same
artifact checks and integrity provenance an `oci://` source gets:

```bash
ptah migrations up \
  --db-url "$DATABASE_URL" \
  --migrations-dir "s3://acme-migrations/team/app:prod?region=eu-west-1"
```

Object storage keeps no referrers, which an attached report needs. So
`migrations up` prints a note in place of the deployment report:

```text
Note: no deployment report was attached: s3://acme-migrations/team/app:prod?region=eu-west-1 is in object storage, which keeps no referrers
```

`migrations lint --attach` refuses a bucket source for the same reason, and
`--git-base` refuses one because an artifact has no Git history.
`migrations hash` refuses any artifact source, because an artifact is
immutable.

A desired schema is read the same way. `schema plan`, `schema apply`,
`schema compare`, `schema inspect`, `schema export`, `migrations generate` and
`migrations plan` take a bucket reference as `--schema-file`:

```bash
ptah schema apply \
  --db-url "$DATABASE_URL" \
  --schema-file "s3://acme-migrations/team/schema:prod?region=eu-west-1"
```

`migrations plan --attach` refuses a bucket source, because the plan report is
a referrer too. `schema serve` refuses any artifact source, because it re-reads
its schema on every request.

## Use object storage from atlas.hcl

`ptah-compat` reads the same storage through the `repo` block of an env:
`migration.repo` for `atlas://` migration directories and `data "remote_dir"`,
and `schema.repo` for `atlas://` desired states and `data "remote_schema"`.
See [The repo block names the storage](../../atlas/project-config/#the-repo-block-names-the-storage).
