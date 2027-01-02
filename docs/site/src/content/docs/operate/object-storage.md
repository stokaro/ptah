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
sourceMode: oci-artifact-only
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
| `s3://` | `region`; `profile` selects a shared configuration profile; `endpoint` and `use_path_style=true` reach an S3-compatible service | The AWS SDK's default chain: environment, shared configuration and SSO, then instance or task roles |
| `gs://` | None | Application Default Credentials; `STORAGE_EMULATOR_HOST` reaches an emulator |
| `azureblob://` | `storage_account`, 3 to 24 lowercase letters and digits | `AZURE_STORAGE_CONNECTION_STRING`; else the account from `storage_account` or `AZURE_STORAGE_ACCOUNT` with `AZURE_STORAGE_KEY` or `AZURE_STORAGE_SAS_TOKEN`; else the Azure SDK's default credential chain |

When a reference names `storage_account`, the Azure connection string must
identify that account. Ptah reads `AccountName` and the account in a
`BlobEndpoint` host of the form `<account>.blob.<suffix>`. If they disagree
or neither identifies the account, Ptah stops before writing.

A repository is stored as `<path>/<repository>/blobs/sha256/<digest>` and
`<path>/<repository>/tags/<tag>`. Nothing else is written, so a bucket policy
can scope a pipeline to one repository prefix. This is not the layout Atlas
writes to a bucket, and Ptah cannot read a bucket Atlas wrote: publish each
directory again with `ptah migrations push`.

An error never repeats a query value of a reference or a request URL, so a
shared access signature pasted into a reference, or appended to a request,
does not reach a log.

## Grant the permissions

A pull reads keys, and a push also writes them. A first push reads keys that
do not exist yet, so the answer for a missing key has to be "not found":

| Provider | Pull | Push |
| --- | --- | --- |
| Amazon S3 | `s3:GetObject` on `<bucket>/<path>/*`, and `s3:ListBucket` on the bucket with an `s3:prefix` condition of `<path>/*` | Also `s3:PutObject` on `<bucket>/<path>/*` |
| Google Cloud Storage | `storage.objects.get` (`roles/storage.objectViewer`) | Also `storage.objects.create`, and `storage.objects.delete` to overwrite a moving tag (`roles/storage.objectUser`) |
| Azure Blob Storage | Storage Blob Data Reader, or a SAS with read permission | Storage Blob Data Contributor, or a SAS with read, create and write permissions |

S3 answers `403` rather than `404` for a key that does not exist when the
credential lacks `s3:ListBucket`, so every first push fails under a policy
that grants only `s3:GetObject` and `s3:PutObject`. Ptah names the missing
permission in that error.

A version tag is write-once only where the service honors the conditional
write: `If-None-Match: *` on S3 and Azure, `ifGenerationMatch=0` on Google
Cloud Storage. An S3-compatible service that ignores the header overwrites a
version tag that already exists, and the write-once guarantee is lost. Check
the service's documentation before you rely on version tags there.

## Publish and pull

```bash
ptah migrations push "s3://acme-migrations/team/app:prod?region=eu-west-1" \
  --migrations-dir ./migrations --version v20261210000000

ptah migrations pull "s3://acme-migrations/team/app:prod?region=eu-west-1" \
  --output ./pulled
```

`ptah schema push` and `ptah schema pull` take the same references for a
desired schema. With `--format json`, both pull commands report the store in
`source`. Its value is `s3`, `gs` or `azureblob` for a bucket and `oci` for
a registry or an image layout.

A version tag is created with the provider's conditional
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

On a pull, a backup serves only when the primary cannot answer: a connection
that cannot be opened or breaks, a server that closes the connection or ends
the TLS handshake before it answers, a request that times out, a name lookup
the resolver calls temporary, or a server error, 408 or 429. Every other answer
ends the read: "not found" and "access denied", a certificate that does not
verify, a credential that cannot be obtained or is refused, a host name that
does not resolve or resolves to no usable address, and a proxy that cannot be
reached. A proxy is configuration rather than an outage of the store, so a
stopped proxy fails the pull instead of moving it to a backup. So a backup never
serves a version the primary does not hold, and never hides a configuration
error.
Every layer is checked against its digest, whichever store served it.

With a backup available, Ptah waits up to 30 seconds for a response from
each store. It shortens this wait when needed to leave time for the other
stores. A shorter caller deadline or a cancellation stops the whole pull.

A backup is opened only when a pull reaches it, so a backup the machine has no
credential for does not fail a pull the primary serves. A push opens every
backup before it writes anything.

Google Cloud Storage requests that answer `408`, `429` or a server error, or
whose connection fails, are sent up to three times with a growing delay before
the store counts as unavailable. The AWS and Azure SDKs retry with their own
policies, and Ptah keeps Azure from retrying a refusal.

Every surface that reads from a backup, `ptah-compat` included, prints a
warning that names the backup and the primary's error:

```text
warning: s3://acme-migrations/team/app:prod?region=eu-west-1 was read from the backup
gs://acme-migrations-backup/team/app:prod, because the primary did not serve it: ...
```

A pull that names a backup also reports which store served it:

```text
Served by: primary
Served by: backup gs://acme-migrations-backup/team/app:prod (the primary was unavailable)
```

`--format json` carries the same as `served_by` (`primary` or `backup`) and `backup`,
the reference that was read, and `source` names the kind of store the primary
is: `s3`, `gs`, `azureblob`, or `oci` for a registry. A store found unavailable is not asked again
during the pull, so every read after the fallback came from the store the
receipt names.

## Apply from a bucket

The verbs that read a migration directory, including `migrations up`,
`migrations status`, `migrations lint` and `migrations rollout`, take a bucket
reference as `--migrations-dir`. They pull it with the same
artifact checks and integrity provenance an `oci://` source gets:

```bash
ptah migrations up \
  --db-url "$DATABASE_URL" \
  --migrations-dir "s3://acme-migrations/team/app:prod?region=eu-west-1"
```

A directory of plain `.sql` files in a bucket is not an artifact, and
`--migrations-dir` does not read one. An `atlas.hcl` project reads it through a
[`data "blob_dir"` block](../../atlas/project-config/#bucket-directory-data-source).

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
