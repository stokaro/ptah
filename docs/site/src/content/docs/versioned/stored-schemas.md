---
title: Check drift without a shadow database
description: Store the schema of each version when you push a migration directory, so that a drift check compares the database with it and replays nothing.
type: how-to
audience:
  - "platform-engineer"
readerQuestion: "How do I check a database for drift when the job has no second server?"
goal: "Publish a migration directory with its schemas and check a database against them."
sourceOfTruth:
  - "internal/storedschema"
  - "internal/cli/internal/schemacapture"
  - "internal/cli/migrationspush"
  - "internal/driftgate"
generated: false
searchAliases:
  - "expected schema"
  - "drift without dev database"
overlaps:
  - /versioned/drift/
disposition: keep
sourceMode: command-specific
---

[`ptah migrations drift`](../drift/) replays the applied migrations on a shadow
database to learn which schema they produce. A job that checks a production database
can avoid the second server when the directory comes from a registry or a bucket:
the push replays the directory once and stores the schema of each version in the
artifact.

`--migrations-dir` of the push accepts a local directory. The check accepts an
`oci://`, `ecr://`, `s3://`, `gs://` or `azureblob://` reference to what the push
published.

## Store the schemas at the push

```bash
ptah migrations push oci://ghcr.io/acme/app-migrations:v1 \
  --migrations-dir ./migrations \
  --store-schemas --shadow-db docker://postgres/17/dev
```

The shadow database has to be the same engine as the databases you check, with the
same capabilities. Use the same major version. It must be empty, and it is emptied
again after the replay. A replay refuses some SQL on a server that Ptah did not
start, such as `CREATE FUNCTION`. A `docker://` database runs it, and so does
[`--trust-replay-sql`](../../concepts/database-urls-and-dev-databases/#sql-you-trust).

Without `--schemas` the stored schemas cover what the shadow URL selects: every
schema of the database, or the one in its `search_path`. Name the schemas with
`--schemas` when your checks name them.

## Check a database

```bash
ptah migrations drift --db-url "$DATABASE_URL" \
  --migrations-dir oci://ghcr.io/acme/app-migrations:v1
```

The report says where the expected schema came from, and the JSON report has it in
`check.expected_schema` as `stored` or `replayed`:

```text
Dialect: postgres
Revision table: "public"."schema_migrations"
Current version: 3
Expected schema: stored with the migration directory
Pending migrations: 0

No drift: the database matches the schema its 3 applied migrations produce.
```

`ptah migrations up --check-drift` uses the stored schemas in the same way.

`--shadow-db` always asks for a replay, also where a schema is stored. The `dev_url`
of a project does not: it is used only when no stored schema fits.

## When a stored schema is not used

A stored schema is used only where a replay would give the same answer. The check
needs a shadow database when one of these conditions does not hold, and its message
says which one:

- The applied migrations are the ones the push replayed, with the same SQL. A
  database that is some versions behind is fine, because each version has its schema.
- The same build of Ptah wrote the stored schemas and runs the check. Another
  version can read more of a database, and a stored schema cannot tell which part it
  lacks. Push the directory again after an upgrade of Ptah.
- For an engine of a [provider](../../extend/executable-providers/), the push and the check run
  the same provider executable. A provider for another platform is another one.
- The server of the database has the capabilities of the shadow database.
- The check compares the schemas that the push stored.

Without a shadow database such a check stops with exit status 2. It never reports a
database as clean.

A directory with a [checkpoint](../checkpoints/) stores the
schemas of both histories: a database that ran every migration, and one that the
newest checkpoint started. Repeatable migrations are part of the last version only,
so a database with applied repeatable migrations needs the last version.

Schemas cannot be stored for SQL Server, where the collation of the database decides
which names are equal. The push refuses it.

## From ptah-compat

`ptah-compat migrate push` stores the schemas when
[`PTAH_ATLAS_STORE_SCHEMAS=1`](../../reference/extension-variables/#ptah_atlas_store_schemas)
is set, and uses the dev database for the replay. `migrate drift` and the drift check
of `migrate apply` read them through an `atlas://` or `oci://` directory. They need
no `dev` database then.

## What the artifact holds

The schemas are one compressed file in a layer of its own. It is not part of the
migration directory: `ptah migrations pull` does not write it. It describes the
objects of the schema as the migrations do, holds no rows, and has no address or
password of the shadow database.

A Ptah release that does not know the layer refuses the whole artifact, also for
`ptah migrations up`:

```text
unexpected OCI artifact type: file "ptah-schemas.json.zst"
```

Upgrade every Ptah that reads the repository before the first push with
`--store-schemas`. That includes the runner image of a Kubernetes operator and the
images of your jobs.
