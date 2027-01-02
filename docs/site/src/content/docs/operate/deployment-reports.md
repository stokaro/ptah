---
title: Record deployments in the registry
description: Read which environment applied an OCI migration artifact from the reports that ptah migrations up attaches to it.
type: how-to
audience:
  - "platform-engineer"
readerQuestion: "How do I see in the registry which environment has applied a migration artifact?"
goal: "Label each deployment and list the reports of one artifact."
sourceOfTruth:
  - "internal/deploymentreport"
  - "internal/ocireferrers"
  - "internal/cli/migrateup"
generated: false
searchAliases:
  - "deployment report"
  - "deployment label"
overlaps:
  - /operate/oci-registry/
disposition: keep
sourceMode: command-specific
---

`ptah migrations up` accepts an OCI artifact as its migration directory. After
such a run applies migrations, Ptah tries to attach a `deployment.json` referrer
to the exact manifest digest it pulled. The reports of an artifact then say
where it has been applied.

## What a report holds

The report records:

- a generated deployment ID;
- the migration artifact digest;
- the database dialect;
- before and after versions;
- versions added to committed revision state, by key where files run under
  their positions;
- UTC start and finish timestamps;
- a `succeeded` outcome;
- the deployment label, when the run was given one.

The report schema has no fields for database URLs, hostnames, environment
values, local paths, SQL text, or credentials.

## When no report is attached

No report is attempted for a local migration directory, a dry run, a no-op run,
a failed migration, or a failed final status check. Report attachment is
best-effort: a registry failure prints a warning but does not turn a successful
migration into a failed command.

## Name the environment of a report

Environments that apply the same digest attach their reports to the same
artifact. Give each run a label, so that a reader can tell the reports apart:

```bash
ptah migrations up \
  --db-url "$DATABASE_URL" \
  --migrations-dir "$MIGRATIONS" \
  --deployment-label prod
```

The report has `"deployment_label": "prod"`, and its manifest has the annotation
`io.stokaro.ptah.deployment-label`. `ptah oci referrers --type deployment`
prints the label in a column of its own, without a fetch of each report.

A label is a lowercase letter and up to 31 lowercase letters, digits, hyphens or
underscores. Ptah refuses any other value, such as a URL, before it opens the
database. It does not take the name of the selected `--env` as a label. A run
without the flag records no label.

A typed label is refused where no report is attached: with `--skip-report`, and
for a local migration directory. `PTAH_DEPLOYMENT_LABEL` can label every run of a
job, and it refuses neither of them.

## Turn the report off

Use `--skip-report` when the registry is read-only or another system owns the
deployment record:

```bash
ptah migrations up \
  --db-url "$DATABASE_URL" \
  --migrations-dir "$MIGRATIONS" \
  --verify-sum \
  --skip-report
```

## List the reports

```bash
ptah oci referrers "$MIGRATIONS" --type deployment
```

Each line is one report. The `DEPLOYMENT LABEL` column appears when one of them
has a label. With `--format json` the label is the
`io.stokaro.ptah.deployment-label` entry of `annotations`. To read a whole
report, pass its digest to `ptah oci fetch`:

```bash
ptah oci fetch "$MIGRATIONS" --digest "$REPORT_DIGEST"
```

See [OCI registry artifacts](../oci-registry/) for the publish and pull steps.
