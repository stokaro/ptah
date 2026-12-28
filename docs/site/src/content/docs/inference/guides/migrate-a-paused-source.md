---
title: Migrate a source that is not changing
description: The simpler path when writes are genuinely stopped, and what Ptah does and does not check about that claim.
type: how-to
audience:
  - "application-developer"
  - "database-engineer"
readerQuestion: "How do I migrate inference state while writes to the source table are paused?"
goal: "Migrate inference state while writes to the source table are paused."
sourceOfTruth:
  - "internal/cli/inference"
  - "integration/inference_cli_e2e_test.go"
generated: false
overlaps: []
disposition: keep
---

If nothing writes to the source during the migration, there is nothing to catch
up on. This is the cheapest path and the one with the fewest moving parts — as
long as the claim is true.

## When it applies

- A table loaded in batches, and you are running between loads.
- A read replica or a restored snapshot.
- A table behind a feature flag you turned off.
- A maintenance window in which writes are stopped.

It does **not** apply to a table that is merely quiet. "Nothing has written for
an hour" is not the same as "nothing will write", and the difference is a row
that silently keeps a vector computed from text it no longer has.

## The specification

```yaml
source:
  mutable: false
consistency:
  mode: immutable
```

For a normally writable table, stop writes first and keep them paused
through cutover. Declare the pause explicitly.

```yaml
source:
  mutable: true
consistency:
  mode: immutable
  paused: true
```

No triggers are installed, no companion table is created, and no catch-up is
needed. It is also the path a generation on YDB takes, because YDB has no row
triggers for the outbox mode to use.

## Run it

```bash
ptah inference prepare  --spec spec.yaml --db-url "$DB" --run-id "$RUN"
ptah inference backfill --spec spec.yaml --db-url "$DB" --run-id "$RUN"
ptah inference index    --spec spec.yaml --db-url "$DB" --run-id "$RUN"
ptah inference verify   --spec spec.yaml --db-url "$DB" --run-id "$RUN"
```

`catchup` is not in the sequence. Running it against this mode is refused rather
than reported as success:

```console
error: catch-up needs a consistency mode that records changes, and this
specification selects "immutable"
```

That refusal is deliberate. A catch-up that "succeeded" over a mode recording
nothing would be a run reporting itself caught up on a source it never watched.

## What Ptah checks about the claim

For `mutable: false`, `plan` reports the declaration.

```text
Consistency mode: immutable
  - the source is declared immutable, so no changes have to be accounted for
```

For `mutable: true` with `consistency.paused: true`, it reports the condition.

```text
Consistency mode: immutable
  - this requires writes to be paused for the duration, and the run refuses to declare itself ready if they are not
```

Ptah checks your declaration. It cannot stop or observe every write.
Without `paused: true` a mutable source fails the consistency check even if
the backfill finished. Run `verify` to find missing or stale vectors.

## If writes turn out to have happened

Stop writes and inspect the findings. A completed backfill has reached its
last checkpoint. Repeating it under the same run ID does not rescan the table.

If all affected rows are still in scope, use a new run ID and repeat
`prepare` and `backfill` with the same mode. Budget for embedding the whole
corpus again. Verify before cutover. A row outside `source.filter` cannot
be repaired by a scan that excludes it. Build a fresh target and verify its
coverage before switching.

If writes must continue on PostgreSQL, choose `outbox` for a **new
generation** with a separate target column. Start a new run and prepare
it before backfill so the triggers capture concurrent changes. A different
run ID alone cannot change a registered generation's consistency mode.
