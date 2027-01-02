---
title: Migrate a live table
description: Backfill while your application writes, then pause writes to the watched columns for the final catch-up and cutover.
type: how-to
audience:
  - "application-developer"
  - "database-engineer"
readerQuestion: "How do I migrate a table while my application continues writing to it?"
goal: "Migrate a table while my application continues writing to it."
sourceOfTruth:
  - "internal/cli/inference"
  - "integration/inference_cli_e2e_test.go"
generated: false
overlaps: []
disposition: keep
---

Your application can keep writing during the backfill. Plan a pause for the
final catch-up, verification and cutover. Include time for approval in the pause.

## The mechanism

`prepare` has two effects that matter here. It installs a companion table and two
triggers on your source, and it records a **boundary** — the point in the
database's transaction ordering that the backfill will embed the source as of.

From then on, every committed change to a source row writes a row into the
companion table **in the same transaction as the change**. That is the guarantee:
a change that committed has an event, because one transaction committed both.

```yaml
consistency:
  mode: outbox
source:
  mutable: true
```

Both lines are required. `mutable: true` says the source changes; `mode: outbox`
says how that is accounted for.

## Run it

```bash
ptah inference prepare  --spec spec.yaml --db-url "$DB" --run-id "$RUN"
ptah inference backfill --spec spec.yaml --db-url "$DB" --run-id "$RUN"
```

The backfill embeds the source as it was at the boundary. Rows inserted after it
are not in that set, and rows updated after it have vectors computed from the old
text. Both are the catch-up's work.

```bash
ptah inference catchup --spec spec.yaml --db-url "$DB" --run-id "$RUN"
```

Run it repeatedly to reduce the backlog. A pass with no work looks like this.

```text
caught up to transaction 8842: 0 changed rows, 0 tombstoned
```

The counts cover this pass only. If a pass leaves committed changes, it says so:

```text
caught up to transaction 8842: 0 changed rows, 0 tombstoned
  - 1 committed change(s) wait for an older transaction that is still open on the server; run catchup again after it ends
```

A pass reads changes up to the oldest open transaction. That transaction can
belong to another application or another database on the same server. To find it,
list the sessions that hold a transaction identity, oldest first:

```sql
SELECT pid, datname, usename, state, xact_start, query
FROM pg_stat_activity
WHERE backend_xid IS NOT NULL
ORDER BY age(backend_xid) DESC;
```

For a script, `--format json` prints the same counts. `waiting_changes` is the
number of committed changes the pass left, and `held_changes` is the part that an
open transaction holds.

A transaction can commit another change as soon as the pass finishes. Even when Ptah embeds faster than the application
writes, the backlog can grow again before cutover.

## What happens to deletions

A row deleted from the source becomes a **tombstone** rather than a deleted
target row. The tombstone is what stops a late-arriving embedding — one already
in flight when the delete happened — from recreating a row your source no longer
has.

Tombstones are counted separately in the catch-up output, and coverage
verification treats them as accounted for.

## What happens to a row you skip

`preprocessing.empty_policy: skip` means a row whose model input comes out empty
is recorded as a deliberate skip rather than embedded. Coverage counts it as
accounted for; a rollback to the generation does not treat it as a gap.

A row that *nothing* ever embedded is a real gap and is reported as one. The two
are one finding apart in the same layer, and Ptah keeps them distinct.

## Verify with the writes still running

```bash
ptah inference verify --spec spec.yaml --db-url "$DB" --run-id "$RUN"
```

Verification measures a moving target, and the consistency layer is where that
shows up: it refuses if the backfill has not finished or catch-up has not reached
the barrier. A freshness finding on a busy table is often the last few
seconds of writes — run `catchup` again and re-verify.

## Cut over

Pause inserts, deletes and updates to watched columns. Wait for in-flight
writers to finish. Stop scheduled `catchup` jobs for this run and keep writes
paused until cutover succeeds. Reads can continue.

1. Run `catchup` again until it reports no changed rows and no waiting change.
   Run `verify` and resolve any
   findings. Cutover checks the outbox again and refuses pending changes.
   It does not process them.
2. Run `cutover` without `--approve`. If approval is optional, this can move
   the pointer. If `policy.require_exact_approval` is set, check that the
   missing approval is the only blocker and review the plan digest.

   ```bash
   ptah inference cutover --spec spec.yaml --db-url "$DB" --run-id "$RUN" \
     --stabilize-for 24h
   ```

3. For an exact approval, set `DIGEST` to the reviewed digest and repeat
   the same command with the approval. If your policy requires a signature,
   use the [signed approval procedure](../../reference/commands/#cutover).

   ```bash
   ptah inference cutover --spec spec.yaml --db-url "$DB" --run-id "$RUN" \
     --stabilize-for 24h --approve "$DIGEST" --approver "your name"
   ```

4. Once the pointer moves, resume writes and schedule catch-up for the active run.

If a watched write lands during approval, start again with the final catch-up.
Even a `catchup` pass that finds no work updates the run and can invalidate
the digest. Get a fresh approval after that pass.

## Keep catching up afterwards

Schedule `catchup` for the active `outbox` run as long as the application
searches it. Cutover moves the pointer. The triggers record changes, and
only a catch-up run embeds new text or clears a deleted row's vector.
Choose an interval that meets your search freshness needs.

```bash
ptah inference catchup --spec spec.yaml --db-url "$DB" --run-id "$RUN"
```

During the rollback window, also schedule the previous run separately.

```bash
ptah inference catchup --spec previous-spec.yaml --db-url "$DB" \
  --run-id previous-run --maintain-for 1h
```

Put that on a schedule for the length of the window. Without it, the window
elapses over a generation that drifted, and `rollback` refuses it.

## When the triggers go away

`retire` removes the generation and its bookkeeping. Until then the outbox table
and its triggers stay on your source table — that is the cost of the guarantee,
and it is worth knowing it is not free.

The outbox belongs to the source **table**, not to one generation, so retiring a
generation while another still reads that table leaves it in place. The question
is asked about the source rather than the target, and about both halves of its
name: a second generation reading the same table but writing into a different
one still needs the capture, and a same-named table in another schema does not
count as a reader. `retire` says which it did, and names the source:

```text
generation 3e0df4e18980 is gone, with 3 vectors
  - the outbox is gone: its triggers, capture function and event table were the
    last thing Ptah had on public.articles
```

or, where something still needs it:

```text
  - the outbox stays: 1 other generation(s) still read public.articles
```

Which mode the generation was built with is read from the specification the
registry recorded for it, not from the file you pass to `retire`. Retiring an
outbox-built generation while holding a specification that declares `immutable`
still removes the triggers, and an `immutable` generation over the same source
is not a reader of an outbox it was never fed by.

The same fact decides how big the table gets. `catchup` removes the events every
usable live feeder reading that table has passed, so the table holds the backlog and not
the history — but a run that is behind holds its events for everyone. If that
attempt is over, `abandon` releases its floor position without deleting its
generation or vectors. `retire` remains the destructive generation-level lever,
and removes the shared outbox only after the last generation that owns it is
gone.
