---
title: Rollback and retire
description: Going back to the previous generation, what keeps that possible, and when it is safe to destroy the old vectors.
type: how-to
audience:
  - "application-developer"
  - "database-engineer"
readerQuestion: "How do I roll back to a previous generation and retire old vectors safely?"
goal: "Roll back to a previous generation and retire old vectors safely."
sourceOfTruth:
  - "internal/cli/inference"
  - "integration/inference_cli_e2e_test.go"
generated: false
overlaps: []
disposition: keep
---

These are two different operations and confusing them is expensive.

- **Rollback** moves the pointer back to the previous generation. Reversible.
- **Retire** destroys a generation's vectors. Permanent.

## Rollback needs three conditions

A window, a maintained generation, and a generation that is still complete.

### The window

Ask for it at cutover time:

```bash
ptah inference cutover ... --stabilize-for 24h
```

A cutover run without it leaves no rollback at all, and says so:

```text
  - no stabilization window was asked for, so nothing is keeping the previous
    generation current and there is no rollback to it
```

### The maintenance

Each `outbox` generation needs its own scheduled `catchup` while it serves
queries. A generation falls behind when writes continue and its job stops.
Keep the active schedule running and add a separate job for the previous
generation during the rollback window.

```bash
ptah inference catchup --spec previous-spec.yaml --db-url "$DB" \
  --run-id previous-run --maintain-for 1h
```

`--maintain-for` catches the generation up and extends the promise that it is
current, in one call. Put it on a schedule for the length of
the window. A window extended without a catch-up behind it is a promise nobody
kept; a catch-up whose window expired left a generation current and unusable.

It **extends** and never shortens. The recipe above renews for an hour every
hour against a window `cutover --stabilize-for 24h` opened, and a renewal that
wrote the deadline it was given would have taken twenty-three hours of rollback
eligibility away on the first run. A shorter `--maintain-for` than the window
standing is therefore safe, and it is the ordinary shape: the renewal interval
is not the window length.

### The freshness

`rollback` measures before it moves anything:

- is the generation's column still there;
- is it still being maintained;
- how many rows are stale, and how many are missing;
- is its index present and valid;
- was the cutover recent enough for the window.

A generation that drifted is refused:

```console
rollback refused:
  - 1841 rows are stale, and a rollback needs a generation that matches the source
error: rollback refused
```

That is the honest answer rather than a gap. Going back to it would be going
back to something that is not what it was.

## Doing it

```bash
ptah inference rollback --spec spec.yaml --db-url "$DB" \
  --to <previous-generation> --window 24h
```

`--spec` is the **current** specification here, as it is everywhere else. Ptah
does not measure the generation you are going back to against the file you
passed: it measures it against the specification that generation was built
from, which the registry records. The previous specification file is still
needed for `catchup`, which maintains that generation rather than asking about
it.

The pointer moves back. Your application still reads whatever column its SQL
names, so if you deployed the change that reads the new column, **redeploy the
old one** — the rollback did not do that for you.

## Retire

Retirement is not how you stop an unfinished attempt while keeping its work.
For that, use [`inference abandon`](../resume-and-recover/#end-a-superseded-run-without-deleting-its-vectors):
it permanently closes one run and releases its outbox position, but preserves
the generation and vectors. Retirement destroys them.

Retirement drops the generation's index, and by default the storage its vectors
are in. `--drop-column` defaults to **true**, and what it removes follows the
specification's `target.layout`: the vector column and the four bookkeeping
columns beside it, or — under `layout: own_table` — the relation Ptah created
for the generation, with every row in it. `--drop-column=false` keeps every
vector and reduces the run to dropping the index. For a generation whose
specification declares no index method there is then nothing left to destroy,
and the retirement is refused rather than recorded.

Dropping the relation is the one step that removes rows nothing else can put
back, so it is guarded by more than the approval. Ptah comments a relation it
creates, reads that comment back under the retirement's lock, and refuses the
`DROP TABLE` unless the comment names the generation being retired. A
specification edited to point an own-table generation at a relation you
maintain, or a restore that rebuilt the table without its comment, is refused
there with the generation left unretired — rather than in a state where the
registry says the corpus is gone and the relation says it is not.

On PostgreSQL you can also retire a generation whose table or vector columns
somebody already dropped. The plan then counts 0 rows. The retirement records
the end of the generation and releases its claim on the source's outbox.

Storage that was renamed or moved to another schema is not gone. Ptah looks for it
before it prints a plan. When it finds the storage, the retirement refuses and names
it:

- **With `layout: own_table`**, the table Ptah created is found by its comment.
- **With both layouts**, renamed columns and a renamed source table are found by
  the rows. Every row Ptah writes names its generation, so Ptah reads the string
  columns of every table that has a vector column. A table whose comments name
  only other generations is left out.
- **When only the vector column is missing**, the recorded rows still name the
  generation, and the plan counts them. Ptah then looks for a vector column that
  has the comment it writes, beside rows that name the generation.

Give the table and its columns their recorded names and schema back, and retire
again.

A copy of the table can look like storage under another name:

- **A copy with rows**, for example from `CREATE TABLE ... AS`, can stop the
  retirement, because a column in it names the generation. To keep such a
  copy, drop its `<column>_generation` column.
- **A copy without rows**, for example from `CREATE TABLE ... (LIKE ... INCLUDING
  ALL)`, takes only the column comment along. It does not stop the retirement, and
  the plan names the column.

Read that note before you approve. Ptah gives the same one for a renamed vector
column when somebody also dropped its `<column>_generation` column, because no row
names the generation then.

Ptah cannot always read the rows of a table. The role may not have the right, a row
policy may apply to it, or the server may not finish the read, for example with a
partition on a foreign server that is down. The comments then decide, because every
role can read them:

- **A column comment names the generation.** The retirement refuses and names the
  column. Give the storage its recorded name and schema back. If the table is a copy
  you keep, remove the comment, or retire over a connection that can read every row.
- **No comment names the generation.** The retirement goes on. The plan names the
  table, so you can look there before you approve.

A timeout, a canceled query or a lock on such a table says nothing about its rows.
The retirement stops with the error of the server. Run it again, and raise the
limit first when a timeout stopped it.

In outbox mode, the retirement of the last generation that reads a source removes
the triggers on it. When somebody renamed or moved the source table, the triggers
went with it. The retirement then refuses in the same way and names the table the
triggers are on.

```bash
ptah inference retire --spec spec.yaml --db-url "$DB" \
  --generation <identity> --drop-column
# refuses, prints the plan digest, then:
ptah inference retire --spec spec.yaml --db-url "$DB" \
  --generation <identity> --drop-column \
  --approve <digest> --approver "your name"
```

Retirement refuses the generation named by the active pointer. Ptah cannot
detect an application that queries a column directly. Check that every
reader has switched before retiring a generation. The same approval policy
applies as for cutover.

## When to retire

Not on the day of the cutover. The reasons to keep a generation are:

- the window in which a rollback is possible;
- an evaluation you have not run yet;
- an answer to "why did the results change" that needs both corpora.

The reasons to retire are storage and the cost of maintaining it — a generation
you keep catching up is a generation you keep paying the provider for.

A common shape: cut over with a 24-hour window, maintain it on a schedule for
those 24 hours, stop maintaining it, and retire a week later once nobody has
asked to go back.

## After retirement

There is no undo. The vectors are gone and rebuilding them means paying for the
whole corpus again.

The outbox table and its triggers belong to the source table, not to one
generation. Retirement removes that shared capture only when this was the last
non-retired outbox generation over the source. If another such generation
remains, the capture and its write-time cost remain too. See
[When the triggers go away](../migrate-a-live-table/#when-the-triggers-go-away)
for the shared-outbox behavior.
