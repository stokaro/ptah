---
title: Production rollout
description: Ordering the steps, the evidence to keep, and the decisions to take before rather than during.
type: how-to
audience:
  - "application-developer"
  - "database-engineer"
readerQuestion: "How do I order and verify a production inference migration?"
goal: "Order and verify a production inference migration."
sourceOfTruth:
  - "internal/cli/inference"
  - "integration/inference_cli_e2e_test.go"
generated: false
overlaps: []
disposition: keep
---

A production generation change is the same commands in the same order. What
differs is what you decide beforehand and what you keep afterwards.

## Decide before you start

**The window.** How long do you want a rollback to be possible? That number goes
in `--stabilize-for`, and it commits you to catching up the previous generation
for that long.

**Who approves.** `policy.require_exact_approval: true` means a cutover needs a
digest-bound approval. `--approver` is recorded on the run and in the published
evidence.

**The evaluation gate.** What retrieval quality would make you stop? Put it in
the command rather than in a judgment call at 2am:

```bash
ptah inference evaluate --spec spec-v2.yaml --db-url "$DB" \
  --corpus corpus.yaml \
  --baseline <previous-generation> --baseline-spec spec-v1.yaml \
  --max-ndcg-regression 0.02 --min-recall 0.9 --require-every-case
```

The corpus file is described in
[Evaluation corpus reference](../../reference/evaluation-corpus/).
**When the application changes.** Cutover and deploy are two steps and you order
them. See
[Migrate to another model](../../guides/migrate-to-another-model/#then-change-your-application).

## A rollout that has worked

```bash
# 0. Put the proposal on the record, before anything is built.
ptah inference plan     --spec spec-v2.yaml --db-url "$DB" \
  --publish-evidence oci://registry.example.com/search-evidence:release

# 1. Build, on a schedule that fits the provider budget.
ptah inference prepare  --spec spec-v2.yaml --db-url "$DB" --run-id "$RUN"
ptah inference backfill --spec spec-v2.yaml --db-url "$DB" --run-id "$RUN" \
  --batch-inputs 64 --batch-rows 500
ptah inference catchup  --spec spec-v2.yaml --db-url "$DB" --run-id "$RUN"
ptah inference index    --spec spec-v2.yaml --db-url "$DB" --run-id "$RUN"

# 2. Measure. Both the deterministic checks and the retrieval quality.
ptah inference verify   --spec spec-v2.yaml --db-url "$DB" --run-id "$RUN" \
  --attach-to oci://registry.example.com/search-evidence:release
ptah inference evaluate --spec spec-v2.yaml --db-url "$DB" \
  --corpus corpus.yaml --baseline <previous> --baseline-spec spec-v1.yaml \
  --max-ndcg-regression 0.02

# 3. Drain the last changes immediately before cutting over.
ptah inference catchup  --spec spec-v2.yaml --db-url "$DB" --run-id "$RUN"

# 4. Cut over, with a window.
ptah inference cutover  --spec spec-v2.yaml --db-url "$DB" --run-id "$RUN" \
  --approve <digest> --approver "your name" --stabilize-for 24h \
  --attach-to oci://registry.example.com/search-evidence:release
```

Step 3 is the one that gets skipped. A verification from four hours ago passed
against a source that has moved since; running catch-up immediately before the
cutover is what keeps the gap small.

## Keep the previous generation alive

For the length of the window, on a schedule:

```bash
ptah inference catchup --spec spec-v1.yaml --db-url "$DB" \
  --run-id "$PREVIOUS_RUN" --maintain-for 1h
```

Every hour, for 24 hours. Stop, and the window elapses over a generation that
drifted — `rollback` will refuse it, correctly.

## Keep the evidence

`--publish-evidence` writes a record to an OCI registry, where the rest of Ptah's
evidence already lives:

- the **release** record, from `plan`, carries what the change proposes: the
  generation, the digest of the document that proposed it, what it replaces, and
  whether it can be rebuilt;
- the **verification** record carries the findings whole, not a verdict, plus
  what the run did not measure;
- the **cutover** record carries the plan digest the approval bound to, the
  approver, the verification it cited, and the watermark the source had been
  accounted for up to — the generation identity says how a vector was computed,
  and that says which source state was;
- the **rollback** record carries what made going back possible: whether the
  generation returned to was still being maintained, when its freshness was last
  measured, and what that measurement found. It is separate from a cutover
  because "why did the corpus change" and "why did we go back" are different
  questions;
- the **retirement** record names the objects that were destroyed and how many
  vectors went with them. It is the only one whose subject cannot be inspected
  afterwards, which is why it names them rather than counting them.

`--attach-to` names the release a verification or a cutover is about, and
publishes the record into that release's repository as a referrer of it. Step 0
above is what the two later steps attach to. Attached rather than tagged, because
evidence accumulates: a generation gets one release and several verifications,
and finding them by remembering a tag for each is how a record goes missing.

There is no step 0 in some pipelines, and that is allowed. A verification with no
release to attach to is published on its own, addressed by its own digest — it is
the record somebody wants most, and requiring a subject would have taken it away
from every operator without a registry at plan time.

Six months later the question is not whether it passed — the pointer answers
that — but what it said. A record holding one boolean cannot be re-read into an
answer.

Without a registry, `--evidence-file <path>` writes the same record as JSON. The
bytes are identical, so what you keep locally is what you would have fetched —
which is the destination for a first migration, for a CI job that runs before
anything is published, and for a team with no registry at all.

What a lost record means depends on the verb, and the two answers are worth
knowing before a pipeline reads an exit code. Where the verb already did
something — `verify` measured, `cutover` moved the pointer, `retire` destroyed a
corpus — a record that could not be left is reported and the verb still succeeds:
failing there would report a run that did not do what it did, and a registry
nobody can reach is not a fact about the generation. Where the record IS the
effect, on `plan`, the verb fails. `plan` writes nothing else, so a `plan
--publish-evidence` or `plan --evidence-file` that left no record did nothing,
and exiting 0 would tell the pipeline it had released what the next environment
is about to promote.

Both destinations are attempted whatever the other did, and a run that lost both
fails once, naming both.

## Promote one release through environments

`plan --publish-evidence` writes the release, and the release carries the
specification it was built from. Every specification-led verb takes `--release`
in place of `--spec`, so development, staging and production run one document
rather than three copies of it. The store-only `abandon` verb needs neither:

```bash
# Once, from the machine that holds the file.
ptah inference plan --spec spec-v2.yaml --db-url "$DEV" \
  --publish-evidence oci://registry.example.com/search-embeddings:release

# In each environment afterwards. No file, and no ConfigMap to keep in step.
ptah inference plan     --release "$RELEASE" --db-url "$STAGING"
ptah inference prepare  --release "$RELEASE" --db-url "$STAGING" --run-id "$RUN"
```

Address it by digest where it matters. A tag works, and what it resolved to is
printed on standard error — a promotion whose record kept only the tag says two
environments agreed without establishing that they did.

Each environment produces its own run, verification and cutover records against
the same release identity, and `ptah inference describe --release "$RELEASE"`
reads the whole specification back without a database.

An air-gapped environment takes the same flag over a directory:
`ptah oci copy oci://... oci-layout://./release` on one side of the gap, carry
the directory across, and `--release oci-layout://./release` on the other.

A producer with no registry at all writes the directory directly.
`--publish-evidence oci-layout://./release` publishes the record and the
specification beside it, which is what makes the result a release rather than a
report: `--evidence-file` writes `release.json` alone, and a release is runnable
elsewhere because it carries the document too. The copy above stays the right
shape when a registry exists on one side, and is no longer the only way to reach
a directory.

## Gate a deployment on the state

`ptah inference status --require-ready` exits 1 until the generation is verified
and ready to cut over, and 0 when it is. Use a CI step or a Job before
rollout. A check in every application pod could block restarts whenever a
source change is waiting for catch-up.

It does not wait for the approval, which is reported separately with the digest
to approve — a gate that waited for a signature given in the same breath as the
cutover would never open. See
[Run in Kubernetes](../../guides/run-in-kubernetes/).

## What to watch after the cutover

- **Search latency.** A new index with different parameters behaves differently
  under load than it did in your evaluation.
- **Result quality complaints.** The evaluation measured the questions you wrote;
  your users ask different ones.
- **Catch-up lag.** Schedule `catchup` for the active `outbox` run as long
  as the application searches it. Alert on failures and rising backlog.
  Run a separate job for the previous generation during the rollback window.

## Retiring

Not on the day. See
[Rollback and retire](../../guides/rollback-and-retire/#when-to-retire) — the
common shape is to stop maintaining after the window and retire a week later,
once nobody has asked to go back.
