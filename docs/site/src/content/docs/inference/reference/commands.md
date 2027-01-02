---
title: Command reference
description: Every ptah inference verb, what it does, and the flags it takes.
type: reference
audience:
  - "application-developer"
  - "database-engineer"
readerQuestion: "Which inference commands and flags does Ptah expose?"
goal: "Look up the available inference commands and flags."
sourceOfTruth:
  - "internal/cli/inference"
  - "github:stokaro/ptah-ydb-plugin"
  - "integration/inference_cli_e2e_test.go"
generated: false
overlaps: []
disposition: keep
owns:
  - cli-ptah-inference-describe
  - cli-ptah-inference-plan
  - cli-ptah-inference-prepare
  - cli-ptah-inference-backfill
  - cli-ptah-inference-catchup
  - cli-ptah-inference-index
  - cli-ptah-inference-verify
  - cli-ptah-inference-evaluate
  - cli-ptah-inference-pause
  - cli-ptah-inference-resume
  - cli-ptah-inference-abandon
  - cli-ptah-inference-status
  - cli-ptah-inference-cutover
  - cli-ptah-inference-rollback
  - cli-ptah-inference-retire
---

Each verb is a decision taken separately: none of them is implied by another.

All verbs except `abandon` take `--spec` or `--release`. Most also take
`--db-url` and `--run-id` — an identifier you choose, and how a resumed run
finds its checkpoint. `abandon` reads the generation identity from the existing
run, so it needs only the run-state database and run identifier.

`--db-url` names PostgreSQL with pgvector or an engine an executable provider
serves, such as YDB, and its scheme decides which: `postgres://`, or a
keyword/value DSN with no scheme, for PostgreSQL, and a scheme a provider
serves, such as `ydb://` or `ydbs://`, for its engine. Each verb runs the
same lifecycle on every engine; where one differs, its section says so.

A URL of an engine an installed official provider serves selects that provider.
Every verb except `probe` also takes `--provider-config`, `--provider-engine` and
`--provider-exchanges`, which select and record an executable provider as they
do for `ptah schema`; see
[Test an executable provider](../../../extend/executable-providers/). The
provider's engine must keep an embedding store.

`--release` names a published release instead of a file. The release carries the
specification it was built from, so an environment that has never seen the file
runs the same document; what a mutable reference resolved to is printed on
standard error. An `oci-layout://` directory is accepted on the same flag, which
is what an air-gapped environment has instead of a registry.

## `describe`

Reads a specification and reports what it says on its own. **It opens no
database**, and with `--spec` no connection at all -- it reads the file and
nothing else -- which is what makes it usable where every other one cannot be: writing a specification, and asking in
CI whether an edit changed the corpus. `--release` fetches the release before it
can read anything, so that form does reach a registry.

| Flag | Meaning |
| --- | --- |
| `--format` | `text` or `json` |
| `--provider-engine` | The provider engine whose provider describes the target objects |

The target objects are the engine's. With `--provider-engine`, or a
`--provider-config` that names one engine, that engine's provider describes
them. Without one, the PostgreSQL derivation describes them, and it takes
pgvector's representations alone: `vector`, `halfvec` and `sparsevec`. Describe
a YDB generation, whose representation is `float`, with
`--provider-engine ydb`.

It reports the generation identity, whether that generation can be rebuilt and
why not, what running it would send out of the database, what the consistency
mode can establish, and the objects a generation would write.

Nothing here is measured. The row count is **absent rather than zero**, because
counting needs the database and an uncounted source rendered as zero says the
disclosure is empty.

```console
$ ptah inference describe --spec spec.yaml
articles: generation 31122cc8322d44317514ca2b54f29853f1c43d19ecd3b2a1b183320ef8f5bb37
  - reproducibility: partial (provider "openai-compatible" exposes no immutable
    revision for model "text-embedding-3-small", so asking it again may answer
    with different vectors)
  - target: articles.embedding_v2 vector(1536)
  - index: articles_embedding_v2_31122cc8322d_idx using hnsw
```

The JSON form is what a CI job diffs:

```bash
ptah inference describe --spec spec.yaml --format json |
  python3 -c 'import json,sys; print(json.load(sys.stdin)["generation"])'
```

Two digests that differ mean the edit changed the corpus, and every vector will
have to be computed again.

## `probe`

Asks the embedding provider what it answers, and sends nothing from your
database. **It opens no database either**, so it runs in CI beside `describe` --
but it does open a connection, to the provider, which is the whole of what it
measures.

| Flag | Meaning |
| --- | --- |
| `--format` | `text` or `json` |
| `--provider-timeout` | How long one provider request may take |

Every fact a plan states about a provider is configured rather than measured:
the model identifier and the output dimension are what somebody typed. Until
this verb, the first thing that checked them was the backfill — which had
already sent source rows to the endpoint by the time it found the width was
wrong.

What it establishes: the endpoint answers, it accepts the credential the
specification points at, the model answers an embedding request, one input comes
back as one usable vector of finite values, the width is the one the
specification declares, a batch is answered for every input, a canceled request
stops, and a refusal arrives as a classified error.

```console
$ ptah inference probe --spec spec.yaml
text-embedding-3-small at api.openai.com, declared hosted
  - ok   reachable: the endpoint at api.openai.com answered
  - ok   authorized: the credential from env:OPENAI_API_KEY was accepted
  - ok   embeds: model text-embedding-3-small answered an embedding request
  - ok   shape: one vector of 1536 finite values for one input
  - ok   dimension: 1536 dimensions, as declared
  - ok   batch: 2 inputs answered with 2 vectors
  - ok   cancellation: a canceled request stopped rather than answering
  - ok   error shape: a refused request arrived as a classified error
```

It returns 1 when a check fails, so a pipeline can gate on it. Two fixed strings
go out and no vector comes back into the report, which is what lets it be run —
and its output pasted into an issue — before anybody has decided to send a
corpus anywhere.

What it cannot establish is whether the provider retains what you send it. That
is outside Ptah's knowledge and nothing here claims otherwise.

## `plan`

Reports what a generation change would do, and where each answer came from.
The command reads the database and creates nothing in it. A runnable plan
exits with `0`. If a blocker prevents the plan from running, Ptah still
prints it and publishes or writes any requested record, then exits with `2`.

| Flag | Meaning |
| --- | --- |
| `--current` | Expected active generation. A different pointer or a missing current generation fails the check |
| `--publish-evidence` | OCI reference to publish the release record to |
| `--evidence-file` | Path to write the release record to as JSON |
| `--plain-http` | Allow an unencrypted connection to a trusted local registry |

The plan resolves tables against the database and reports the measured
`target.active_generation`. It names the extensions the target needs as
`target.required_extensions`. A database without run state has no active
generation. Release evidence names the measured predecessor in `replaces`.
If the desired generation is already active, the plan lists no replacement
or retirement. With `own_table` it plans a separate target. Catch-up and
index steps depend on the consistency mode and index method.

`--plain-http` applies to one registry host per invocation. You can combine
that registry with a local `oci-layout://` directory. A release and an
evidence destination on different registry hosts fail this check before the
command changes the database.

Naming a destination
leaves a **release**: what the change proposes — the generation, the document
that proposed it, what it replaces, and whether it can be rebuilt — addressed by
its own digest. A verification published later attaches to it with `--attach-to`,
which is how several verifications of one generation are found without
remembering a tag for each.

Naming no destination leaves nothing behind, which is what an operator asking a
question of a specification wants.

Every fact is labeled with its provenance — `measured`, `configured`,
`inferred`, `unknown`, or `unsupported`. A fact labeled `unknown` is telling you
a decision rests on something nobody checked.

The output ends with what would leave the database: the endpoint, the model, the
columns whose text is sent, and the row count.

## `prepare`

Creates the vector column and the four bookkeeping columns beside it, installs
the change-capture mechanism, records the snapshot boundary, and creates the run.

| Flag | Meaning |
| --- | --- |
| `--run-id` | Identifier for this run (required) |
| `--worker` | Name recorded as the lease holder |

Idempotent. It does not install pgvector — `CREATE EXTENSION` is a database-wide
privileged act, and the refusal names the statement to run.

It refuses when the column you named already holds another generation, and, on
PostgreSQL, before it changes anything, when:

- a row holds a vector or a value in one of the four bookkeeping columns with no
  recorded generation, so something other than Ptah wrote it;
- a column of one of those names has another type, or the vector column another
  dimension;
- the target is a view or a materialized view, which `plan` reports without
  reading it.

`plan` reports the same conditions as blockers. An empty column of the right type
is used, and a comment you wrote on it stays. `backfill` refuses a row that
holds a vector with no recorded generation, so an application that starts writing
into the column after `prepare` is not overwritten by it. `catchup` does not
check this: once the backfill has finished, the column belongs to the generation.

On YDB it adds the five columns with `ALTER TABLE ... ADD COLUMN`, or creates
the generation's own table, and installs no change capture: YDB has no row
triggers, so a specification selecting the outbox mode is refused here, before
anything is created. It also refuses `key_fields` that are not the source
table's primary key. YDB runs a schema statement outside any transaction, so the
storage is created first and the run recorded second; a prepare stopped between
the two is finished by running it again.

## `backfill`

Embeds the source as it was at the boundary. Resumable: run it again after an
interruption and it continues from its checkpoint.

| Flag | Meaning |
| --- | --- |
| `--batch-rows` | Source rows read in one query, which bounds how long a cancellation waits |
| `--batch-inputs` | Inputs sent to the provider in one request |
| `--batch-bytes` | Largest total size in bytes of the inputs in one request. No limit by default |
| `--provider-timeout` | How long one provider request may take |

## `catchup`

Processes the source changes made since the boundary. Run it until it reports no
changed rows and no waiting change. `--format json` prints the same report as a
document.

Takes the flags `backfill` takes, and `--maintain-for` and `--format` besides.
Refused against a consistency mode that records nothing, rather than reported as success. A YDB
generation has no catch-up to run: the only mode it takes is `immutable`.

It also removes the events every usable live feeder reading that source has passed, so the
companion table holds the backlog rather than the whole migration. Nothing is
removed while a slower run still owes it, and the command names every run and
generation tied at the oldest retained position instead of leaving the table's
size unexplained. A removal that fails is reported and the command still
succeeds: the catch-up itself is already committed, and the only cost of a
failed removal is a larger table.

| Flag | Meaning |
| --- | --- |
| `--maintain-for` | After catching up, extend this generation's stabilization window by this much. Ptah refuses a negative duration before it opens the database. |

`--maintain-for` is what keeps a previous generation a way back during its
stabilization window: it catches the generation up and extends the promise that
it is current, in one command. That pairing is why `backfill` does not take it:
a window is kept true by the catch-up that moves it, so a backfill carrying the
flag would extend a promise with nothing behind it.

## `index`

Builds the vector index the specification declares and leaves it valid. On
PostgreSQL the build runs concurrently, and an invalid index left by a failed
build is dropped and built again. Ptah looks up and drops the index in
the schema of the target table, even when an index of the same name is
visible earlier on `search_path`. On YDB it is `ALTER TABLE ... ADD INDEX ...
GLOBAL USING vector_kmeans_tree`, which returns once the index holds every row;
an index whose build did not finish is dropped and built again. YDB 25.1 needs
its `EnableVectorIndex` feature flag on, and the refusal names the capability,
`vector_indexes`, and the line.

| Flag | Meaning |
| --- | --- |
| `--run-id` | Identifier of the run (required) |

A specification declaring no `index_method` has nothing to build, and this says
so rather than failing. The run still reaches its `indexed` phase: the phase
names the step, and a run left short of it could never be verified.

## `verify`

Runs the deterministic checks a cutover rests on, across five layers, and reports
what it did not measure.

| Flag | Meaning |
| --- | --- |
| `--run-id` | Identifier of the run (required) |
| `--publish-evidence` | OCI reference to publish this run's record to |
| `--attach-to` | OCI reference of the release this record is about |
| `--evidence-file` | Path to write this run's record to as JSON |
| `--plain-http` | Allow an unencrypted connection to a trusted local registry |

`--attach-to` publishes the record into the release's own repository, as a
referrer of it. That is where a referrer lands, so a run naming
`--publish-evidence` as well is refused: it would have said where the record went
twice. A verification with no release to attach to is still publishable, and is
addressed by its own digest.

An `oci-layout://` directory is accepted, so a release carried across an air gap
can be verified where it lies rather than only after it reaches a registry. A
layout records referrers in its own `index.json`, which is what a reader of the
directory discovers the record through, so a policy demanding the referrers
index is satisfied by a directory rather than refused by one.

Exits non-zero when any finding is blocking. The record is kept either way — a
verification that found something is the evidence somebody will want.

The two destinations are independent: name both and the record is written and
pushed, name neither and it is neither. A failure to keep it is reported and does
not fail the verb, because the measurement already happened.

## `evaluate`

Measures what the generation actually retrieves, against a corpus of questions
and expected answers that you write.

| Flag | Meaning |
| --- | --- |
| `--corpus` | Path to the evaluation corpus (required) |
| `--baseline` | Identity of the generation to compare against; needs `--baseline-spec` |
| `--baseline-spec` | That generation's own specification, which is what measures it |
| `--k` | How deep to look when neither the case nor the corpus says |
| `--min-recall` | Refuse below this recall; zero gates nothing and reports the number |
| `--max-mrr-regression` | Refuse when MRR falls further than this below the baseline |
| `--max-ndcg-regression` | Refuse when NDCG falls further than this below the baseline |
| `--min-exact-agreement` | Refuse when the index agrees with an exhaustive search less than this |
| `--require-every-case` | Refuse when any case produced no result |
| `--provider-timeout` | How long one provider request may take |

The numbers carry the query parameters they were taken under, because recall at
one `ivfflat.probes` setting is not comparable to recall at another.
On PostgreSQL each case uses the session's planner settings for its indexed
search. Only the exhaustive search changes them, within its own transaction.

A missing required key or a failed score threshold exits 1. A provider or
search failure on either generation exits 2, even with
`--require-every-case=false`. The command prints the candidate report, names
the failed cases and skips comparison of incomplete results.

## `pause`

Stops a run at the boundary its last checkpoint reached.

| Flag | Meaning |
| --- | --- |
| `--run-id` | Identifier of the run (required) |
| `--reason` | Why the run is being stopped (required) |
| `--worker` | Name recorded as the lease holder |

Nothing is lost and nothing is undone. The work that is committed stays
committed and the position the run reached stays recorded; `resume` picks it up
from there.

A pause **takes the run**, which moves the fencing token past the worker that
held it. That is what makes it take effect rather than take note: without the
claim, the pause lands in a row the running worker overwrites at its next
checkpoint, and the run reads paused for a few seconds while the provider bill
goes on.

So a backfill that was running will fail at its next commit, saying the run has a
newer fencing token. That is the pause working.

The reason is required. Until you run `resume`, `backfill` and `catchup` stop
before contacting the provider and print that reason. `status` also prints it.

## `resume`

Returns a paused run to running and clears the reason it stopped for.

| Flag | Meaning |
| --- | --- |
| `--run-id` | Identifier of the run (required) |
| `--worker` | Name recorded as the lease holder |

Nothing starts working here. This changes what the run is, not what is happening
to it: `backfill` or `catchup` takes the run in turn and continues from the
checkpoint.

It claims for the same reason `pause` does, and for one more — the worker the
pause fenced is not necessarily gone, and a resume that left the token where the
pause put it would return the run to running with that worker still able to
commit into it.

Only a paused run resumes. Anything else is refused by name.

## `abandon`

Permanently ends one run and releases the outbox position it held, without
retiring the generation or deleting its vectors.

| Flag | Meaning |
| --- | --- |
| `--db-url` | Run-state database URL (required) |
| `--run-id` | Identifier of the run to end (required) |
| `--reason` | Why the run is being ended (required) |

No specification is needed: the stored run already names its generation. The
operation advances the fencing token, records the terminal `abandoned` status,
keeps the last checkpoint and progress, and clears the lease. A worker holding
the previous token is refused at its next commit. Repeating the command returns
the same abandoned run and preserves the first reason.

Ptah refuses the operation when it would leave an active generation, or a
generation promised by a maintenance window, without another usable live feeder
to keep it current. For outbox consistency, that sibling must have a durable,
readable resume position; an unprepared or damaged run cannot stand in for the
feeder being ended. Start a replacement run first, or move queries and let the
maintenance window end. Use `retire` only when the intended outcome is to
destroy the generation.

## `status`

Reports what a run has done, how far it got, and what it is waiting for: the
phase, the progress counts, the watermarks, the lease and its fencing token, and
why it stopped if it did — the reason for a pause or abandonment, or the class
and detail for a failure.

| Flag | Meaning |
| --- | --- |
| `--format` | `text` or `json` |
| `--events` | Newest audit events to show, 20 by default. `0` shows none |
| `--require-ready` | Return 1 unless the generation is verified and ready to cut over |

The JSON report includes the build platform, Ptah version and policy digest.
`resolved_model` records the model the provider reported. Runs for the same
generation must agree on that model. If the provider reports a different
model, the run fails before that batch commits. The cursor stays at the last
checkpoint and the run counts any token usage the provider reported.

The verification, cutover plan and approval references identify the
measurement, plan and approval by digest. An absent approval leaves its
reference empty.

The report ends with the run's [audit
trail](../run-status-and-findings/#the-audit-trail). JSON has the same entries in
`events`. A trail that cannot be read changes neither the rest of the report nor
the exit status: the text form prints a warning on standard error, and JSON gives
the reason in `events_error`.

`active_pointer` identifies the generation serving the target now.
`rollback_eligible` checks the previous generation against the maintenance
window and the rollback checks when you request status. The result can
change while the run is idle.

`verified` runs
the deterministic layers now, and `cutover ready` decides with the same code the
cutover verb decides with. Both cost what `verify` costs, which is a read of the
target.

Cutover readiness excludes the approval, which is reported separately with the
plan digest to approve. An approval nobody has given yet is not a defect in the
state, and a rollout gate waiting for one would wait forever under the policy
most production environments run.

`--require-ready` is the gate: exit 1 until both conditions hold, exit 0 when
they do. See [Run in Kubernetes](../../guides/run-in-kubernetes/).

## `cutover`

Makes the new generation the one queries read. A repeated cutover to the
active generation is refused. It preserves the previous generation and both
maintenance windows. For a replacement, keep the same specification name,
source table, filter, ordered key fields, and ordered input fields.
[Each target table serves one embedding](../../concepts/generations/#the-pointer).

| Flag | Meaning |
| --- | --- |
| `--approve` | Plan digest this cutover is approved for; run without it to see the digest |
| `--approver` | Who approved it |
| `--plan-file` | Path to write the refused plan to, so it can be signed |
| `--approval` | Path to a plan file signed with `ptah schema approve` |
| `--allowed-signers` | OpenSSH allowed_signers file listing approvers |
| `--signer` | Require this principal on a signed plan. Requires `--approval`, including when set through `PTAH_SIGNER` |
| `--accept-finding` | Accept a blocking finding by its exact summary, subject to policy. Repeat for each finding |
| `--stabilize-for` | How long the previous generation stays a way back; zero leaves no rollback. Ptah refuses a negative duration before it opens the database. |
| `--publish-evidence` | OCI reference to publish this run's record to |
| `--attach-to` | OCI reference of the release this record is about |
| `--evidence-file` | Path to write this run's record to as JSON |
| `--plain-http` | Allow an unencrypted connection to a trusted local registry |

The approval binds to the plan digest. What is true now — the pointer, the
freshness, the findings — is checked again at the moment of the cutover.

`cutover` re-verifies before it moves the pointer and rests its decision on that
report, so naming a destination publishes **two** records: the verification it
measured and the cutover record that cites it. The citation is a measurement
digest, so it identifies that report rather than an artifact stamped at some
other instant.

With `--publish-evidence`, read the cutover at the requested tag and the
verification at that tag with `.verification` appended. For example, use
`:prod` and `:prod.verification`. With no tag, use `:latest` and
`:latest.verification`. The same rule applies to a local OCI layout.
`--attach-to` keeps both records under the same subject. With
`--evidence-file cutover.json`, read the verification at
`cutover.verification.json`.

The verification is published whenever a destination is named, including when
the source has not moved and it repeats what `verify` already measured. Two
records for one measurement differ only in when it was taken, and the cutover
record's citation resolves against either.

`--approve` records the digest and `--approver` the name to put beside it. Where
who approved something has to be evidence rather than a claim:

```bash
# Refused, and the plan is written where somebody can read it.
ptah inference cutover --spec spec.yaml --db-url "$DB" --run-id "$RUN" \
  --plan-file cutover.plan

# Signed with the mechanism the rest of Ptah already uses.
ptah schema approve --plan cutover.plan --key ~/.ssh/id_ed25519

# The approver is the principal the signature verifies as.
ptah inference cutover --spec spec.yaml --db-url "$DB" --run-id "$RUN" \
  --approval cutover.plan
```

The file names the operation, the generation, what it replaces and the target,
so the signature covers something an approver could read — a signature over
sixty-four hex characters attests to a number nobody could have checked. Both
halves are required: the signature says an allowed key covered these bytes, and
the digest inside them says the bytes are about this plan.

`policy.require_signed_approval: true` refuses the typed form.

## `rollback`

Puts the previous generation back, while it is still a place to go back to.

| Flag | Meaning |
| --- | --- |
| `--to` | Identity recorded as the active pointer's previous generation (required) |
| `--publish-evidence` | OCI reference to publish the rollback record to |
| `--attach-to` | OCI reference of the release this record is about |
| `--evidence-file` | Path to write the rollback record to as JSON |
| `--window` | How long after a cutover the previous generation stays eligible; zero for no limit. Ptah refuses a negative duration before it opens the database. |

Measures the generation before moving anything: present, maintained, complete,
fresh, indexed. A generation that drifted is refused.

## `retire`

Destroys a generation. This cannot be undone.

| Flag | Meaning |
| --- | --- |
| `--generation` | Identity of the generation to destroy (required) |
| `--drop-column` | Drop the storage the vectors are in as well as the index: the vector column, or the whole table under `layout: own_table`. Default `true`; `false` keeps the vectors and drops only the index |
| `--approve` | Plan digest this retirement is approved for |
| `--approver` | Who approved it |
| `--plan-file` | Path to write the refused plan to, so it can be signed |
| `--approval` | Path to a plan file signed with `ptah schema approve` |
| `--allowed-signers` | OpenSSH allowed_signers file listing approvers |
| `--signer` | Require this principal on a signed plan. Requires `--approval`, including when set through `PTAH_SIGNER` |
| `--publish-evidence` | OCI reference to publish the retirement record to |
| `--attach-to` | OCI reference of the release this record is about |
| `--evidence-file` | Path to write the retirement record to as JSON |

Refused while queries still read the generation.

The approval binds to what is **destroyed** rather than to what is named:
approving the removal of an index does not authorize the removal of the column,
and the plan file says which, along with how many rows go with it. For an
operation nothing can undo, `--approval` is worth the extra step.

On YDB the retirement is two steps, because YDB runs a schema statement outside
any transaction. The generation is recorded as retired, and its runs completed,
in one transaction; from that moment no pointer can move to it. Its index and
columns, or its table, are dropped after. A retirement whose drops did not
finish says so, and running `retire` again for the same generation drops what
is left.

## Environment variables

Most flags also read a `PTAH_`-prefixed environment variable, printed as
`[env: PTAH_...]` on the flag's `--help` line. A flag without that marker has no
environment binding. Check `--help` rather than assuming.
