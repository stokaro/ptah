---
title: Integrity and safety
description: Hash and validate the migration directory, replay it on a dev database, and assert data-state preconditions before a migration runs.
type: how-to
audience:
  - "database-engineer"
  - "ci-operator"
readerQuestion: "How do I detect a changed migration or unsafe precondition before apply?"
goal: "Detect a changed migration or unsafe precondition before apply."
sourceOfTruth:
  - "internal/cli/migrations"
  - "migration"
generated: false
searchAliases:
  - "checksum mismatch"
overlaps: []
disposition: keep
owns:
  - cli-ptah-migrations-hash
  - cli-ptah-migrations-validate
---

You are about to let migrations touch a database other people depend on. This
page shows the gates that decide whether the directory in front of you is the
one you reviewed: the integrity file, replay validation, and pre-migration
assertion checks — and what each one's failure looks like. Which SQL those
migrations are allowed to contain is a separate decision, made on
[Lint and gate unsafe SQL](../lint/).

Prerequisites: a migration directory (see
[Generate migrations](../generate/)). The examples use fixed-version manual
migrations and a local SQLite file.

## The integrity file

`ptah migrations hash` writes `ptah.sum`: a hash of every migration file,
committed alongside them.

```bash
ptah migrations hash --migrations-dir ./migrations
ptah migrations validate --migrations-dir ./migrations
```

Expected output includes:

```text
Wrote ./migrations/ptah.sum
4 migration file(s) hashed
OK: migrations directory matches ptah.sum
```

The file lists a directory-level hash and one line per migration file:

```text
h1:tIMjgi/Ua3SltHhtGO6BksGhtMonFkeLmHl0+fM8p/o=
0000000001_init.down.sql h1:iwBWserNbFegc3M+AZUbJlv00afJyT9smM0ezgVpk4o=
0000000001_init.up.sql h1:5Lxcm8LHBcS4SgvVBg/frPdzEflRbvdjWh5UOSDATiM=
```

Atlas-format directories use `atlas.sum` the same way. In auto mode,
`hash` refreshes the existing integrity file and refuses a directory
with both files. Without a checksum, it selects the format from the
migration names. Move nested Atlas migrations to the top level first,
since `atlas.sum` would leave them out.

## Detect out-of-band edits

Any change to a hashed file — a hotfix applied in place, a merge gone wrong —
makes validation fail and name the file (exit `1`):

```bash
ptah migrations validate --migrations-dir ./migrations
```

```text
migration directory does not match ptah.sum:
  changed: 0000000002_add_posts.up.sql
```

The same drift blocks every native verb that **executes** SQL from the
directory. Each one verifies `ptah.sum` or `atlas.sum` before executing
anything, so a tampered migration never runs (exit `2`):

```text
error: migration sum verification failed:
migration directory does not match ptah.sum:
  changed: 0000000002_add_posts.up.sql
```

The gated set is the executing class, not a list of verbs that happened to be
noticed:

| verb | what it executes from the directory |
| --- | --- |
| `up` | the pending up migrations, against `--db-url` |
| `up --check-drift` | the applied history, against `--shadow-db` |
| `down` | the rollback migrations, against `--db-url` |
| `test` | up **and** down, against `--db-url` |
| `checkpoint` | the whole history, against `--shadow-db` |
| `baseline` | the baselined history, against `--shadow-db` |
| `drift` | the applied history, against `--shadow-db` |
| `lint` | the whole history, against `--dev-url` |
| `validate --dev-url` | the whole history, against `--dev-url`; drift exits `1` here |
| `repair --resume-from` | the remaining statements of the body that failed |
| `generate --replay` | the current schema history, against `--dev-url` |
| `generate --shadow-db` | prior history before candidate verification |

`migrations create --dir-format atlas` and `migrations data` verify any
existing sum before writing files. If the check fails, the directory stays
unchanged. During recovery, `PTAH_ALLOW_UNVERIFIED_MIGRATION_DIR=1` permits
these commands to replace a stale sum and reports which files changed.

Each replaying command captures the migration directory once, verifies that
snapshot, and executes those same bytes. A generation or checkpoint writer
also compares the directory it is about to update with the authorized snapshot
before it adds files, and a checkpoint writer compares the expected
snapshot-plus-checkpoint again before publishing the sum. The sum is computed
from that authorized expected state rather than from a newly reopened path. A
change during the run is refused; the new checksum cannot legitimize history
the command did not verify and replay.

`repair` is on that list only in its `--resume-from` spelling, and the
distinction is deliberate. A plain `repair` rewrites revision metadata and
executes none of the directory's SQL, so it keeps working on a drifted
directory — clearing a dirty row is a recovery step you may need *before* you
can sensibly re-hash anything, and a gate there would send you to fix the
directory you are still trying to reason about. `--resume-from` executes
statements straight out of the migration file, so it gates like the rest.

`status` and `set` read the directory but execute none of its SQL. `hash`,
`edit`, `rebase` and `rm` exist to **rewrite** the integrity file, so verifying
it first would refuse their purpose — they are outside the class by the
predicate, not by oversight.

`down` was the last member outside the gate, and it was the worst one to leave
out. Measured on one hashed directory whose `_init.down.sql` was rewritten with
`ptah.sum` left stale, `up` exited `2` and refused while
`down --target 0 --confirm` exited `0` and executed the rewritten file; a
catalog census afterwards listed a table that appears in no committed
migration. Verification guarding the constructive direction and not the
destructive one is backwards, because `down` is the direction where the result
cannot be inspected afterwards — the objects are gone either way.

`checkpoint` mattered for a second reason. It replays the history onto a shadow
database and writes what it observed there into a new migration under a **fresh**
checksum, so drift was not merely executed but laundered into a directory that
verifies clean from then on.

### Overriding the gate during a recovery

Refusing outright would remove a capability, so the gate has an escape:
`PTAH_ALLOW_UNVERIFIED_MIGRATION_DIR=1` executes a drifted directory anyway. It
exists for the case that genuinely needs it — rolling back through a directory
whose sum is stale while recovering from a botched edit, where re-hashing first
would record the botched bytes as the intended ones.

It is an environment variable rather than a flag because the Atlas-compatible
surface asserts flag parity with the community binary, the same reason
`PTAH_SKIP_CHECKS` is spelled that way.

The command that owns a replay gate parses this variable at entry, before
argument validation, directory access, or a database connection. A present
empty value or another invalid boolean is therefore always an error; it cannot
hide behind a dry run, a missing required flag, or a branch that happens not to
reach the integrity check.

Using it is never silent. A run that overrides a real refusal says so on stderr
and names what it accepted:

```text
warning: PTAH_ALLOW_UNVERIFIED_MIGRATION_DIR is set; ptah.sum verification was
SKIPPED and this run is executing migration SQL that no reviewed checksum
covers:
migration directory does not match ptah.sum:
  changed: 0000000002_add_posts.up.sql
```

A run against a directory that verifies skips nothing and therefore prints
nothing. The variable does **not** relax `ptah migrations up --verify-sum`:
that flag is an explicit request for a stricter contract than the default, and
an environment variable does not override what the command line asked for.

`ptah-compat migrate validate`, `apply`, `status`, `set`, `new` and `diff`
enforce the same gate on `atlas.sum` directories with Atlas's own checksum
output, matching official Atlas behavior. Reporting is not exempt: on a hashed
directory whose only migration was deleted, an ungated `migrate status`
announced "Database is up to date"
([#974](https://github.com/stokaro/ptah/issues/974)).

A recorded revision the directory holds no file for is the case none of those
gates can see: the checksum file describes the directory to itself, and this is
the directory disagreeing with the database. `ptah migrations up` and
`ptah migrations down` refuse it on a native revision history, and
`ptah migrations status` reports it on either. On an Atlas-format history the
apply proceeds, matching the community binary, which applies such a directory
at exit 0 and reports `Migration Status: OK`
([#3442](https://github.com/stokaro/ptah/issues/3442)).

The verbs that **write** are on that list for a reason of their own. A gate that
fired only on the reading verbs would still let `migrate new` append a file to a
tampered directory and re-hash it on the way out, so the tampering would end up
inside a directory that verifies clean — the laundering shape recorded for
`migrate import` in [#1095](https://github.com/stokaro/ptah/issues/1095). All
six verbs refuse before anything is written, which is what the pinned Atlas
community binary does on the same directory.

The fuller compatibility surface also gates formatted `migrate down`. Its
default policy matches native Ptah: an unhashed directory is allowed, a stale
sum is refused, and `PTAH_ALLOW_UNVERIFIED_MIGRATION_DIR=1` permits an explicit
recovery with the warning above. Strict CE mode rejects the extension variable
and does not expose a successful `down` implementation, so the escape hatch
cannot make the strict surface more permissive than Atlas CE.

### The sum file has to agree with itself, too

Verification asks two questions, not one: the entries must match the directory,
**and** the directory-hash line on top must be the hash of the entry lines below
it, in the order they are written ([#1231](https://github.com/stokaro/ptah/issues/1231)). Both hash schemes bind that
order, so moving a whole entry line — name and hash together — leaves a file
that no longer hashes to the line it still carries.

That is what a reordered `atlas.sum` is, and it used to verify clean: every file
was found with the hash the sum recorded, and the hash recomputed over the
*directory* still matched the stale line on top. `migrate validate` printed
nothing and exited 0 while the community CLI exited 1; `migrate apply` ran every
migration.

The two tampered shapes are distinguishable and are reported differently, which
is also what that CLI does:

| `atlas.sum` | reported as |
| --- | --- |
| entries reordered, top line untouched | `checksum mismatch`, with no entry named — the file contradicts itself, so no entry can be blamed |
| entries reordered, top line recomputed | `checksum mismatch` with `L2: <file> was added` — the file agrees with itself and disagrees with the directory |

Recovery is a decision, not a command: if the change is intentional, review
it and re-run `ptah migrations hash`; if it is not, restore the file from
version control. Use `git diff` on the migration directory to tell the two
apart. Run `validate` in CI and hash every shared directory so drift is
caught at review time, not at deploy time.

## A directory that was never hashed

Drift is one question; "there is no sum file at all" is a different one, and
the two surfaces answer it differently on purpose.

**Native `ptah migrations up` applies an unhashed directory.** Hashing is
opt-in on this surface: a directory with no `ptah.sum` or `atlas.sum` has
never claimed integrity, so demanding one would break every project that has
not adopted `ptah migrations hash` yet. Turn the missing file into an error
where that matters — in CI, and on deploys of directories you do hash — with
`--verify-sum` (exit `2`):

```bash
ptah migrations up \
  --db-url "sqlite://app.db" \
  --migrations-dir ./migrations \
  --verify-sum
```

```text
error: migration sum verification failed: ptah.sum not found; run `ptah migrations hash` to create it
```

A hashed directory must match its integrity file. Choosing
`--dir-format atlas` when the directory carries only `ptah.sum` fails.
The same applies to `--dir-format ptah` with only `atlas.sum`.

`migrations ls --verify-sum` and `migrations show --verify-sum` check a
present sum even if every migration file is missing. Listing a new directory
with neither a sum nor migration files returns an empty list.

`--verify-sum` also applies to `migrations up`, `down`, `status` and `push`. The
requirement is the same on each — carry a sum, and match it — but the subject
is not. On `up`, `down` and `status` it is the directory the run pulled, so
those three also print the resolved digest and the `@sha256:` reference that
pins it. On `push` it is the local directory about to be published, checked
before the upload. There is no tag-resolved provenance to qualify there: the
receipt reports the tags it wrote and the resulting digest as separate fields,
and `--format reference` prints the pinned reference of the manifest the push
wrote rather than of anything a tag resolved to.

`ptah migrations validate` asks the same question without executing anything,
and it takes an `oci://` reference too:

```bash
ptah migrations validate \
  --migrations-dir oci://registry.example.com/acme/app-migrations:v1
```

It exits 0 when the artifact matches the sum it carries, 1 when a migration was
added, removed or edited out of band, and 2 when the artifact carries no sum at
all. Earlier releases answered `stat oci://...: no such file or directory`
here, which left the read-only integrity question answerable only by a verb
that writes.

HTTPS is the default here as everywhere else. `--plain-http` is registered on
this verb too, and like every other registration it is only for an explicitly
trusted local registry — never for a reference that looks like the one above.

Because the reference above is a tag, a successful run also prints the
movable-tag qualifier described below, naming the digest the tag resolved to. A
digest-pinned reference prints nothing extra.

That does not retire `--verify-sum` on the consuming verbs, and the reason is
timing rather than coverage. `validate` resolves the reference in its own
process; the consuming verb resolves it again in the next one. A movable tag
can select different bytes in between, so only the flag verifies the artifact
the same invocation is about to execute. Pin a digest, or pass the flag, or
both.

`status`, `ls` and `show` run no gate without the flag. They execute none of
the directory's SQL, so they are outside the always-on class above, and an
operator uses them to diagnose a directory that has drifted. A gate by default
would refuse to describe the thing being investigated. Pass `--verify-sum` when the report itself has to be an integrity claim, such
as in a CI job that reads it to decide whether to deploy.

**A sum check is worth what the sum's provenance is worth.** Either gate
compares a directory against the sum stored beside it. For a local directory
that sum was reviewed in version control next to the migrations. For an
`oci://` artifact the sum travels inside the artifact, so anyone who can push
to the repository can rewrite the migrations, rehash them, repoint a tag, and
watch the check pass over bytes nobody reviewed. `ptah migrations up` therefore
qualifies the claim when a sum verifies over a tag-resolved artifact, naming
the digest the tag resolved to and the `@sha256:` reference that pins it:

```text
Warning: oci://ghcr.io/acme/app-migrations:release is a movable tag: ptah.sum
travels inside the artifact, so verifying it proves the pulled files are
internally consistent, not that they are the reviewed ones. This tag resolved
to sha256:<digest>; pass oci://ghcr.io/acme/app-migrations@sha256:<digest> to
pin these exact bytes.
```

The run still succeeds — the check did what it claims. A digest reference and
a local directory produce no such line, and
`oci://ghcr.io/acme/app-migrations:release@sha256:<digest>` is a digest
reference: the digest selects and is verified, the tag is only a label.

**`ptah-compat migrate apply`, `migrate status` and `migrate set` refuse an
unhashed directory.** Atlas treats a missing `atlas.sum` as a checksum error, so
the compatibility surface does too — measured against the pinned community
binary, which exits `1` and never creates the target database:

```text
You have a checksum error in your migration directory.
Please check your migration files and run 'atlas migrate hash' to re-hash the contents

Error: checksum file not found
```

Nothing executes and the target is never opened, exactly as with a checksum
mismatch. Run `ptah-compat migrate hash` once and commit the `atlas.sum` it
writes. A directory that holds no top-level `.sql` file — a freshly created or
`.gitkeep`-only migrations directory — is not a checksum error: it reports `No migration files to execute` and exits `0`, matching Atlas.

Atlas reads top-level files whose names end in lowercase `.sql`. A
migration with the header `-- atlas:sum ignore` still runs, but `atlas.sum`
has no entry for its contents. Both command surfaces name the file on
standard error. Native `--verify-sum` still verifies the entries in
`atlas.sum` and permits the ignored file. To verify the contents of every
migration, remove that directive, regenerate `atlas.sum` and review the diff.

A `.sql` file in a subdirectory or a top-level `.SQL` file does not run.

Ptah names what it declined. A file it found but did not treat as a migration is
reported on stderr:

```text
warning: sub/2_b.sql is not covered by atlas.sum and will not run; Atlas migrations are top-level files named *.sql
```

Atlas prints nothing here, and that silence is the reason Ptah does not copy it:
a directory whose only migration sits one level down hashes zero files,
validates clean, and applies nothing at exit `0`, so a migration you committed
never runs and no output says so. Exit codes and stdout stay identical to Atlas;
only this stderr line is added. Move the file to the top level to have it run.

:::caution[Breaking change]
A project that relies on Atlas-format migrations in subdirectories will stop
executing them. The warning above names every affected file on each run.
:::

Native `ptah migrations` commands apply the same selection under
`--dir-format atlas`, which writes an `atlas.sum` and so is bound by the same
coverage, and in auto mode on a directory that holds an `atlas.sum`. Auto mode
without an `atlas.sum` keeps reading subdirectories and stays self-consistent,
because `ptah.sum` is computed from the same discovery and covers every file it
finds. These native verbs name what the selection declined, with the same
warning: `up`, `down`, `status`, `test`, `lint`, `generate`, `baseline`,
`checkpoint` and `repair --resume-from`, and `ls` and `show` under
`--verify-sum`. `validate` does not, as `ptah-compat migrate validate` does
not. Several declined files are one warning with their number; see
[Warnings about many objects](../../operate/troubleshooting/#warnings-about-many-objects).

**`migrate lint` is deliberately not gated**, on either tool: inspecting a
directory that has drifted is the point of linting it. That exemption covers a
*missing* integrity file only — on a hashed directory that has since drifted,
both `lint` implementations exit 1.

**`migrate new` and `migrate diff` are gated before they write.** Both create a
migration file and rewrite `atlas.sum`, so an ungated run turns drift into
apparent cleanliness: the tampering survives and the checksum that would have
reported it is replaced. The refusal is a preflight
([#1086](https://github.com/stokaro/ptah/issues/1086)) — it happens before the
migration file is created, before `atlas.sum` is
rewritten, and on `diff` before the dev database is connected to and before
`--to` and `--dev-url` are required at all, which is the order Atlas uses. A
`--dir` that does not exist yet is not a checksum error on either tool: both
verbs create it, which is how a project's first migration gets written.

**`migrate import` is gated on the source directory, with one exemption.** A
source that carries an `atlas.sum` must verify against it before anything is
converted or written; a source that carries no `atlas.sum` at all is imported,
because a directory another tool wrote has never been hashed and importing it is
what the verb is for. That is the one place the rule differs from `apply`,
`status` and `set`, which refuse an unhashed directory outright, and it matches
Atlas on both halves. An unchecked source converts a directory `migrate apply`
refuses, and the destination is then hashed over whatever the conversion
produced — so a tampered source comes out as a directory `migrate validate`
calls clean ([#1095](https://github.com/stokaro/ptah/issues/1095)). Nothing is
written when the check fails; the destination directory is not created.

**Directories read through `?format=` are gated too.** A goose, flyway,
liquibase, dbmate or golang-migrate directory is converted in memory and the
converted filesystem carries no integrity file — but the directory it was read
*from* carries `atlas.sum` beside its own migrations, and that is what is
verified, before the source layout is parsed and before the database is opened.
Run `ptah-compat migrate hash --dir 'file://migrations?format=goose'` once and
commit the file. The same applies when the layout comes from `atlas.hcl`
(`migration { format = goose }`) rather than from the URL.

Each layout is verified over the file set Atlas covers for it, which is not
always every `.sql` file:

| Layout | Covered by `atlas.sum` |
| --- | --- |
| `atlas`, `goose`, `dbmate`, `liquibase` | every top-level `*.sql` |
| `golang-migrate` | every top-level `*.up.sql` — the down file is never covered |
| `flyway` | `V`/`B`/`R` files anywhere in the tree; `U` undo files and everything a baseline squashes are dropped |

So editing a golang-migrate down file or a Flyway undo file is invisible to the
check, exactly as it is in Atlas. A directory that carries no `atlas.sum` and
whose covered set is empty — a golang-migrate directory holding only a down
file, say — is not a checksum error and is not refused.

:::caution[A **directory** whose name matches is covered too, and cannot be hashed]
Membership in the covered set is decided by the name, so a *directory* called
`weird.sql` is a member for `atlas`, `goose`, `dbmate` and `liquibase`, and one
called `weird.up.sql` is a member for `golang-migrate`. Reading it fails, so
there is no sum to write and no sum to verify: `hash`, `validate`, `apply`,
`status`, `set`, `lint` and `import` all refuse the directory and exit `1`,
matching Atlas. Rename the directory or move it out of the migrations
directory.

```text
$ ptah-compat migrate hash --dir 'file://migrations?format=goose'
Error: read file "weird.sql": is a directory, not a migration file; rename it or move it out of the migration directory
```

**This is a behavior change.** Releases up to v0.1.2 skipped such a directory
and wrote an `atlas.sum` over the remaining files — a file Atlas itself then
refused to read, so the directory looked hashed here and was rejected there
([#991](https://github.com/stokaro/ptah/issues/991)). A project with a
legitimately named `*.sql` directory that hashed cleanly before will now be
refused.

`flyway` is exempt on both tools, and not by special-casing: Atlas walks a
Flyway tree instead of globbing it, so a directory is a node it descends into
and never reads. A migration nested inside one is covered as usual.
:::

For every layout, "not covered by `atlas.sum`" also means "not executed": the
set `migrate apply` runs is the set the checksum it verified covers. The Flyway
importer and the Flyway hasher share one selection rule ([#982](https://github.com/stokaro/ptah/issues/982)). An
importer selecting a wider set than Atlas hashes lets a superseded baseline or a
lowercase-prefixed file run SQL no checksum protects, so that class of gap
cannot open without a failing test.

:::note[Flyway baselines: Ptah refuses where Atlas decides for you]
A Flyway `B` file is a squash — it restates the schema the migrations it
supersedes built. Atlas CE decides what to do with one by comparing the version
token as a **string** against the highest version already recorded, and gives
three different answers to that one class of file. Measured against Atlas CE
v1.3.0, adding a baseline to a directory that has already been applied:

| Applied | Baseline added | Atlas CE |
| --- | --- | --- |
| `V2` | `B10__base.sql` | `No migration files to execute`, exit 0, table never created |
| `V1`, `V2`, `V3` | `B2.5__base.sql` | exit 1, `migration file B2.5__base.sql was added out of order` |
| `V2` | `B3__base.sql` | executes the baseline, exit 0 |

The first row is the one that costs you something. Nothing on stdout, nothing on
stderr and no `migrate status` line says the file was skipped — `migrate status`
reports `OK` with `Pending Files: 0` on a database missing the object — and once
the squash retires the superseded files from `atlas.sum`, nothing can re-derive
it. A production database and a fresh one built from the same directory diverge
permanently, both reported healthy.

`ptah-compat` reproduces neither that silence nor its own former behavior of
running the baseline regardless
([#1003](https://github.com/stokaro/ptah/issues/1003)). `migrate apply` refuses,
names the file, and stops before anything executes when the baseline cannot be
read as a forward migration for the target database — that is, when an
already-applied migration is still covered by the directory, or when a migration
carrying the baseline's own version has already been applied. Two paths are
deliberately left open:

- A database with **no recorded history** still runs the baseline. That is the
  fresh-install path a converted Flyway directory exists for.
- `--exec-order=non-linear` executes the baseline against a database that does
  have history, which is what the refusal points at. So does
  `--exec-order=linear-skip`: the refusal comes from the baseline check rather
  than from the linear guard, and that check stands aside whenever the operator
  has named an execution order explicitly.

Atlas CE follows only halfway there. For a baseline it refuses as out of order
it does the same thing — `B2.5__base.sql` on a database at `V1`, `V2`, `V3` is
exit 1 without the flag and `Migrating to version 2.5 from 3` with it. For a
baseline it *skips silently*, the first row of the table above, neither flag
changes anything: `V2` plus `B10__base.sql` still prints
`No migration files to execute` at exit 0 under `--exec-order=non-linear` and
under `--exec-order=linear-skip`. `ptah-compat` runs the baseline in both, which
is what makes the flag a way forward rather than a second dead end. Both tools
exit 0 either way.

A baseline that squashes away the whole recorded history still runs on both
tools — `B3__base.sql` on a database at `V2`, `B2__base.sql` on one at `V10` —
and both execute its SQL rather than merely recording it, so a baseline
restating DDL that is already there fails loudly on both. The exception is a
baseline whose own version is one the database has already applied
(`B2__base.sql` on a database at `V1`, `V2`): Atlas CE skips that one silently,
and `ptah-compat` refuses it under the second half of the rule above.

That last comparison is on the version **token**, the way Atlas CE makes it, and
not on the number the token parses to. Zero padding is ordinary Flyway practice
and does not trigger the refusal: `V01`, `V02` plus `B2__base.sql` is a
directory both tools apply — Atlas CE reports it as `Migrating to version 2 from
02`.
:::

:::note[Flyway revision identity matches Atlas CE]
For direct Flyway directories, `migrate apply`, `migrate set`, `migrate status`,
and `migrate lint` preserve exact plain, dotted, dot-prefixed, zero-padded,
nonnumeric, token-ending-`R`, baseline, and empty repeatable tokens. Revision
metadata therefore interoperates with the pinned Atlas CE identity contract.
The internal numeric projection decides order and linearity only; normal direct
operations do not expose it as the active migration identity.

The configured revision column must keep every covered token distinct. New
MySQL and MariaDB revision tables use a binary version collation, as do new SQL
Server tables. If an existing table's collation aliases two source tokens,
Ptah refuses before migration SQL instead of allowing the primary key or a
version lookup to choose one identity for both.

Persisted exact tokens remain migrations after their Flyway source file is
removed. They stay visible in status and source-order checks without becoming
pending work; this includes a retired dot-prefixed token such as `.foo`.
Atlas's measured `.atlas_cloud_identifier` bookkeeping row remains excluded
from status, version math, and mutation. The compatibility status report
selects Current by the same textual token rule as the pinned binary while
execution keeps its separate numeric high-water mark.

`migrate import` keeps a source version where the file names then sort in the
order Flyway runs them, and pads or renumbers it where they do not. Atlas CE
keeps the token in every case, so its imported directory runs `1.10` before
`1.9`, and `10` before `2`. See
[Versions of the imported files](../../atlas/migrate-commands/#versions-of-the-imported-files).

The two binaries record different checksums for a directory of another tool:
Atlas the hash of the file in `atlas.sum`, Ptah the SHA-256 checksum of its up
SQL. Ptah accepts both, so either binary can go on with the history of the other.
A file that changed after it ran matches neither, and is refused; see
[The history of a directory applied in place](../../atlas/migrate-commands/#the-history-of-a-directory-applied-in-place).
:::

:::caution[A revision row that spells its file's version another way]
An Atlas-format revision row records a version as the file name spells it, so
`001_init.sql` is the row `001`. A row that spells the same number another way,
such as `1`, names a different revision to Atlas, which compares versions as
text, and the same migration to a reader that compares numbers. Every command
that reads the revision table refuses such a history, native and
`ptah-compat` alike, and prints one statement per row that gives it the
file's spelling:

```text illustration
revision table "atlas_schema_revisions"."atlas_schema_revisions" records 2 versions under another spelling than their migration files: 1 for 001 and 1 more; Atlas compares versions as text, so each of these rows names a different revision than its file does. Respell the rows, then run the command again:
UPDATE "atlas_schema_revisions"."atlas_schema_revisions" SET version = '001' WHERE version = '1';
UPDATE "atlas_schema_revisions"."atlas_schema_revisions" SET version = '002' WHERE version = '2';
```

Ptah does not run the statements. On ClickHouse, where the version is the
table's primary key, each row takes an `INSERT` of the respelled row and a
`DELETE` of the old one instead of an `UPDATE`.
[Compatibility differences](../../atlas/retained-divergences/#a-revision-spelled-apart-from-its-file)
has what the pinned community binary does with the same history.
:::

## Replay on a dev database

Hashes prove the files are unchanged, not that the SQL executes. Add
`--dev-url` to also replay the whole directory on a disposable
**[dev database](../../concepts/database-urls-and-dev-databases/)**, which Ptah
empties before and after. One that already holds a table, a view or anything
else the reset would drop is refused before anything is dropped:

```bash
ptah migrations validate \
  --migrations-dir ./migrations \
  --dev-url "sqlite://replay.db"
```

Expected output includes:

```text
OK: migrations directory matches ptah.sum
OK: migration SQL validated on dev database
```

In a project whose config names them, `--migrations-dir`, `--dir-format` and `--dev-url`
default to `migration.dir`, `migration.format` and `dev`. So a bare
`ptah migrations validate` checks the directory a bare `ptah migrations up`
applies, and replays it on that dev database.

Replay runs the directory as `migrations up` runs it on an empty database.
It reads the same `--tx-mode` and `--runner`, with the same defaults, and
`migration.tx_mode` and `migration.runner` from the project config when no flag
sets them. Under the default, `--tx-mode file`, each file runs in a transaction
of its own unless it opts out with `-- +ptah no_transaction` or
`-- atlas:txmode none`. So a statement whose meaning depends on the
transaction, such as `SET LOCAL lock_timeout`, means the same thing in both.
A file that names no transaction mode and that a transaction refuses, such as
one with `CREATE INDEX CONCURRENTLY` beside another statement, is refused, as
`migrations up` refuses it. Under `--tx-mode none` it runs without a
transaction, and under `--tx-mode all` every file runs in one transaction; see
[Statement forms that fail closed](../../concepts/database-urls-and-dev-databases/#statement-forms-that-fail-closed).

PostgreSQL replay keeps consecutive migrations on one pinned physical session.
`CREATE TEMP TABLE` and `CREATE TEMPORARY TABLE` can stage data for later
statements and migrations. The session's `pg_temp` relation names are available;
another session's `pg_temp_<number>` namespace remains protected. Ptah discards
the physical session on success, failure, or cancellation, so temporary tables
cannot leak into the next replay. This does not permit role changes, external
commands, or mutations of protected server namespaces.

A migration that no longer executes — here one that alters a table dropped by
an earlier edit — fails the replay (exit `2`):

```text
error: error validating migration SQL on dev database: replay migration 3 on dev database: failed to execute migration SQL: sqlite: SQL execution failed: SQL logic error: no such table: missing (1)
SQL: ALTER TABLE missing ADD COLUMN nickname TEXT
```

The dev database is dropped clean on every run — point it at a scratch
database of the target engine, never at a real environment.

One case leaves it as it was. A run holds a lock on the dev database, and on
PostgreSQL, MySQL, MariaDB and SQL Server that lock lives on a database session
of its own. When the server ends that session, another run may take the dev
database at once, so the run stops and does not clean up, because a cleanup
would drop that other run's objects. Its error names the dev database it left.
The next run refuses that database as not clean until it is empty: empty it by
hand once no run uses it, for example with `ptah db drop-all`, or point
`--dev-url` at an empty database.

Replay refuses a statement whose effect would reach past the dev database,
such as a `DO` block that creates a role, before the migration runs. A
`docker://` dev URL gives the run a server of its own, where those statements
replay; [a server Ptah provisions](../../concepts/database-urls-and-dev-databases/#a-server-ptah-provisions)
lists what that lifts and what stays refused. `PTAH_DEV_SERVER_DISPOSABLE=1`
declares a server started some other way, such as a CI service container, the
run's own in the same sense.

`--trust-replay-sql`, or `PTAH_TRUST_REPLAY_SQL=1`, runs those statements on a
server the run does not own when you trust the SQL. Trust confines nothing: the
cleanup still empties only the dev database, and a role the SQL creates stays
on the server. See
[SQL you trust](../../concepts/database-urls-and-dev-databases/#sql-you-trust).

## The bytes a command runs are captured once

Local migration commands capture the migration directory before database
connection, checksum verification, provider registration, and destructive
linting. `up`, `down`, `status`, `lint`, and `set` therefore use the same
immutable SQL and metadata bytes throughout one invocation. Each command
compares two captures and aborts only when the observed captures differ.

This best-effort check cannot defeat coordinated writers or ABA changes that
restore the original bytes before the next observation. Hostile writers
require trusted immutable input, manifest or process controls, or
filesystem-level snapshots. Relative CLI directories are rooted at the working
directory and symlink escapes are rejected, while explicit absolute paths
remain supported.

An `atlas.hcl` migration directory remains bound to the project directory
handle opened for config evaluation until capture completes; replacing the
project pathname does not retarget it. Relative and absolute project values
must remain inside that root after symbolic-link resolution. Parent traversal,
outside absolute paths, and symbolic-link escapes are refused when their
resolved destination leaves the root.

## Migration checks

For the first statement of a migration, lint recognizes an empty-table
check such as `SELECT NOT EXISTS (SELECT 1 FROM orders)`. For a column
drop add `WHERE total IS NOT NULL` inside the subquery. For `SET NOT NULL`
use `WHERE total IS NULL`. Each check must cover the affected object.
Lint also reads `SELECT count(*) = 0 FROM orders` and the same predicates
in Atlas txtar check files. A label alone, a postcondition or an
`atlas:assert oneof` group gives no guarantee.

A covered finding stays visible at info level unless a severity override
applies. The compatibility report omits the suggestion to add the check.
The check does not remove a lock or let `migrations up` bypass
`--allow-destructive`.

Guard a migration on a data-state precondition with a `-- +ptah check`
directive, which runs before the migration's statements and aborts if the
assertion fails:

```sql
-- +ptah check name="users_empty" assert="SELECT count(*) = 0 FROM users" on_fail=abort
DROP TABLE users;
```

A check guards the direction it is written in. A `-- +ptah check` in the up
body runs before the migration; one in the down body runs before the rollback,
which is where a precondition is often worth asserting most. The two are
independent: an up check does not guard a rollback and a down check does not
guard the migration.

Each check is a separate read against committed state that runs before the
statements of its own body, so a failing assertion leaves nothing applied and
exits non-zero.

### What a check may say

The vocabulary is deliberately small, and every limit below is a refusal rather
than a silent narrowing:

| Attribute | Accepted |
| --- | --- |
| `name` | any label; it names the failure |
| `assert` | exactly one read-only top-level `SELECT` returning one column and one row |
| `on_fail` | `abort` only — there is no `warn`, `skip` or `continue` |
| `phase` | `before` (the default) or `after` the migration body |
| `kind` | `rounded-values`, `time-zone-loss`, or no `kind` for an ordinary check |
| `keep` | for `kind=rounded-values`, the type or types a failed check asks to declare, such as `nchar(25) or nvarchar(25)`; refused empty, and refused on any other check whatever its value |

An assertion of any other shape fails closed before the migration runs, and so
does a write-shaped one. On SQL Server, `NEXT VALUE FOR` is refused statically
because it advances a sequence. So is a call that reaches outside the
transaction, such as `dblink` or `pg_terminate_backend`, including one written
in the SQL text of a function that runs it, such as `query_to_xml`, `ts_stat`
or `crosstab`.

The read-only guarantee has two strengths depending on the target. PostgreSQL,
CockroachDB, YugabyteDB, MySQL and MariaDB run the assertion in a
database-enforced read-only session. SQLite, SQL Server and ClickHouse get a
plain session, so there the guarantee rests on the static shape check alone.

On YDB the assertion runs in a read-only transaction, which does not stop a
read from leaving the database: measured on 25.1 and 26.2, a `SELECT` over an
external table, or over a view that reads one, fetches the table's files from
the object storage its data source names. So before a YDB assertion runs, the
provider proves that it reads local tables or views alone, and refuses one that
reads an external table, a view that reaches one, or code it evaluates.

Checks are rejected under `--tx-mode all` on a real apply (a
pooled read cannot see the batch's uncommitted state) -- see
[what `--tx-mode all` cannot carry](../apply/#what---tx-mode-all-cannot-carry)
for the whole interaction -- and
`ptah migrations up --skip-checks` is an emergency bypass. On the
Atlas-compatible surface that bypass is spelled `PTAH_SKIP_CHECKS=1`, because
Atlas registers no `--skip-checks` on `migrate apply` and `ptah-compat` adds no
flags Atlas does not have. This is the open, local half of Atlas Pro's
pre-migration checks; the Cloud approval-policy half is intentionally out of
scope.

### A check a generated file carries

A column type change that keeps less of a value, such as a decimal with a lower
scale, a timestamp with a lower fractional-second precision, a decimal under a
floating-point type with fewer significant digits, a float under a decimal or an
integer, a timestamp under a date, or on the PostgreSQL family and ClickHouse an
array of these, and on ClickHouse a Map or a Tuple of them, is converted by most
servers without an error: each stored value is rounded or cut.
`ptah migrations generate` reads the rows of the database it compares with and
refuses while a row would change; see
[a change that rounds stored values](../../direct/plan-and-approve/#a-change-that-rounds-stored-values).
The file runs later, often on another database, so each direction whose conversion
rounds or cuts values carries one check for each such column, above the statements.

`ptah-compat migrate diff` writes the same check into a file of every layout it
writes, except under `PTAH_ATLAS_STRICT_COMPAT=1`. In a goose or dbmate file the
check follows the up directive, and in a Liquibase file it follows the changeset
line. `ptah-compat migrate apply` reads it in each layout; the tool that owns a
foreign layout reads it as a comment. A native file for PostgreSQL holds:

```sql
-- column "amount" of table "public.prices" goes from numeric(8,3) to numeric(8,1), which keeps fewer digits after the point; the check refuses the migration while a row holds a value the server would round or cut
-- +ptah check kind=rounded-values name="public.prices.amount" assert="SELECT CASE WHEN EXISTS (SELECT 1 FROM ""public"".""prices"" WHERE CAST(""amount"" AS numeric) IS DISTINCT FROM CAST(""amount"" AS numeric(8,1))) THEN 0 ELSE 1 END"
ALTER TABLE "public"."prices" ALTER COLUMN "amount" TYPE numeric(8,1);
```

The assertion compares the server's own `CAST` with the stored value. For a change
to or from a float, to a date, or of an array, it reads the converted value back in
the type the column holds, and the comment names what the change takes: fewer
digits after the point, fewer significant digits, the time of day, the date, a
time converted to a number, a number converted to a time, or a value outside the
range of the new type.

A conversion from or to a type Ptah reads no values of carries a check that the
column holds no value that is not NULL.

With `--replay`, generation scans forward conversions on the dev database the directory
was replayed on, which holds only the rows the migrations insert. Each direction's
check reads the database the file runs on.
The migration command evaluates it before the body like any other check, so a row
written after the file was generated stops the migration with nothing applied:

```text
error: pre-migration check public.prices.amount for migration 1795620874 was not satisfied:
the migration converts a column to a type that would change a value the table
holds, which the server rounds, cuts or replaces without an error; store values the
new type keeps, or ask for the change with --allow-value-rounding
(assert: SELECT CASE WHEN EXISTS ...)
```

To execute the file and round the values, pass `--allow-value-rounding` to
`ptah migrations up` or `ptah migrations down`, or set `PTAH_ALLOW_VALUE_ROUNDING=1`
for `ptah-compat migrate apply` or `ptah-compat migrate down`, with or without
`--format`.
Either skips checks of kind `rounded-values` and `time-zone-loss`,
warns once for each one skipped, and evaluates every other check; `--skip-checks` and
`PTAH_SKIP_CHECKS=1` skip them all, and warn the same way for each check of this kind.
The flag reads no environment variable. Under `--tx-mode all` a migration with a check
is refused, as every check is; a check one of these opt-ins skips is not evaluated, so
the batch runs and warns once for each one.

`ptah migrations rollout` passes no `--allow-value-rounding` to the run of a target,
so the check refuses each target that holds a row the change would round. To roll out
such a change after review, generate the file with
`ptah migrations generate --allow-value-rounding`, which writes no check. An opt-in for
each target is not available (stokaro/ptah#6672).

On an engine an executable provider serves, the read and the check use the
conditions the provider states for the engine (`engine.rounding`, contract
26.5), and run on its statement service. A provider that states none leaves
Ptah nothing to read the engine's values with, so `ptah migrations generate`
refuses such a change and names `--allow-value-rounding`.

The provider can also state what its engine's type names hold
(`engine.rounding-readings`, contract 26.6). YDB's `Float` is a 32-bit float
and its `Datetime` keeps whole seconds, so with YDB's readings Ptah reads
`Double` to `Float` as a change that keeps fewer significant digits and
`Timestamp` to `Datetime` as one that drops the fraction of a second, and reads
the rows of both. A `Datetime`, `Timestamp` or `Interval` declared as an integer
is read as a time converted to a number, and an integer declared as one of them
as a number converted to a time; the rows of both are read too. YDB's
`CAST` takes no `Float`, `Double` or `Decimal` back to a time, so a change between
a time and one of them counts every value that is not NULL.

A `Datetime64`, `Timestamp64` or `Date32` declared as `Datetime`, `Timestamp` or
`Date`, and an `Interval64` declared as `Interval`, holds values the new type
does not: YDB reads `1950-01-01` as NULL under `Datetime`, so the rows are read
first.

A reading only says what a name holds: the check still
converts with the engine's own type. With readings, `Int32` to `Utf8` keeps
every value and is planned, while `Utf8` or `String` declared as a number or a
time is text the server parses, and the check counts every value that is not
NULL. A change between a type that holds numbers or times and a name no reading
covers and Ptah reads no values of counts the same way.

Without readings, each type name is read as Ptah spells it. Where the provider
compares column types itself (`schema.columns`), a change one of whose types
Ptah reads no values of is planned as the provider answered it, with no check:
nothing tells a name the engine spells its own way from one whose values
nobody reads, and refusing would stop every change that touches such a name.
State readings to have such a change refused.

`ptah migrations generate --allow-value-rounding` reads no rows and writes both
directions without rounding checks. Each affected column gets a comment in place of
its check, saying that the rounding was allowed when the file was generated, so it rounds the values
wherever it runs. Edit the file to add a check, or generate it again without the flag,
to have it read the rows where it runs.

A widening from `numeric(8,1)` to `numeric(8,3)` needs no up check. Its down file
checks before narrowing back, so a value such as `1.567` written after the up file
ran stops the rollback. The value stays `1.567`; with the rollback opt-in it becomes
`1.6`. Shadow rollback verification uses the target's rounding policy too.

A conversion that removes a time zone or offset carries `kind=time-zone-loss`.
Its assertion requires every value in the column to be NULL, and for an array
every element, since keeping a clock time does not keep the source offset or an
unambiguous instant. It runs in each affected direction: adding a zone needs
no forward check, but its rollback checks values inserted after that addition.
The explicit `--allow-value-rounding` or `PTAH_ALLOW_VALUE_ROUNDING=1` request
permits this loss too, with a warning that names the zone or offset being lost.
Both kinds refuse `phase=after`, because a check after the conversion cannot
protect information the conversion discarded.

A check of kind `rounded-values` reads the rows before the body and refuses
`phase=after`. A file that carries no check is not scanned at execution. A
rollback derived with `--plan` runs no down file and reads the rows itself: for
each column it narrows, before it shows the plan and again, holding the
migration lock, right before the statement that converts it and under the table
lock the engine has, refusing while a row would change, under the same request.

The run evaluates a `rounded-values` or `time-zone-loss` check a second time
where the body converts the column, under a table lock that keeps writers out
until the conversion has run. A row written after the first evaluation then
cannot reach the conversion unread. Where the lock is held depends on the
engine:

- PostgreSQL and SQL Server take it at the start of the migration's
  transaction, before its first statement, and hold it to the end. A file that
  runs without a transaction (`--tx-mode none`, `-- atlas:txmode none`) runs
  the converting statement in a transaction of its own that takes the lock. On
  SQL Server the lock is an exclusive application lock and a shared table lock:
  readers read, and another run that converts a column in the same database
  waits for the first to commit.
- MySQL and MariaDB take `LOCK TABLES ... WRITE` around the converting
  statement alone, because a session that holds it reaches no other table. One
  statement locks every table it converts and the parent tables its
  `REFERENCES` clauses name, since a second `LOCK TABLES`
  releases the locks of the first.
- CockroachDB, YugabyteDB and ClickHouse have no such lock. The check is
  evaluated again right before the statement without one, and the run warns
  for each table and says why.

If the locked read fails, Ptah reports the database error. Only a completed
second read that fails the assertion reports a value written since the
migration started.

The same warning covers a check whose name does not read as `table.column`, a
body in which no statement reads as the conversion, a statement an interceptor
runs, and a body that opens its own transaction. A failure of the second
evaluation stops the migration as a failed statement does, so the revision
table records it as failed. Under
`PTAH_ATLAS_STRICT_COMPAT=1` the check is a Ptah directive, so `ptah-compat migrate apply`
refuses the file, as it refuses every other check; `migrate hash`,
`migrate status` and `migrate validate` without `--dev-url` read the bytes and keep
them. An engine whose conversion Ptah does not read, such as SQLite or Oracle, gets
no check.

### What a migration produced

`phase=after` evaluates the predicate on the other side of the body, once it
has committed and its revision says applied:

```sql
-- +ptah check name="every_row_has_a_tier" phase=after assert="SELECT count(*) = 0 FROM accounts WHERE tier IS NULL"
ALTER TABLE accounts ADD COLUMN tier TEXT;
UPDATE accounts SET tier = 'free' WHERE id > 0;
```

A failure there is a different outcome from a failed precondition, and the
error says so: the migration is applied. Nothing is rolled back, the revision
is not dirty, and the next run treats the migration as done rather than
retrying a body that already committed. The run exits non-zero so a pipeline
stops, and what to do about a database that took the change without reaching
the state it was for is an operator's decision.

A postcondition runs once, where its migration runs. Re-verifying a database on
demand — after a restore, or before a release — is
[`ptah db verify`](../../operate/verify-a-release/), which reads the same
directives against a database with no migration history involved.

`ptah migrations baseline` records migrations as applied without running their
bodies, so it evaluates neither phase and warns with the versions whose checks
it skipped.

### Checks in a dry run

On `migrations down --dry-run` the first migration is the first one to roll
back. Ptah validates the text of every check and reports the later versions
whose checks it defers.

A check is a read, and a dry run intercepts only writes. Evaluating every
check in a preview would therefore ask each migration's guard about state that
only exists once its predecessors apply — state the dry run has, by
construction, refused to produce. The answer would be a fact about the preview,
not about the migrations.

So a dry run evaluates a migration's preconditions only where the state it
observes is the state a real apply would evaluate them against: **the first
migration executed in the run**. A postcondition is deferred wherever it sits,
including on that first migration, because the state it asks about is the state
the body produces and a dry run produces none. That is a position in the run, not a version
and not a place in the directory — a migration sitting second in its directory
is first in the run once its predecessor is applied, and its checks are
evaluated normally from then on.

Every check is still parsed and statically validated wherever it sits. A
malformed `-- +ptah check` directive, or an assertion that is not a single
read-only `SELECT`, is decided by its text alone and is reported in a dry run
exactly as on a real apply. Only the database evaluation is deferred, and the
run names what it deferred on stderr:

```text
Deferred checks for 1 migration (20260101000002): a dry run does
not create the state they assert on, so they are evaluated on apply.
```

A dry run under `--tx-mode all` follows the same rule rather than refusing the
directory: it opens no batch transaction, so the uncommitted-state problem that
motivates the refusal on a real apply does not arise.

## Exit codes are the contract

Every gate above communicates through the CLI exit code — `0` clean, `1` for
an expected negative result such as drift found, `2` for errors and refused
operations — so CI wiring is a matter of checking `$?`. The full per-command
table is in [Exit codes](../../reference/exit-codes/).

## Next steps

- Deciding which SQL is allowed to run at all?
  [Lint and gate unsafe SQL](../lint/).
- Wiring these gates into pull requests? [CI](../../testing/ci/).
- A gate fired and the migration needs rework?
  [Maintain migration history](../maintain-history/).
- Asserting behavior rather than safety?
  [Test migrations and schemas](../../testing/migrations-and-schema/).
