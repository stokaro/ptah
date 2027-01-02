# CLI Exit Codes

Native Ptah commands treat CLI exit codes as a public scripting contract.

| Code | Meaning |
| --- | --- |
| `0` | Success. The command completed and did not find a configured failing condition. |
| `1` | Expected negative result. A check found drift, lint findings, integrity drift, pending migrations, or a non-empty diff when that behavior is enabled, or a staged rollout ran and a stage did not succeed. |
| `2` | Command or usage error. Examples: bad flags, unknown commands, invalid input, connection failure, a database account that cannot see what the command reads, parse failure, unsupported dialect, unwritable output, or an internal panic recovered by the root command. |
| `128+N` | Interrupted. A signal canceled the command, which exited with the shell convention of 128 plus the signal number: `130` for SIGINT (Ctrl-C), `143` for SIGTERM. |
| `3+` | Reserved apart from the signal statuses above. Do not rely on these codes until Ptah documents a specific use. |

This four-level contract applies to native Ptah commands. The Atlas-compatible
surfaces intentionally use Atlas CE's narrower process contract: `0` for
success and help, and `1` for command, usage, validation, and runtime failures.
An internal panic recovered by Ptah's process boundary still exits `2`. An
interrupt is a runtime failure there as well, so a canceled `ptah-compat`
command exits `1` rather than reporting a signal status: a surface that
promises two codes does not grow a third one because the operator pressed
Ctrl-C.

The exception is `ptah-compat migrate drift` under
`PTAH_ATLAS_MIGRATE_DRIFT=1`, a verb the community binary does not have. It
uses the exit codes of `ptah migrations drift` for text output, including
`1` for drift, `2` for a run that could not decide, and `130` or `143` when a
signal stopped it, so a pipeline that reads `1` as drift does not read a check
that never ran as drift. With a template, completed reports with a target
error return `1` so `atlasexec` can decode every report. Read `Error` before
`Drifted`.

A PostgreSQL enum whose values only stand in another order is reported and does
not count for status `1`, unless `PTAH_POSTGRES_ENUM_REORDER=1` asks Ptah to
correct the order.

## Why a Command Failed

When a native verb runs with `--format json`,
read one JSON document from standard output. Exit `1` keeps the result, such
as lint findings. On exit `2`, Ptah writes an `error:` diagnostic to standard
error. It keeps a report the command has already produced. For example,
`db vulnerabilities` can mark a target as unassessed. If there is no report,
Ptah writes a failure document with `contract_version`, `command` and
`error.message`. This also covers `migrations lint` and `sql lint`.

A command line rejected before the verb starts has no run document. Examples
include an unknown flag, a value that the flag parser rejects and conflicting
flags. A broken output stream can also prevent delivery.

When the target database cannot be opened, or the account cannot see
what the command reads, `error.kind` can identify the reason.

| Kind | Meaning | Where to look |
| --- | --- | --- |
| `database_unreachable` | The server never answered: the host name did not resolve, the address refused or could not route the connection, or the connection timed out before the server completed it. | The host and port in the URL, name resolution, network policy, and whether the server is running. |
| `authentication_failed` | The server did not accept the credentials: a wrong password, an unknown or locked role, an expired password, or no host rule that admits the connection. | The user name and password in the URL, and the server's host rules, such as `pg_hba.conf`. |
| `database_not_found` | The server answered that the database the URL names does not exist. | The database name in the URL. |
| `permission_denied` | The server accepted the credentials and refused the role access to the database, or the role holds no privilege that shows what the command reads there. | The role's privileges: `CONNECT` on the database on PostgreSQL, a grant on the database on MySQL, and what `missing_privileges` lists. |
| `tls_failed` | The TLS handshake failed: the certificate did not verify, the server offers no TLS the URL requires, or the server requires TLS the URL did not use. | The URL's TLS parameters, such as `sslmode`, `sslrootcert`, `ssl-ca` or `tls`, and the server's certificate. |

Ptah reads authentication, database and permission errors from PostgreSQL
and MySQL protocol answers and from SQL Server, Oracle and ClickHouse driver
error numbers. Other drivers can still report a network or TLS failure.
An unknown server answer has no kind.

`kind` is absent for every other failure, including a failure to reach
something other than the target: a dev database, a registry, a Git remote or a
webhook. A kind is read from the driver's error type and never from the text of
a message, so a failure the driver reports only as text has none. The
PostgreSQL driver reports a server that refuses the TLS a URL requires that way.
MySQL answers an account that holds no privilege on a database name with access
denied whether or not the database exists, so that account sees
`permission_denied` rather than `database_not_found`.

A MySQL or MariaDB read of the target refuses when the account cannot see what
the command depends on. `schema drift`, `schema plan` and `schema apply` report
that as `permission_denied`, and `error` adds `missing_privileges`, with one
entry for each kind of object:

- `database` is the database the read could not see all of.
- `objects` is `tables`, which is also the list of views, or `views`,
  `constraints`, `triggers` or `routines`.
- `names` are the objects the read listed and could not read. It is absent when
  the account cannot list that kind at all.
- `privilege` is what the account needs, spelled as `message` spells it.

The same refusal from a database that is not the target, such as the one `--to`
names, has no kind and no `missing_privileges`.

The list may grow. A reader treats a kind it does not know as no kind. The exit
code is `2` for every kind.

## Where a Run Stopped

`ptah schema apply --format json`, `ptah migrations up --format json` and
`ptah migrations down --format json` carry a `failure`
object when a statement reached the database and failed, or the commit that ends
the statements did. `error.message` can quote a row of data and ends with the
statement, so a caller that must not publish data reads this object instead. It
holds no text from the statement or from what the server said.

```json
{
  "statement": 3,
  "statements": 5,
  "sqlstate": "23505"
}
```

| Field | Meaning |
| --- | --- |
| `statement`, `statements` | The 1-based position of the statement the run stopped at, and how many there are. `statement` is `0` when no statement is to blame |
| `commit` | Present and `true` when the statements ran and the commit that ends them failed, as a deferred constraint does |
| `sqlstate` | The SQLSTATE the server answered with |
| `error_number` | The server's error number. It means something only on the engine that gave it: `1205` is a deadlock on SQL Server and a lock wait timeout on MySQL |
| `version`, `version_key` | The migration that failed in `migrations up` or `migrations down` |

The positions of `schema apply` count the entries of the document's `units`, so
`units[statement - 1]` is the one that failed. One entry goes to the server as one
request, whatever the planner merged into it or split out of it: a merged `ALTER
TABLE` is one position, and each statement of a SQLite table rebuild is its own. A
statement of a plan file that holds only comments is not sent and is still counted,
because `units` lists it. In `migrations up` and `migrations down`, positions count the statements of
the migration's body. An executable provider's split of a body into units decides
what its statements are.

Which codes appear depends on what the engine's driver gives. A key the engine has
no value for is absent, never empty:

| Engine | `sqlstate` | `error_number` |
| --- | --- | --- |
| PostgreSQL, CockroachDB, YugabyteDB | Yes | Absent |
| MySQL, MariaDB | Yes | Yes |
| SQL Server | Absent | Yes |
| Oracle | Absent | Yes: `1` for `ORA-00001` |
| ClickHouse | Absent | Yes: the exception code |
| SQLite | Absent | Absent |

Both are absent when the server gave no answer, such as after a lost connection or
a canceled statement, so a position with no code means the outcome of that statement
is not known.

An executable provider reports how many units it confirmed, and gives no SQLSTATE
and no number: the protocol has no field for either. `statement` is then the first
unit it did not confirm, so the provider stopped there or later, and `0` when it
confirmed every unit and its answer was still not a success.

These runs carry no `failure`:

- A run that stopped before its first statement left: a refusal, a failed rehearsal
  on a dev database, a transaction that could not begin. `outcome` already says
  that nothing reached the database.
- A run that stopped at something other than a statement or that commit: a lock lost
  after every statement succeeded, and for `migrations up` or `migrations down` a write to the revision
  table or a failed check.

`failure` says where the run stopped, not what the database holds.

## Interrupts

SIGINT and SIGTERM cancel the running command instead of killing the process
where it stands. The difference is visible when a command holds something that
has to be given back -- a `docker://` dev database is the case that matters,
because a killed process leaves the container running with a copy of the schema
on a published port. Cancelation lets the release the command already defers
actually run.

The command therefore does not stop instantly, and says so: it writes
`interrupt received, releasing resources; interrupt again to stop immediately`
to stderr. A second interrupt reaches the default handler and ends the process
at once, which is the escape hatch for a command that is not watching its
context.

What it prints when it stops is `error: canceled`, whichever call noticed the
cancellation first. That matters because they all notice differently: a store
write answers `save run r-4: context canceled`, a connection pool answers
`driver: bad connection`, and a provider request answers whatever its transport
says — three sentences about one Ctrl-C, none of them about the interrupt.

A **deadline** is not a cancellation and keeps its own wording. A
`--provider-timeout` that expires is a fact about the endpoint, and reporting it
as canceled would take away the one word saying which. An interrupt that arrives
while a command is already failing for its own reason keeps that reason too.

`ptah migrations up` and `ptah migrations down` cancel the statement that is
executing when the interrupt arrives. Migrations that committed before the
signal stay applied. The interrupted migration is recorded as failed, the same
revision row any failed migration leaves, so the revision table agrees with the
signal status. Where its transaction rolls back, as on PostgreSQL, the
interrupted migration changed nothing, and a later `ptah migrations up` refuses
to continue past the failed row.

A signal that arrives once the work is done does not change the status. `ptah
migrations up` whose last migration committed before the interrupt exits `0`,
against a database it fully migrated: there was nothing left for the signal to
stop, and reporting the run as interrupted would send an operator looking for a
migration that never failed. `ptah schema apply` and `ptah schema plan` follow
the same rule, so an apply whose statements committed before the interrupt
exits `0`, in agreement with a `--format json` document that says `applied`. A command
that ends *because* it was interrupted keeps the signal status -- `ptah schema
serve` returns from its own shutdown and exits `130`.

## Diagnostic Prefix

A *process-level diagnostic* is the single line a surface prints when a command
terminates with a failure: the line produced by Ptah's CLI error contract
(`cmdutil.Fail`, the Cobra flag-error and `RunE` wrappers, the post-execution
error normalizer, the compatibility tree's own printers, and the recovered
panic at the process boundary). Its prefix is punctuation owned by the surface,
not by the message, and the only input is which binary printed the line:

| Surface | Prefix | Exit code |
| --- | --- | --- |
| Native `ptah` | `error: ` | `2` |
| Compatibility `ptah-compat` | `Error: ` | `1` |

This holds for every diagnostic in that class, regardless of which package
produced the underlying error. In particular, a `ptah-compat` verb that
delegates to a native command still prints `Error: `, because the user invoked
the compatibility surface.

The rule covers the prefix only. The message text after it is decided per
diagnostic, and the two surfaces decide it differently. Where a cell of the
output-shape register pins a wording, `ptah-compat` matches the pinned community
binary byte for byte: `ptah-compat schema inspect` with no `--url` reports
`required flag(s) "url" not set`, and `ptah-compat migrate status` with none
reports `sql/sqlclient: missing driver. See: https://atlasgo.io/url`. Native
`ptah` keeps its own prose for the same mistake — `ptah migrations status`
reports `database URL is required` — because matching is a promise the
compatibility surface makes and the native tree does not. See the `--url`
diagnostics section of `docs/conformance.md`.

Other stderr output is outside the class and keeps its own format. Report
bodies are the main case: the `Error:` field inside a `migrate status`
dirty-revision block, or inside the Atlas-format checksum report
`ptah-compat migrate validate` writes, is part of that report's format. So are
`warning: ` lines and progress logs, which do not terminate the command.

One report line currently reaches stderr with no prefix at all:
`ptah-compat migrate lint` writes a bare `checksum mismatch` before exiting `1`
when the directory does not match `atlas.sum` and no `--format` was given. That
line is the lint report's integrity finding rather than a process-level
diagnostic — with `--format` the same content is rendered into the report on
stdout — so the prefix rule does not reach it. Its stream is a known
divergence, not an endorsed format.

Implementation: the prefix is an inherited command-tree policy resolved at
print time by walking from the printing command up to the nearest ancestor that
declares one. Only the Atlas-compatible surface declares anything
(`cmdutil.SetErrorPrefixPolicy`, on its root command next to its exit-code
policy); the native tree declares nothing and falls through to the default. Adding a command
or a diagnostic therefore requires no prefix decision.

The walk starts at the printing command, so the nearest declaration wins and a
subtree can declare a prefix that differs from its root's. Ptah's own trees do
not: each declares the policy only on its root. The capability exists because
`cmdutil.AdoptErrorPrefixPolicy` needs it — a `ptah-compat` verb that forwards
to a native command runs that command detached from the compatibility tree, so
it cannot reach the surface's prefix by walking parents and is handed it
directly for the duration of the call.

## Native Commands

The grouped command tree is the native Ptah surface. Ptah is pre-GA, so old
root-level command spellings are removed instead of preserved.

| Command | `0` | `1` | `2` |
| --- | --- | --- | --- |
| `ptah introspect` | Annotated Go model files generated. | Not used. | Usage error, invalid output path, connection failure, schema-read failure, render error, or write error. |
| `ptah schema render` | Schema rendered. | Not used. | Usage error, parse error, unsupported dialect, or render error. |
| `ptah schema export` | Schema exported. | Not used. | Usage, path, parse, render, write, cleanup, empty-export, or Protobuf compatibility failure. See details below. |
| `ptah schema annotations` | Annotation metadata printed or written. | Not used. | Usage error or write error. |
| `ptah schema inspect` | Inspected schema printed, or written under `--output`. | Not used. | Usage error, connection failure, parse failure, dev-database failure, schema-read failure, render error, or write error. |
| `ptah viz` | Schema diagram rendered. | Not used. | Usage error, invalid paths, parse error, unsupported format/theme, missing Graphviz for SVG, SVG render error, or write error. |
| `ptah db read` | Schema read and printed. | Not used. | Usage error, connection failure, or schema-read failure. |
| `ptah db vulnerabilities` | Every target was scanned and no result meets `--fail-on`. | On some target, a result meets `--fail-on`: `findings` fails on an unsuppressed finding at or above `--fail-severity` or a stale advisory snapshot, `incomplete` on any coverage gap, a due or stale snapshot included, and `both` on either. A snapshot is due for 7 days after its `valid_until` and stale after them, or 30 days after retrieval. | Usage error, invalid or missing advisory or suppression input, a target that could not be connected to or read, or report error. The report still lists every target. |
| `ptah db capabilities` | Capability profile printed as text or JSON. | Not used. | Usage error (missing `--db-url`, an invalid `--format` value, an unparsable `--connect-timeout`, or an unknown flag), or connection failure. |
| `ptah db drop-all` | Objects dropped, dry-run output printed, or operation canceled by the user. | Not used. | Usage error, connection failure, input read error, or drop failure. |
| `ptah db start` | The container runs and its URL is printed. | Not used. | Usage error, a URL that is not a `docker://` URL, no container runtime, a container name that is taken, a database that is not empty, or a server or baseline that failed. No container is left. |
| `ptah db stop` | The container is removed with its data. | Not used. | Usage error, no container of that name, a container that `ptah db start` did not start, or a removal that failed. |
| `ptah db verify` | Every assertion ran and held. | An assertion ran and did not hold, or the checks path holds no assertions: nothing was verified, which is not a pass. | Usage error, connection failure, an unreadable or malformed checks path, or an assertion that could not run. |
| `ptah schema compare` | Diff printed, or no diff. | Non-empty diff, or an undecided object or generated column, when `--exit-code` is set. | Usage error, connection failure, parse failure, or diff generation failure. |
| `ptah schema drift` | No drift or undecided object that meets `--severity`, or `--exit-code=false`. | Drift, or a declared object the comparison could not decide, meets `--severity` while `--exit-code=true`. | Usage error, connection failure, parse failure, or report error. |
| `ptah schema diff` | Diff printed, or no diff. | Not used. | Usage error, source failure, invalid selector, an explicit include selection matching neither side, or diff generation failure. |
| `ptah schema plan` | Plan saved, or no statement was planned and no file is written. | Not used. | Usage error, connection failure, parse failure, safety check failure, or plan write failure, including an `--output` directory that does not exist. |
| `ptah schema apply` | Schema applied, dry-run output printed, or the operation canceled at the confirmation prompt. | Not used. | Usage error, connection failure, parse failure, dev-database rehearsal failure, lock failure, a `--plan` whose fingerprint no longer matches the database, a `--require-approval` plan carrying no verified approval, or apply failure. |
| `ptah schema approve` | Plan signed and the signature written beside it. | Not used. | Usage error, unreadable plan, or an `ssh-keygen` signing failure. |
| `ptah schema verify-approval` | Approval verifies, and the principal it belongs to is printed. | Not used. | Usage error, unreadable plan, a plan with no signature file, or an approval that does not verify against the allowed-signers list. |
| `ptah schema push` | Artifact published and its receipt printed. | Not used. | Usage error, source failure, registry or storage failure, or a write-once version tag that already names other content. |
| `ptah schema pull` | Schema written to a new local file. | Not used. | Usage error, an output that already exists, registry or storage failure, an artifact that fails validation, or write error. |
| `ptah schema fmt` | Every `.hcl` file is canonically formatted, or the files that were not have been rewritten. | Not used. | Usage error, an unreadable path, a file that does not parse as HCL, a write error, or `--check` finding files that are not canonically formatted. |
| `ptah schema lineage` | Lineage printed, including when views landed under `undecided`. | Not used. | Usage error, source read failure, or parse failure. |
| `ptah schema stats` | Object counts printed as OpenMetrics. | Not used. | Usage error, including a missing `--db-url`; connection failure; schema-read failure; or feature-reporting failure. |
| `ptah schema security` | No finding meets `--fail-on`, or `--fail-on=none`. | Findings meet `--fail-on`. | Usage error, connection failure, an unreadable `--role-usage` file, or report error. |
| `ptah schema lint` | No finding with `error` severity. | One or more findings with `error` severity. | Usage error (no `--dialect` or no source), parse failure, invalid lint configuration, or a schema the dialect cannot render. |
| `ptah schema validate` | No structural problem found in any target. | One or more structural problems found; each is printed on its own line. | Usage error (no `--dialect`, no source, or an unknown flag), cancellation, or failure to perform validation. |
| `ptah schema serve` | Not used. The process serves until it is interrupted, and an interrupt exits `130`. | Not used. | Usage error, a missing database URL, an invalid project configuration in the working directory, or a listen address that cannot be bound. |
| `ptah schema test` | Every schema test case passed. | One or more cases failed. | Usage error (including two desired-schema selectors at once, a database source whose dialect differs from `--db-url`, or a non-SQLite database source with no `--db-url`), invalid or unreadable cases, connection failure, interrupted run, desired-schema parse/apply failure, or report error. |
| `ptah migrations lint` | No findings above `--fail-on`, or `--fail-on=none`. | Findings meet `--fail-on`. | Usage error, invalid config, unreadable migration directory, dev-database connection failure, SQL replay failure, or report error. |
| `ptah migrations test` | Every migration test case passed. | One or more cases failed. | Usage error, invalid or unreadable cases, connection failure, interrupted run, migration/schema setup failure, or report error. |
| `ptah sql lint` | No SQL lint findings with `error` severity. | One or more SQL lint findings with `error` severity. | Usage error, unreadable SQL input, unsupported dialect, a `--server-version` value that names no server, or report error. |
| `ptah migrations plan` | Migration SQL generated, or no schema changes. | Not used. | Usage error, connection failure, parse failure, safety check failure, or render error. |
| `ptah migrations generate` | Migration file generated, or no migration needed. | Not used. | Usage error, connection failure, parse failure, shadow verification failure, safety check failure, or write error. |
| `ptah migrations create` | Empty migration files created. | Not used. | Usage error, invalid directory, or write error. |
| `ptah migrations checkpoint` | Checkpoint written, or dry-run output printed. | Not used. | Usage error, migration directory error, shadow-database failure, replay failure, or write error. |
| `ptah migrations data` | Data migration written, dry-run output printed, or no row has drifted. | Not used. | Usage error, connection failure, unreadable annotations or row files, a refused update, delete or protected table, or write error. |
| `ptah migrations import` | Migrations converted and written, or dry-run output printed. | Not used. | Usage error, a source tool that is unknown or not detected, a source that cannot be converted, or write error. |
| `ptah migrations baseline` | Existing migrations recorded as applied, or dry-run output printed. | Not used. | Usage error, connection failure, migration directory error, verification failure (including a declared object the verification could not check, unless `--force` is set), or write error. |
| `ptah migrations up` | Pending migrations applied, or dry-run output printed, including when the migration log lost an entry, which `--format json` reports. | The drift check, asked for by `--check-drift` or an `atlas.hcl` `check "migrate_apply"` block, found that the database schema differs from the schema its applied migrations produce; nothing was applied. | Usage error, connection failure, migration directory error, integrity verification failure, a drift check that could not compare the database with its history, lint/safety gate failure, pre-migration check failure, pre-flight hook failure, lock failure, or migration execution failure. |
| `ptah migrations rollout plan` | The definition is valid, and its stages are printed. | Not used. | Usage error, or an unreadable or invalid definition. |
| `ptah migrations rollout run` | Every stage succeeded. | The rollout ran, and a stage failed or was blocked; the state file says which target did what. | Usage error, invalid definition, a refused `PTAH_*` variable, an existing state file, a held state lock, or a release that cannot be bound. |
| `ptah migrations rollout resume` | Every stage succeeded. | The rollout ran, and a stage failed or was blocked; the state file says which target did what. | Usage error, invalid definition, a refused `PTAH_*` variable, a missing or unreadable state file, a held state lock, or a plan or release that does not match the state. |
| `ptah migrations down` | Requested rollback applied, or dry-run output printed, including when the migration log lost an entry, which a closing notice reports. | Not used. | Usage error, connection failure, migration directory error, a dirty revision an earlier run left, whatever the target, pre-flight hook failure, lock failure, or rollback failure. |
| `ptah migrations repair` | Migration revision repaired, or dry-run output printed. | Not used. | Usage error, connection failure, revision lookup failure, a dirty revision that records nothing applied and no statement in flight, and so has nothing to finish, or repair failure. |
| `ptah migrations set` | Revision boundary moved, or dry-run output printed. | Not used. | Usage error, connection failure, migration directory error, a version the directory does not hold, lock failure, or write error. |
| `ptah migrations status` | Status printed, including pending migrations by default. | The database is not up to date with the directory when `--exit-code` is set: pending migrations exist, an applied migration's file no longer accounts for the checksum the database recorded, or the directory holds no file for an applied migration at all. | Usage error, connection failure, migration directory error, or status-read failure. |
| `ptah migrations log` | Log printed, including when it holds no entry. | Not used. | Usage error, connection failure, or log-read failure. |
| `ptah migrations tag` | Tag recorded, listed or removed. | Not used. | Usage error, connection failure, a version no rollback can use, a tag that `--delete` does not find, or write error. |
| `ptah migrations drift` | The database matches the schema its applied migrations produce; over an env's targets, every target does. | The database differs from that schema; the report names each difference and the statements that would bring the database back, and lists beside it any object the comparison could not decide on. Over an env's targets, a target differs and every target could be compared. | Usage error, connection failure, migration directory error, integrity verification failure, lock failure, or a comparison that could not decide: the history cannot be replayed, the shadow database cannot be used, or the comparison could not decide on an object the applied migrations create. Over an env's targets, a target could not be compared. |
| `ptah migrations ls` | Migration files listed, or nothing printed when the directory holds none. | Not used. | Usage error, invalid directory, invalid migration format, or integrity verification failure under `--verify-sum`. |
| `ptah migrations show` | Migration SQL printed. | Not used. | Usage error, invalid directory or version, a version the directory does not hold, a version with no migration in the requested direction, or integrity verification failure under `--verify-sum`. |
| `ptah migrations hash` | Integrity file written. | Not used. | Usage error, invalid directory, invalid migration format, or write error. |
| `ptah migrations validate` | Integrity file matches the migration directory, and optional `--dev-url` SQL replay succeeds. | Migration content drift found. | Usage error, missing or unreadable integrity file, invalid directory, invalid migration format, dev-database connection failure, or SQL replay failure. |
| `ptah migrations edit` | Migration edited and the integrity file rewritten. | Not used. | Usage error, invalid directory or version, missing migration, refused because already applied without `--force`, database connection failure, editor failure, or write error. |
| `ptah migrations rebase` | Migration re-timestamped to the end of history and the integrity file rewritten. | Not used. | Usage error, invalid directory or version, missing migration, already last, refused because already applied without `--force`, database connection failure, or write error. |
| `ptah migrations rm` | Migration deleted and the integrity file rewritten. | Not used. | Usage error, invalid directory or version, missing migration, refused because already applied without `--force`, database connection failure, or write error. |
| `ptah migrations push` | Artifact published and its receipt printed. | Not used. | Usage error, migration directory error, integrity verification failure under `--verify-sum`, a replay under `--store-schemas` that failed, registry or storage failure, or a write-once version tag that already names other content. |
| `ptah migrations pull` | Directory written. | Not used. | Usage error, an output that already exists, registry or storage failure, an artifact that fails validation, or write error. |
| `ptah oci login` | Credential verified and stored. | Not used. | Usage error, a credential the registry refused, registry failure, or write error. |
| `ptah oci logout` | Stored credential removed. | Not used. | Usage error, or no stored credential for the registry. |
| `ptah oci inspect` | Manifest printed. | Not used. | Usage error, or registry failure. |
| `ptah oci resolve` | Digest printed. | Not used. | Usage error, or registry failure. |
| `ptah oci tags` | Tags listed. | Not used. | Usage error, or registry failure. |
| `ptah oci tag` | Every alias moved. | Not used. | Usage error, or registry failure. The error names the aliases that had already moved. |
| `ptah oci copy` | Artifact copied. | Not used. | Usage error, or registry failure. |
| `ptah oci referrers` | Attached metadata listed. | Not used. | Usage error, or registry failure. |
| `ptah oci fetch` | Payload printed or written. | Not used. | Usage error, no matching referrer, several candidates, registry failure, or write error. |
| `ptah oci reindex` | Every attachment is listed in the registry index. | Not used. | Usage error, registry failure, or an attachment that is still missing from the index after the repair. |
| `ptah oci capabilities` | Registry support printed, including when the registry has no referrers API. | Not used. | Usage error, or a registry that could not be asked. |
| `ptah oci verify` | Every requirement of the policy holds. | Not used. | Usage error, an unreadable policy or one with no requirement, registry failure, or a requirement that does not hold. |
| `ptah inference describe` | What the specification says, printed as text or JSON. | Not used. | Usage error, no `--spec` or `--release`, an unreadable or invalid specification, an unreachable release, or a release whose specification is not the one it records. |
| `ptah inference probe` | Every provider check passed. | One or more provider checks did not pass. | Usage error, an invalid `--format` value, no `--spec` or `--release`, an unreadable specification, or a credential reference that cannot be resolved. |
| `ptah inference plan` | Plan printed with no blockers. | Not used. | A blocked plan still prints and Ptah publishes or writes the requested record before it exits with `2`. A usage, connection, specification, schema read or record failure also exits with `2`. |
| `ptah inference prepare` | Target column, run state and outbox created, or already there. | Not used. | Usage error, connection failure, specification failure, or a create failure. |
| `ptah inference backfill` | Source embedded into the generation, or the run resumed and finished. | Not used. | Usage error, connection failure, lease loss, provider failure, or target write failure. |
| `ptah inference catchup` | Source changes processed into the generation. | Not used. | Usage error, connection failure, a consistency mode that records no boundary, provider failure, or target write failure. |
| `ptah inference index` | Vector index built and valid, or the specification declares none. | Not used. | Usage error, connection failure, or an index build that failed or left an invalid index. |
| `ptah inference abandon` | Run permanently ended without deleting its generation or vectors. | Not used. | Usage error, no reason given, connection failure, a complete run, or an abandonment that would leave an active or maintained generation without another usable live feeder; an outbox feeder needs a durable resume position. |
| `ptah inference pause` | Run paused at its last checkpoint. | Not used. | Usage error, no reason given, connection failure, or a run that cannot be paused from its current state. |
| `ptah inference resume` | Paused run returned to running. | Not used. | Usage error, connection failure, or a run that is not paused. |
| `ptah inference verify` | Every deterministic layer passed. | One or more blocking findings. | Usage error, connection failure, or a read failure. |
| `ptah inference evaluate` | Retrieval measured and within every configured tolerance. | A retrieval score failed a configured threshold, or a required key was missing. | Usage error, connection failure, an unreadable corpus, or a provider or search failure on the candidate or baseline. |
| `ptah inference status` | Status printed, including a generation that is not ready. | The generation is not verified and cutover-ready when `--require-ready` is set. | Usage error, an invalid `--format` value, connection failure, or a read failure. |
| `ptah inference cutover` | Pointer moved to the generation. | Not used. | Usage error, connection failure, a refused cutover, a missing or mismatched approval, or a pointer move that failed. |
| `ptah inference rollback` | Pointer moved back to the previous generation. | Not used. | Usage error, connection failure, a previous generation that is not eligible, or a pointer move that failed. |
| `ptah inference retire` | Generation destroyed. | Not used. | Usage error, connection failure, a refused retirement, a missing or mismatched approval, or a drop failure. |
| `ptah seed` | Seed files applied or already applied. | Not used. | Usage error, protected environment rejection, connection failure, invalid seed files, or seed execution failure. |
| `ptah project inspect` | What Ptah reads from the project file, and what it ignores, printed. | Not used. | Usage error, or an unreadable or invalid project file. |
| `ptah project adopt` | Project file rewritten, nothing to rewrite, or `--check` found the project native-ready. | Not used. | Usage error, an unreadable or invalid project file, a setting Ptah does not act on, a compatibility setting with no native spelling, a project that `--check` finds not native-ready, or a database that `--preflight` finds not ready. |
| `ptah providers list` | Catalog and configured providers listed. | Not used. | Usage error, or an invalid provider manifest. |
| `ptah providers install` | Provider stored, or already in the store. | Not used. | Usage error, an engine with no catalog entry, download failure, a checksum that does not match, or write error. |
| `ptah providers check` | Provider started and its identity confirmed. | Not used. | Usage error, an invalid provider manifest, or a provider that did not start or reported another identity. |
| `ptah skill list` | Skills listed. | Not used. | Usage error. |
| `ptah skill install` | Skills installed, or already in place. | Not used. | Usage error, an unknown skill, a file with other content without `--overwrite`, or write error. |
| `ptah mcp` | The client closed the session. | Not used. | Usage error, or a workspace or database setting that is refused. |
| `ptah assist` | The conversation ended, including one in which a request failed. | Not used. | Usage error, a profile that is missing or has no credential, or a refused workspace setting. |
| `ptah assist explain` | The model answered. | The run started and ended with an error, such as a lost endpoint or a reached tool-call limit. The result up to that point is printed. | Usage error, a profile that is missing or has no credential, a session that does not exist, or a refused workspace setting. |
| `ptah assist context` | What the question would send printed. | Not used. | Usage error, or a profile that is missing or has no credential. |
| `ptah assist provider list` | Profiles listed. | Not used. | Usage error, or an invalid configuration file. |
| `ptah assist provider test` | The profile can be used. | The endpoint did not answer, answered with an error, refused the credential, or serves a model that cannot call a tool. | Usage error, or a profile that is missing or has no credential. |
| `ptah assist sessions list` | Conversations listed. | Not used. | Usage error, or an unreadable session directory. |
| `ptah assist sessions show` | Conversation printed. | Not used. | Usage error, or a conversation that does not exist. |
| `ptah assist sessions delete` | Conversation removed. | Not used. | Usage error, a conversation that does not exist, or a delete failure. |
| `ptah assist sessions prune` | Old conversations removed, or none was old enough. | Not used. | Usage error, or a delete failure. |
| `ptah license` | License notice printed. | Not used. | Usage error. |
| `ptah version` | Version information printed. | Not used. | Usage error. |

### `ptah schema export`

Exit code `2` covers invalid paths; parse, render, write, and cleanup failures;
Go input with no annotations or no exportable HCL objects; and Protobuf
compatibility refusals. Protobuf export refuses previous output that is foreign,
modified, malformed, package-mismatched, or written by an unsupported export
version. It also refuses unresolved type-removal, incompatible-change, and
name-reuse policy violations.

## Atlas-Compatible Command Surfaces

The Atlas-compatible commands live in the separate `ptah-compat` binary, the
drop-in Atlas replacement; invocations below use the `ptah-compat` binary
name. They either translate implemented Atlas-compatible flags and
delegate to the matching native command, or execute Ptah-owned Atlas-shaped
behavior such as migration apply, the license notice, or schema formatting.

| Atlas-compatible command | Behavior |
| --- | --- |
| `ptah-compat version` | `ptah version` |
| `ptah-compat license` | Ptah license notice |
| `ptah-compat migrate apply` | Atlas-format apply path equivalent to `ptah migrations up` |
| `ptah-compat migrate down` | Non-interactive rollback through the same engine as `ptah migrations down`; with `--format`, an Atlas Go-template down report (no confirmation prompt, same success/failure codes) |
| `ptah-compat migrate diff` | Atlas-style migration diff from a supported desired schema source, `atlas.sum` update, or dry-run output printed |
| `ptah-compat migrate import` | Import local migrations into a separate directory and write `atlas.sum` |
| `ptah-compat migrate status` | Atlas-format migration status with Atlas revision-table metadata |
| `ptah-compat migrate hash` | `ptah migrations hash` |
| `ptah-compat migrate validate` | Atlas-format integrity validation with Atlas checksum diagnostics |
| `ptah-compat migrate lint` | `ptah migrations lint` |
| `ptah-compat migrate checkpoint` | `ptah migrations checkpoint` |
| `ptah-compat migrate test` | `ptah migrations test` |
| `ptah-compat migrate edit` | `ptah migrations edit` |
| `ptah-compat migrate rebase` | `ptah migrations rebase` |
| `ptah-compat migrate rm` | `ptah migrations rm` |
| `ptah-compat migrate ls` | `ptah migrations ls`, with the Atlas checksum gate always on |
| `ptah-compat migrate show` | `ptah migrations show`, with the Atlas checksum gate always on |
| `ptah-compat schema inspect` | Atlas-shaped schema inspection |
| `ptah-compat schema apply` | Local Atlas-style schema apply |
| `ptah-compat schema diff` | Local Atlas-style schema-file diff |
| `ptah-compat schema fmt` | Format local `.hcl` files |
| `ptah-compat schema test` | `ptah schema test` |
| `ptah-compat schema validate` | `ptah schema validate` |
| `ptah-compat migrate push` | Publish migrations to the configured repository |
| `ptah-compat schema push` | Publish the schema to the configured repository |
| `ptah-compat schema plan` | Local Atlas-style plan computation saved to a fingerprinted plan file; `new`, `validate`, `lint` and `test` are implemented; the registry sub-verbs stay boundary stubs. `lint` exits 0 with findings reported unless `PTAH_ATLAS_PLAN_LINT_FAIL_ON_ERROR=1` makes an error-severity finding exit 1 |

`ptah-compat` reports its version through the `version` command only. It
deliberately carries no `--version`/`-v` flag — the command set it mirrors
carries neither, and both spellings are rejected as unknown flags with exit 1.
The native `ptah` binary does accept all three spellings and prints the same
block for each.

These registered boundary commands use Ptah-owned diagnostics: `--help` reports
that the command is not implemented and exits `0`, while direct execution
reports the same status and exits `1`. All other reported failures on
the `ptah-compat` binary, including unsupported flags, malformed input,
missing files, configuration errors, and database failures, also exit `1`.
This normalization applies only to the compatibility tree; equivalent native
Ptah command failures keep exit code `2`.

An unknown root command exits `1` and writes Atlas's `unknown command`
diagnostic plus `atlas --help` guidance to stderr. It is reported before any
flag, whatever flags come before or after it, `--help` included, as Atlas CE
reports it: an unknown `security` verb followed by `--url` is reported as
`unknown command "security"`, not as `unknown flag: --url`. An unknown root
flag is reported as `unknown flag` only when no argument names a command.
Atlas CE treats an extra
token under the `migrate` or `schema` command group differently: it prints that
group's help to stdout and exits `0`. Both compatibility surfaces preserve this
distinction. The same group behavior applies to `completion`; an extra token
after a concrete shell command exits `1` with Atlas's leaf-command diagnostic.

Successful `migrate validate` runs are silent, including successful
`--dev-url` SQL replay. Checksum mismatches exit `1`, write Atlas's recovery
guidance to stdout, and write `Error: checksum mismatch` to stderr. A missing
`atlas.sum` uses the same stdout guidance and writes
`Error: checksum file not found` to stderr. Entry-level drift also identifies
the first mismatched `atlas.sum` line, file, and reason. The native
`ptah migrations validate` command keeps its own success and error diagnostics:
malformed or missing sum files are usage failures with exit `2`, while valid
integrity drift exits `1` with Ptah's native drift report.

`migrate apply`, `migrate status`, and `migrate set` refuse the same two
directory states with the same exit code and the same output, before they open
the target database: a mismatched `atlas.sum` and a missing one
([#974](https://github.com/stokaro/ptah/issues/974) extended the gate from
`apply` alone to all three).

- On `migrate set` the refusal also precedes the positional-version check, so a
  wrong argument count on an unverified directory still reports the checksum
  error.
- The missing-file refusal requires at least one top-level `.sql` file. A directory
  with none exits `0` with `No migration files to execute`.
- Directories read through `?format=` are gated the same way on `migrate apply`,
  over the file set Atlas covers for that layout, so a golang-migrate down file
  and a Flyway undo file are outside the check and a layout that carries no
  `atlas.sum` and whose covered set is empty is not refused. A hashed directory
  whose covered set is empty is still verified, and a drifted one exits `1`.
- `migrate lint` accepts a missing `atlas.sum` and refuses a mismatched one.

Native `ptah migrations up` verifies a hashed directory the same way (exit `2`
with Ptah's drift report) but applies a never-hashed directory unless
`--verify-sum` is passed.
