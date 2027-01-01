---
title: Configure agent permissions
description: Limit which schemas, databases, and artifacts a Ptah agent session may read or change.
type: how-to
audience:
  - "platform-engineer"
readerQuestion: "How do I constrain a Ptah MCP or Assist session?"
goal: "Configure explicit read and write authority for one agent session."
sourceOfTruth:
  - "internal/agentpolicy"
  - "internal/mcpserver"
  - "internal/cli/mcp"
generated: false
searchAliases:
  - MCP approval policy
  - agent allow-write
overlaps:
  - "/operate/ai-agents/"
  - "/operate/ai-agent-changes/"
disposition: keep
---

Every Ptah tool asks the capability policy before doing work. Authority comes
from the operator who starts the process; repository content can narrow it but
cannot grant more.

## Choose artifact access

These configurations widen access one step at a time:

```bash
# Reading tools, with no configured source.
ptah mcp

# Read a declared schema.
ptah mcp --schema-source-root ./schema

# Read and preview migration artifacts.
ptah mcp --workspace . --migrations-dir ./migrations --dialect postgres

# Ask before applying each migration patch.
ptah mcp --workspace . --migrations-dir ./migrations --dialect postgres \
  --allow-write migrations

# Apply without a prompt when the client cannot ask.
ptah mcp --workspace . --migrations-dir ./migrations --dialect postgres \
  --allow-write migrations --auto-approve
```

`--allow-write` accepts `migrations`, `schema`, and `tests`. Each class also
requires its directory flag. A class you do not name cannot be written,
regardless of the model's request.

A flag that would do nothing stops the server, so a forgotten partner flag does
not go unnoticed. The directory, `--dialect`, `--server-version`, grant,
`--auto-approve` and `--audit-log` flags need `--workspace`. The same rule holds
for a value from a `PTAH_*` variable:

```text
error: PTAH_DIALECT: --dialect needs --workspace: without a workspace only the reading tools are served
```

Deletion needs a separate grant. For example, `--allow-write migrations
--allow-delete migrations` lets the agent request deletion of a migration.
An update to empty or whitespace-only content needs that same permission.
The approval prompt labels the operation `empty`. Both grants require
approval unless you set `--auto-approve`. A project policy can narrow them.

A write grant alone allows a complete rewrite with nonblank text, even a
single SQL comment. Review the diff, especially for a migration recorded
in `ptah.sum`. A refreshed checksum cannot tell whether the migration
still does the same work.

Give each class a directory of its own. `ptah mcp` and `ptah assist` do not
start when two artifact directories are the same or one is inside the other,
such as `--schema-dir db` with `--migrations-dir db/migrations`, and the error
names both flags. A grant for one would otherwise write the other's files.

Some files no class writes:

- anything below `.git` or `.ptah`, and no artifact directory can be inside
  them;
- `ptah.sum` and `atlas.sum`. Ptah rewrites the integrity file after a
  migration patch;
- for `schema` and `tests`, a SQL file or a file named as a migration in a
  directory that holds `ptah.sum` or `atlas.sum`, because it is a migration
  directory even when `--migrations-dir` does not name it. Ptah also applies
  the migrations in the subdirectories of a `ptah.sum` directory, so a file
  named as one, such as `0000000002_drop.up.sql` or `R__views.sql`, cannot be
  written there either. Test documents kept beside migrations stay writable.

A patch also cannot write through a symbolic link to a directory.
When a schema source is a directory, the agent tools reject symbolic links
ending in `.sql` or `.hcl` with `unsafe_path`.

## Configure database inspection

The operator supplies the connection and class; the model never supplies or
sees the URL:

```bash
ptah mcp \
  --database-url "postgres://reader@db.internal:5432/app?sslmode=require" \
  --database-class dev \
  --allow-database-inspect ask
```

Without an explicit override, database classes resolve as follows:

| Class | Default verdict |
| --- | --- |
| `ephemeral` | allow |
| `dev` | ask for each read |
| `target` | ask for each read |
| `production` | deny; no flag on this surface widens it |
| `unclassified` | deny |

`--database-class`, `--database-name` and `--allow-database-inspect` need
`--database-url`. Ptah refuses to start with `--allow-database-inspect ask` or
`--allow-database-inspect allow` for a `production` or `unclassified`
database. Omitting `--database-class` selects `unclassified`.

The approval prompt and `describe_session` show the server and database
selected by the driver for PostgreSQL, SQL Server and ClickHouse. This
includes host and database overrides in the URL. A SQL Server instance
appears with the server name. If the driver cannot read the target, Ptah
marks it unknown. The `--database-name` flag sets the label separately.

Ptah does not infer the class from a database or hostname. Approval binds to the
exact configured target, not to every database with the same class.
`--auto-approve` applies to artifact patches and grants no database access.

### Keep the URL out of the command line

`--database-url` also takes a reference: `env:NAME` reads the URL from an
environment variable, and `file:PATH` from a file. `ptah assist` takes the same
references.

```bash
ptah mcp \
  --database-url "file:/run/secrets/app-database-url" \
  --database-class dev \
  --allow-database-inspect ask
```

Ptah reads the reference at startup and again for each connection. A job that
writes a new password or a short-lived token into the file therefore needs no
restart of the server. The file must be readable by its owner alone. A reference
that cannot be read stops the command, and so does one that names a bare
password instead of a URL.

Only the login may change: the password, a parameter that holds a password or a
token, and the user name where the URL names a database. The user name has to
stay on Oracle, where it names the schema, and on an engine a provider serves.
If the URL names another server, database or connection option than at startup,
the call is refused, because the class and the approvals belong to the database
you started with.

Percent-encode a reserved character in the password and in the parameters: write
`@` as `%40`, `#` as `%23` and `/` as `%2F`. With a raw `@` or `#` anywhere beside
the login, as in `?application_name=me@host`, Ptah cannot tell where the login
ends. It then refuses a later change of the URL, and the error says so.

## Serve a database through a provider

A database whose engine an executable provider serves is read through that
provider. Name it when you start the server, with the flags the native commands
use:

```bash
ptah mcp \
  --database-url "ydb://ydb.internal:2136/app" \
  --database-class dev \
  --allow-database-inspect ask
```

The `ydb://` address selects the provider `ptah providers install ydb`
installed, and `--provider-engine ydb` asks for it explicitly.
`--provider-config` names a manifest of trusted provider builds instead, for a build of your own; [Test an executable
provider](../../extend/executable-providers/) describes both. Ptah selects the
provider for the `--database-url` address, verifies and starts it before the
client connects, and stops it when the session ends. A provider flag without
`--database-url` is refused, because no tool would use the process.
`--provider-exchanges`, which records each comparison with the provider, is
refused the same way. No provider flag reads an environment variable.

`read_database`, `inference_plan` and `inference_status` then reach the
database through the provider. The inference tools read the run state from its
embedding store, and a provider whose engine keeps none is refused by name. No
tool argument names a manifest, an engine or an executable. A call that adds
one is refused against the tool's input schema, so a model cannot start a
process or choose the one that serves it.

## Understand `allow`, `ask`, and `deny`

| Verdict | Result |
| --- | --- |
| `allow` | The operation proceeds. |
| `ask` | The call returns an input request; a capable client presents it and retries with the answer. |
| `deny` | The call refuses and names the capability or configuration that would change the result. |

A client that cannot present a prompt treats `ask` as a refusal. It never
promotes the operation to `allow`. An approval prompt identifies the capability,
artifact, paths, before and after digests, and patch content address.
The prompt shows a diff for each file. Ptah quotes each line and escapes
control characters. If the prompt reports omitted bytes, read the matching
`preview_patch` result before approving. Decline if you cannot see the
full change.

## Narrow authority from the repository

A project may contain `.ptah/agent-policy`:

```text
# No agent session may change declarative tests in this repository.
artifact.write:tests deny
```

Repository policy can only remove authority. A rule that tries to grant more
than the process flags is ignored and reported by `describe_session` under
`ignored_policy_rules`. A rule that repeats the verdict of the process flags
changes nothing, and `decided_by` goes on to name the flags as the place to
change.

## Run non-interactively

A CI job has nobody to ask. Grant only the artifact class the job needs and add
`--auto-approve` deliberately:

```bash
ptah mcp --workspace . --migrations-dir ./migrations --dialect postgres \
  --allow-write migrations --auto-approve
```

Without `--auto-approve`, a non-interactive client receives this refusal:

```text
approval_unavailable: "artifact.write:migrations": operation requires approval
and this session cannot ask. This client cannot present an approval prompt. The
operator grants the capability outright when starting the server, for example:
ptah mcp --workspace . --allow-write=migrations --auto-approve. Naming a class
without --auto-approve asks for each patch, which is what could not be done here.
```

Auto-approval removes the prompt. Path containment, capability policy, digest
checks, and verification gates still run.

`ptah assist explain` can drive the same tools in a one-shot job:

```bash
ptah assist explain "does the newest migration match the declared schema?" \
  --workspace . --migrations-dir ./migrations --dialect postgres \
  --non-interactive --ephemeral --format jsonl > agent-run.jsonl
```

Exit `0` means the run finished, `1` means a provider or execution limit stopped
it, and `2` means configuration was invalid. The answer record's `verified`
field is true only when at least one Ptah tool answered.

Keep the audit log as a CI artifact. The server announces its path at startup;
each JSON line records the schema version, decision, policy layer, approvals,
paths, digests, and gates, including refusals.
