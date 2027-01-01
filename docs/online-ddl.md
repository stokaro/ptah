# Online DDL for MySQL/MariaDB (gh-ost / pt-online-schema-change)

`ALTER TABLE` on a large MySQL or MariaDB table can block writes for minutes
to hours. Production teams route such changes through
[gh-ost](https://github.com/github/gh-ost) or
[pt-online-schema-change](https://docs.percona.com/percona-toolkit/pt-online-schema-change.html),
which rebuild the table as a shadow copy with row-level catch-up and swap it
in with a near-instant rename.

`ptah migrations up` / `ptah migrations down` can invoke these tools for you
(issue #173). Routing happens two ways.

## Interrupted migrations

On Unix, Ptah sends the tool SIGTERM when you cancel a migration. It waits
up to five seconds for cleanup before forcing the tool to stop. On systems
without this signal, cancellation can stop the tool immediately.

After an interruption, check the table before retrying. In particular,
pt-online-schema-change can leave triggers that copy writes to a shadow
table. Verify which table holds the live data and which triggers belong to
the interrupted run. Drop those triggers first. Dropping their shadow table
while the triggers still run can break writes to the live table.

## Per-migration directive

The tools use their own connections. On MySQL and MariaDB the default
`--tx-mode file` refuses a statement that might run outside the migration
transaction. Put `-- +ptah no_transaction` in each affected up and down
file, or run with `--tx-mode none`.

```sql
-- +ptah no_transaction
-- +ptah online_ddl_tool=ghost
ALTER TABLE users ADD COLUMN bio TEXT;
```

Use the native commands for these migrations. `ptah-compat migrate apply`
refuses a migration that selects a tool with `online_ddl_tool` or names an
`atlas:executor`. This check runs before the first statement, even when the
environment lists no executors. It prevents an unexpected blocking ALTER.

The directive selects a tool (`ghost` or `pt-osc`) for `ALTER TABLE` statements
in the migration. Other statements run on the migration connection.
`online_ddl_tool=none` opts the migration out of automatic threshold routing.

The online-DDL directive must appear **before the first executable statement**.
Blank lines and indentation are fine; a line below the statements is not, and
Ptah reports such a line at `WARN` on stderr rather than dropping it in silence.
Other directive families retain their own documented rules: ordered
`-- +ptah check` directives are position-independent, while Atlas directives
such as `atlas:txmode` and `atlas:checkpoint` have stricter header positions.

Directives work without any configuration file.

An unknown directive value stops the run before it applies any migration.
For example, a file with `online_ddl_tool=gh-ost` and an `ALTER TABLE`
in the default transaction mode can fail the transaction check first.

```text
error: error running migrations: migration 1 cannot run tx-mode file statement 1 because a statement interceptor would execute it outside Ptah's transaction witness on a MySQL-family database; use tx-mode none for this migration
```

With `--tx-mode none` the error names the file and the value.

```text
error: error running migrations: invalid migration directives in 0000000001_add_bio.up.sql: unknown online_ddl_tool directive value "gh-ost": expected ghost, pt-osc or none
```

## Automatic routing via ptah.yaml

Create a `ptah.yaml` next to where you run the CLI (or pass `--config`):

```yaml
online_ddl:
  tool: ghost            # or pt-osc
  threshold_rows: 1000000
  fallback: error        # optional: error or plain
  args:
    - --allow-on-master
    - --max-load=Threads_running=25
```

With `online_ddl.tool` set, mark every file that contains an eligible
`ALTER TABLE` with `-- +ptah no_transaction` or run with `--tx-mode none`.
This includes empty tables. Ptah checks the transaction mode before it
estimates the row count. To keep file mode, opt out of tool routing for
that file with `-- +ptah online_ddl_tool=none`.

After that check, eligible `ALTER TABLE` statements route through the tool
when the target table's estimated row count from `information_schema.TABLES`
reaches `threshold_rows`. Smaller tables get a plain `ALTER`.
`args` are appended verbatim to every tool invocation — this is where
deployment-specific switches belong.

Native `ptah migrations up` and `down` require `--allow-config-exec` or
`PTAH_ALLOW_CONFIG_EXEC=1` when `online_ddl.args` supplies tool arguments.
An option can run a program. Selecting a tool by name alone, including
with a migration directive, needs no extra permission.

MySQL 8 and later bypass the cached `information_schema` statistics for
the row estimate. InnoDB can still return an approximate count. When the
estimate is below the threshold, the log reports both values.

`online_ddl` can also live inside a named `ptah.yaml` environment selected
with `--env`. Environment-specific values override top-level defaults. Explicit
empty values clear inherited settings, so an environment can disable automatic
routing with:

```yaml
online_ddl:
  tool: ghost
  threshold_rows: 1000000

env:
  local:
    online_ddl:
      tool: ""
      threshold_rows: 0
```

Migration commands consume this policy from the same typed project-config value
as the database URL and migration settings. Ptah does not reopen `ptah.yaml`
before execution, so one command cannot combine settings from different
generations of a concurrently replaced config file.

## Fallback behavior

Fallback behavior depends on how the tool was selected:

- an explicit `-- +ptah online_ddl_tool=...` directive defaults to
  `fallback=error`, so a missing/non-executable tool aborts and no plain
  `ALTER TABLE` is applied;
- automatic threshold routing defaults to `fallback=plain`, preserving the
  original warning + plain ALTER behavior for opportunistic routing;
- `online_ddl.fallback: error | plain` overrides those defaults globally;
- `-- +ptah online_ddl_fallback=error | plain` overrides the policy for one
  migration file, including migrations that rely on directives with no config
  file;
- under `fallback=error`, a missing/non-executable tool or row-count estimate
  failure aborts before the statement reaches the migration connection;
- pt-online-schema-change takes no TLS settings from Ptah. When the database URL
  demands TLS with `tls`, `ssl-ca` or `ssl-mode`, Ptah refuses the statement before the tool
  starts. The default of threshold routing does not count here: a plain
  `ALTER TABLE` runs on Ptah's own connection, which follows the URL, only when
  the configuration or the directive says `plain`. gh-ost gets the TLS settings
  of the URL for server verification. It has no option that leaves out only the
  host name, so a URL with `ssl-mode=VERIFY_CA` is refused for gh-ost under the
  same rules as for pt-online-schema-change. Ptah refuses both external tools when
  the URL requires a client certificate with `ssl-cert` and `ssl-key`.
  If the selected tool is installed, this refusal also applies with
  `fallback: plain`. Use the built-in connection directly for that change.
- the dialect is not MySQL/MariaDB → directives are ignored with a warning;
- the tool itself exits non-zero → the migration **fails** (no silent
  fallback once the tool has started: it may have left a shadow table
  behind, and rerunning a plain ALTER on top could double-apply).

`--dry-run` logs the tool invocation that would run without executing it.

## Primary and unique keys with gh-ost

Ptah refuses to send an `ALTER TABLE` that adds a primary or unique key to
gh-ost. This covers table constraints and inline keys on added, modified, or
changed columns, whether a directive or the row threshold selected gh-ost.
Its copy uses `INSERT IGNORE`, which can skip rows that violate the new key.
Use `-- +ptah online_ddl_tool=none` to run a plain `ALTER TABLE` and let the
database check the constraint.

The same copy can coerce data when a column type narrows or a column becomes
`NOT NULL`. Use a plain `ALTER TABLE` when you need the server to validate
the conversion with its normal SQL mode.

## Invocation details

For `ALTER TABLE <tbl> <clause>` with database URL
`mysql://user:pass@host:port/db`, ptah runs:

```text
gh-ost --host=host --port=port --user=user --database=db --table=tbl \
       --alter="<clause>" [--conf=/tmp/ptah-online-ddl-*.cnf] [args...] --execute

pt-online-schema-change --alter "<clause>" [args...] --execute \
       h=host,P=port,u=user,D=db,t=tbl[,F=/tmp/ptah-online-ddl-*.cnf]
```

A schema-qualified table (`ALTER TABLE shop.users ...`) overrides the
database from the URL. The alter clause is passed through verbatim, so
multi-part alters (`ADD COLUMN a INT, ADD INDEX idx (a)`) work.

If the database URL contains a password, ptah writes a temporary MySQL
defaults file with mode `0600`, passes only that file path to the tool, and
removes it after the tool exits, fails, or is canceled. The password is never
passed as a command-line argument.

The `0600` is a POSIX mode, and Windows has no equivalent: `os.Chmod` there
only moves the read-only attribute, so on Windows the defaults file is left
readable by anyone who can reach the temporary directory. The file is still
short-lived and still keeps the password off the command line, but treat the
restriction as a Unix property. Run online DDL from a machine whose temporary
directory you control. User-supplied credential configuration wins: when
`online_ddl.args` already includes gh-ost `--conf`, pt-osc `--defaults-file`,
or pt-osc DSN credentials (`p=` or `F=`), ptah does not generate its own
credential file.

## Prerequisites you must provide

ptah shells out to the tools; it does not configure your topology. Before
enabling:

- **binlog in ROW format** (`binlog_format=ROW`) — required by gh-ost, which
  reads the binary log to replay ongoing writes onto the shadow table.
- **gh-ost topology flags**: by default gh-ost expects to connect to a
  replica. On a single-node/master-only setup add `--allow-on-master` to
  `online_ddl.args`. For reading from a specific replica, put the replica
  DSN switches (`--assume-master-host`, throttling flags, ...) there too.
- **pt-online-schema-change** uses triggers for catch-up: the table must not
  already have conflicting triggers, and foreign-key handling needs an
  explicit strategy (`--alter-foreign-keys-method`) when children reference
  the table.
- **Privileges**: both tools need more than plain ALTER — gh-ost needs
  REPLICATION SLAVE/CLIENT plus DDL/DML on the schema; pt-osc needs
  CREATE/DROP/TRIGGER.
- **Credentials**: ptah never passes the database password on the command
  line. For shared hosts you can still provide your own credential file via
  `online_ddl.args` (`--conf` for gh-ost, `--defaults-file` or `F=` for
  pt-osc); in that case ptah will not generate one.

## Interaction with migration transactions

With the default `tx-mode=file`, the migrator wraps each migration file in its
own transaction unless the file selects `none` with
`-- +ptah no_transaction` or `-- atlas:txmode none`.
`tx-mode=all` wraps the pending up batch in one transaction on supported
dialects and rejects explicit file modes. `tx-mode=none` disables migration
transaction wrapping unless a file selects `-- atlas:txmode file`.

Neither `file` nor `all` allows a tool to run. Even without a tool,
MySQL DDL commits implicitly. If a tool fails halfway, fix the
underlying issue (and clean up the tool's
shadow/ghost tables if any) before re-running. Keep online-DDL migrations
minimal — ideally one ALTER per migration, with unrelated statements in
separate migrations.
