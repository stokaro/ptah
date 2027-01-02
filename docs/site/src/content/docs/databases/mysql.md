---
title: MySQL and MariaDB
description: MySQL and MariaDB in Ptah - the dialect differences that reach generated SQL, the foreign-key and routine rules, TLS with a private CA, cleanup privileges, and online-DDL routing.
type: reference
audience:
  - "database-engineer"
readerQuestion: "Which MySQL and MariaDB differences affect Ptah workflows?"
goal: "Compare the MySQL and MariaDB differences that affect Ptah workflows."
sourceOfTruth:
  - "internal/capabilityprobe/cells.go"
  - "internal/dbschema"
generated: false
searchAliases:
  - MySQL supported versions
  - MariaDB supported versions
  - TiDB
overlaps: []
disposition: keep
---

MySQL and MariaDB share one planner and renderer family, but they are separate
dialects with different capability sets. Pass an explicit `--dialect mysql` or
`--dialect mariadb` in examples and CI jobs, and treat a plan reviewed for one
variant as unreviewed for the other. Differences that show up in generated
SQL:

- MySQL and MariaDB store routine `data_access`. A PostgreSQL
  `settings` declaration on a routine is reported as skipped and
  does not cause a replacement on the next plan.
- Enums are inline `ENUM` column types, not standalone type objects.
  `ENUM` and `SET` lists can span lines. Whitespace between values does
  not affect comparison. A trailing space inside a value still prevents
  a match when the server strips it. A member such as `'now'` remains a
  string default even when the list also contains `'at_time'`.
- MariaDB guards constraint and index drops with `IF EXISTS`; MySQL rejects
  that guard, so the `mysql` renderer strips it.
- MySQL requires 8.0 for roles and 8.0.13 for expression defaults.
  MariaDB requires 10.2 for expression defaults, 10.3 for sequences and
  10.6 for `IGNORED` indexes. Older targets still accept literal defaults
  and `CURRENT_TIMESTAMP` on temporal columns.
- The `DROP CHECK` spelling exists only on MySQL 8.0.16+; MariaDB uses the
  generic `DROP CONSTRAINT` clause.
- Portable foreign keys require InnoDB tables and compatible column types,
  signedness, character sets, and collations. MariaDB generated FK columns and
  MySQL virtual generated FK columns fail before rendering. MySQL stored
  generated columns reject referential actions the engine cannot apply. When
  an FK-participating table has no declared engine, Ptah emits
  `ENGINE=InnoDB` explicitly instead of trusting the session default.
- `SET NULL` requires nullable local columns. Explicit foreign-key names are
  limited to 64 characters. Ptah shortens generated names deterministically.
  MySQL and MariaDB through 12.0 require a foreign key name to be unique
  within its database. MariaDB 12.1 and later check each table separately.
  Without a server version, Ptah uses the database scope. A `UNIQUE` and
  a foreign key on the same table can have the same name. Ptah compares
  each constraint separately.
- A foreign key may reference a table in another database, such as
  `REFERENCES crm.customers (id)` on a table of `shop`. A read of `shop`
  keeps the name `crm`: `db read` and SQL output write
  ``REFERENCES `crm`.`customers`(`id`)``, HCL output writes
  `table.crm.customers`, and a schema file declaring the key compares equal to
  the database. The description does not hold `crm.customers`, so Ptah cannot
  check its columns or its key, and the server checks them when the statement
  runs. An unqualified reference, or one to a database the description holds a
  table of, must still name a table the description holds. Where the read a
  command compares against covers `crm` too, as a URL naming no database does
  without `--schemas`, a desired schema that declares nothing of `crm` asks for
  its tables to be dropped; Ptah refuses a key into it by name rather than plan
  the drop. A table the run's `--exclude` leaves out is the exception to both
  rules: the plan never drops it, so a key into it, qualified or not, is
  planned once and then compared with the key the server holds.
- When the server permits a nonunique referenced key, its columns must
  start a BTREE index in order. InnoDB appends the primary key columns
  missing from a secondary index. With `PRIMARY KEY (id)`, `KEY (a)` can
  support a reference to `(a, id)`. A target that requires a unique key
  still requires one. MySQL InnoDB stores `USING HASH` as a BTREE.
  MariaDB rejects that form for a reference. `FULLTEXT`, `SPATIAL`,
  parser-backed, expression and prefix indexes do not qualify.
- Column names in a reference follow the server's case rules.
  Ptah recognizes type aliases such as `BOOL` and `TINYINT(1)`. It
  checks character sets and collations when both ends declare them.
  If one end inherits an unknown default, the server checks the pair.
- A routine that states no security mode runs with its definer's rights, as
  the server applies to one created by hand: a declaration that omits
  `security` is `SQL SECURITY DEFINER`. Declare `security="INVOKER"` for a
  routine that runs with its caller's rights.
- A `SQL SECURITY DEFINER` routine that the plan creates again is refused
  before migration SQL is planned when its catalog `DEFINER` differs from the
  connected `CURRENT_USER()`. Connect as that definer, change the desired
  routine to `SQL SECURITY INVOKER`, or leave the foreign routine unchanged.
  Missing ownership facts fail closed too. An unrelated `--exclude` selector
  does not change the connected account used for this check. A view of
  another definer is refused the same way; see [View security](#view-security).
  A change confined to a routine's data access, its `SQL SECURITY` mode or
  its `COMMENT` is made with `ALTER PROCEDURE` or `ALTER FUNCTION`, which
  keeps the definer, so it is not refused; see
  [Roles and grants](#roles-and-grants).
- A routine is read in the language the catalog reports for it. MySQL runs
  JavaScript as well as SQL: a routine declared or read with
  `language="javascript"` is written as `LANGUAGE JAVASCRIPT AS '<source>'`,
  and MySQL keeps the source as written. The source is a string literal rather
  than the `$$` quotes `SHOW CREATE` prints, because MySQL 8.4 takes `$` for a
  name character and refuses the quotes. A migration file and an SQL schema
  file may hold either spelling: in a `CREATE FUNCTION` or `CREATE PROCEDURE`
  that names a `LANGUAGE` other than `SQL`, a dollar-quoted string right after
  `AS` is read as the source, and its `;` ends no statement. An SQL schema file
  keeps the source as written, the spaces around it included. MariaDB runs no
  JavaScript, so such a routine gets a named skip there, and an SQL schema
  file for MariaDB that holds one is refused by name. MySQL 8.2 and
  later store such a routine; 8.1 refuses it with Error 6001 and 8.0 refuses
  the `LANGUAGE` clause with Error 1064, so a plan for an older server that
  holds one is refused before any statement runs
  (`external_routine_languages`). A routine in a language Ptah does not
  model is refused by name when it is read. A community MySQL server stores a
  JavaScript routine and refuses to call one with Error 6001, as its JavaScript
  component is not installed. Ptah refuses `USING` library imports in a routine
  header, both in a schema file and when reading a server. An SQL schema
  file must put `RETURNS` immediately after the function parameters.
  An unknown clause before the return type or between the type and the
  body stops the read and names the clause. If the header is unsupported
  but the `BEGIN` block can be read, `ptah sql lint` can report dynamic SQL
  in that block alongside the header error.
- Routines have no overloads. A schema that declares two functions, or two
  procedures, of one name with different parameters is refused before any
  statement is planned. Applied, the second `CREATE` fails with Error 1304 and
  the first stays, measured on MySQL 8.4 and MariaDB 11.8. A function and a
  procedure of one name are two routines, even when their names differ
  only in case. A routine change leaves the grants on a table of that
  name in place.
- An index declaring `SPATIAL` or `FULLTEXT` is compared against the access
  method the server reports, so a plain index of the same name over the same
  column is a difference rather than a match. An index declaring **no** type
  accepts whatever the engine chose, and the asymmetry is the engines': `CREATE
  INDEX` over a `POINT` column leaves `INDEX_TYPE=BTREE` on MariaDB 11.8 and
  `SPATIAL` on MySQL 8.4, so comparing an undeclared type would plan a rebuild
  on MySQL that MySQL immediately undoes. Spatial indexes report a bounding-box
  size in `STATISTICS.SUB_PART`. Ptah keeps that size out of column prefixes,
  so reading and planning an unchanged spatial index produces no migration.
- `USING BTREE` and `USING HASH` are read on a `PRIMARY KEY`, `KEY`, `INDEX`
  or `UNIQUE KEY` and rendered back after the column list. A `UNIQUE KEY`
  asking for a method is read as a unique index, which is what the server
  builds and where a method has somewhere to live. `BTREE` is not carried: `INDEX_TYPE` reports it for a
  declared `USING BTREE` and for an index that asked for nothing alike, so the
  two are one index to every reader Ptah has, and emitting it would put the
  clause into the DDL of every index read back from a server. On a `MEMORY`
  table the server's own choice is `HASH`, so there `USING BTREE` is lost and
  the index is built as `HASH`. `HASH` is
  carried, and whether the server honors it belongs to the storage engine
  rather than to the dialect: on InnoDB, MySQL 8.4 records `BTREE` and drops
  the clause from `SHOW CREATE TABLE` while MariaDB 11.8 records `HASH` and
  prints it back, and on `MEMORY` both record `HASH`. MariaDB records it on
  every engine that takes an index -- `InnoDB`, `MEMORY`, `MyISAM` and `Aria`
  all report `HASH`, and `ARCHIVE` refuses an index at all -- so there a desired
  `HASH` against a server reporting otherwise is a real difference and is
  reported. MySQL records it only on `MEMORY`, so the comparison reads the
  table's storage engine: on `MEMORY` a desired `HASH` over a `BTREE` index
  plans a rebuild of the index, and on any other engine the index MySQL built
  is accepted. There a desired `HASH` reads back as `BTREE`, and reporting it
  would plan a rebuild MySQL immediately undoes.
  A primary key is compared the same way; where its method differs, the plan
  drops the key and adds it with the method. Other dialects have no clause for
  a primary key's method, so a schema asking for one is refused there.
- A column-level `UNIQUE` is compared by the name the server gives it: the
  column's name, with `_2` and on where another key of the table holds it.
  When the database holds the key over the column under another name, the
  plan drops that key and adds the column's, as Atlas CE plans it. For a
  migration that names the key `c_x_uq` and a schema file that writes
  `x INT UNIQUE`, the plan drops `c_x_uq` and adds `x`. Where a key the plan
  drops holds the column's name, the plan drops it first, so the server gives
  the column's key that name. Where a foreign key stands on that key, the drop
  goes in the statement that gives the column its key, `ALTER TABLE t DROP
  INDEX x, MODIFY COLUMN x INT UNIQUE`, because `DROP INDEX` alone answers
  `ERROR 1553`, and the foreign key then stands on the column's key. A foreign
  key the column's key cannot serve, one over more columns, gets an index of
  its own in the statement that drops the old one, ahead of the column change.
  A plan that turns a `UNIQUE` into an index under the same name, as the
  rollback of such a column does, writes one statement as well: `ALTER TABLE t
  DROP INDEX x, ADD INDEX x (x)`. Both engines compare index names without case,
  so a key named `X` over `x` is the column's key; Atlas CE renames it to `x`,
  and Ptah keeps it, because the server does not tell the two names apart.
- A column-level `UNIQUE` accounts for one key over its column alone. Every
  other `UNIQUE` of the table is compared by its name: a second key over the
  column, and a key over more columns that the column leads. So
  `a INT UNIQUE, b INT, UNIQUE (a, b)` matches the keys `a` and `a_2` it
  builds, and a key the file no longer declares is dropped, as Atlas CE plans
  it. A key over the column that the file declares by name, as a constraint
  or as a unique index, stays that declaration's, and the column's own key is
  compared beside it. Both engines build `a INT UNIQUE` and
  `CONSTRAINT uq_a UNIQUE (a)` as two keys, so a database with `uq_a` alone
  is planned the key `a`, as Atlas CE plans it.
- A plan that drops a column with its own `UNIQUE` writes no `DROP INDEX` for
  that key. Both engines drop an index with the last of its columns, and
  MySQL 26.10 answers a later `DROP INDEX x` with `Can't DROP 'x'; check that
  column/key exists`. The rollback of a plan that gives a column its `UNIQUE`
  drops the key again, and a key the rollback adds back is added once, as a
  constraint, not through the column's `UNIQUE` as well.
- A plan that drops a column the primary key lists drops it in the statement
  that drops the key: `ALTER TABLE t DROP PRIMARY KEY, DROP COLUMN created,
  ADD PRIMARY KEY (id)` where the key is replaced, and `ALTER TABLE t DROP
  PRIMARY KEY, DROP COLUMN created` where it is removed. MariaDB 11.8 and 12.3
  refuse `DROP COLUMN created` while the key lists `created` beside another
  column (`ERROR 1072`). Both engines drop a key with its only column, and then
  answer `DROP PRIMARY KEY` with `ERROR 1091`.
- A plan that changes a column writes `MODIFY COLUMN` with the whole new
  definition, and writes `UNIQUE` in it only when the change gives the column
  its `UNIQUE`. Both engines read the clause as a request for a new key, so
  `MODIFY COLUMN x BIGINT UNIQUE` on a column that already has its key builds
  a second one, `x_2`. A column that keeps its `UNIQUE` while its type,
  nullability or default changes is written without the clause and keeps its
  one key, as Atlas CE writes it.
- An index's `COMMENT`, including a primary key's, is kept in `STATISTICS.INDEX_COMMENT` on both engines.
  SQL inspection preserves primary-key comments on both CLI surfaces. Applying
  the export to the same database keeps the key and comment.
  A changed secondary-index comment rebuilds the index in one statement: `ALTER TABLE t DROP INDEX k,
  ADD INDEX k (...) COMMENT '...'`. MySQL 8.4.11 refuses a `DROP INDEX` alone on
  an index a foreign key needs (`ERROR 1553`) and takes the pair. Atlas CE
  writes the drop and the add as two statements. Primary-key replacements
  also use one `ALTER TABLE` so `AUTO_INCREMENT` and incoming foreign keys
  keep their supporting index.
- Inspection preserves primary-key prefix lengths and descending parts.
  Plans that would change a key with these options report the unsupported
  change before writing SQL. A Go annotation, a YAML file and a `PRIMARY KEY`
  written on its column cannot state a prefix length or a direction, so the key
  is kept as it is, and a warning names it.
- MySQL and MariaDB create a full index when a shared schema declares a
  partial index. Apply reports the omitted predicate, and a repeated apply
  recognizes the full index.
- A column's `AUTO_INCREMENT` is compared, and a change is written as
  `MODIFY COLUMN`. A key column is restated `NOT NULL` without `PRIMARY KEY`,
  because both engines refuse a `MODIFY COLUMN ... PRIMARY KEY` on a table that
  has a key (`ERROR 1068`); the same holds for a key column whose type changes.
  On MySQL, removing `AUTO_INCREMENT` from either end of a foreign key
  requires dropping the key first. The plan restores it after the change.
- Ptah compares a numeric default by value. For example, `DEFAULT 0` on
  `DECIMAL(12,2) UNSIGNED` matches `0.00`. It also recognizes bit strings
  stored for integer defaults on `BIT`, two-digit years, compact dates,
  the midnight stored for a date on `DATETIME` and trailing zeros in
  fractional seconds. A case-insensitive `ENUM` collation lets the server
  store the declared member's spelling.
- Function names in a binary default such as `DEFAULT (UUID_TO_BIN(UUID()))`
  compare without regard to case. A quoted string remains a literal.
  `UTC_TIMESTAMP()` differs from `CURRENT_TIMESTAMP`.
- An expression default is compared as the operations its operators group,
  by the precedence both engines share, and read back as an expression on
  every column type. MySQL 26.10 stores `(2 * 3 + 1)` as ``((2 * 3) + 1)``,
  `(a + b * 2)` as ``(`a` + (`b` * 2))``, `(CURRENT_TIMESTAMP + INTERVAL 1
  DAY)` as `(now() + interval 1 day)` and `(concat('a', 'b'))` as
  `concat(_utf8mb4'a',_utf8mb4'b')`. MariaDB 12.3 writes `7 % 4` as
  `7 MOD 4` and `NOW()` as `current_timestamp()`. Each pair is one default,
  so a second apply plans nothing, and `db read` writes the default in
  parentheses. Only a current-time function on a `DATETIME` or `TIMESTAMP`
  column stays bare: MySQL 8.4 and 26.10 refuse `DEFAULT uuid()` with
  `ERROR 1064` and `DEFAULT now()` on a `VARCHAR` with `ERROR 1067`. A
  `default_expr` in a Go struct or a YAML schema is written by the same rule,
  so `default_expr="1 + 2"` renders `DEFAULT (1 + 2)`. A
  parenthesis that changes the grouping is part of the default:
  `((1 + 2) * 3)` and `(1 + 2 * 3)` differ. `NOT`, `IS`, `IN`, `BETWEEN`,
  `LIKE` and `REGEXP` are read the way the server writes them back: MySQL
  stores `(NOT 1 + 1)` as `(0 = (1 + 1))`, and the two are one default. An
  expression that holds
  `LIKE ... ESCAPE`, `IS UNKNOWN` or a qualified name is compared as
  written.
- MySQL wraps date and time functions on `DATE`, `TIME` and `YEAR` in
  parentheses. It also wraps non-NULL defaults on `TEXT`, `BLOB`, `JSON`
  and spatial columns. These forms require MySQL 8.0.13 or later. A plan for
  an older server refuses the column before running any DDL.
- MySQL can make an ordinary column `STORED` or make a `STORED` column
  ordinary. Switching between generated kinds or changing between an
  ordinary column and `VIRTUAL` requires an explicit migration. The plan
  reports a [`generated-kind` refusal](../../direct/apply/#refusal-codes).
  MariaDB omits nullability clauses on generated columns and reports a
  declared `NOT NULL` as an omission.
- A string default is not an expression default, even where its characters
  spell the expression. `DEFAULT '1 + 2'` stores five characters and
  `DEFAULT (1 + 2)` stores 3, so a plan between the two changes the column in
  either direction, and the same holds for `'now()'` and `(now())`. MySQL
  reports both of those as `now()` and tells them apart by
  `DEFAULT_GENERATED` in `EXTRA`, and `db read` writes the string in quotes.
  A `default` in a Go struct or a YAML schema is such a string, so
  `default="1 + 2"` against a column that holds `(1 + 2)` changes it too.
- A date or time default of `'now'`, `'today'`, `'tomorrow'` or
  `'yesterday'` is sent as written. Ptah refuses one only on the PostgreSQL
  family, where the server stores the moment it creates the table (see
  [PostgreSQL](../postgresql/#how-a-declaration-is-compared-with-what-the-server-stored)).
  MySQL 26.10 and MariaDB 12.3 refuse `DATETIME DEFAULT 'now'` themselves,
  with `ERROR 1067`.
- `DEFAULT ''` and no default are different defaults, and so are
  `DEFAULT 'NULL'` and `DEFAULT NULL`. MySQL reports the string `NULL`
  without quotes and SQL NULL as no value, and the empty string as an empty
  value. `db read` writes each as the string it is.
- `db read` writes a backslash in a MySQL string default doubled, so
  `DEFAULT 'a\\b'` replays as the three characters it stores, and a control
  character as its escape, so `DEFAULT 'a\nb'` replays with its line feed.
  A quote escaped with a backslash and a doubled quote compare as one
  character. The catalog reports a default the same way under every
  `sql_mode`, so a read in a session whose `sql_mode` names
  `NO_BACKSLASH_ESCAPES` writes the same file.
- A schema file may write a default as a bit string (`b'101'`, `0b101`), a
  hexadecimal string (`X'6A'`, `0x6a`), a string with a character set
  introducer (`_utf8mb4'x'`) or `N`, adjacent strings (`'a' 'b'`) or a
  double-quoted string (`"a"`). The introducer can touch the quote or
  precede a space, as in `_utf8mb4 'text'`. Ptah reads the literal as UTF-8.
  It accepts plain ASCII with an introducer such as `_latin1` and refuses
  a default such as `_latin1'é'` or `_utf16'ab'` that could store a different
  value. Write the intended text directly in UTF-8.
  On a `BINARY`, `VARBINARY` or `BLOB` column a string and the
  hexadecimal string of its bytes are one default, since MySQL reports
  `DEFAULT 'xy'` as `0x7879` and MariaDB `DEFAULT ('xy')` as `x'7879'`.
  On a text column a hexadecimal or bit string is the string of its bytes,
  so `0x41`, `b'1000001'` and `'A'` are one default. On an integer column
  `0x1F` and the `31` the server reports are one default, and so are
  `b'101'` and `5`; on a `BIT` column `0b110` and `b'110'` are one default.
  Both engines take `ucase` and `lcase` for `upper` and `lower`, and MariaDB
  prints `upper` and `lower` as `ucase` and `lcase`. The comparison reads a
  call to either name as a call to `upper` or `lower`, and `db read` writes
  `upper` and `lower`.
- MariaDB takes sequence options `NOCACHE`, `NOCYCLE`, `NOMINVALUE` and
  `NOMAXVALUE` as single words. In a quoted sequence name, a dot is part of
  the name.
- `SERIAL`, `BIGSERIAL` and `SMALLSERIAL` are written as `INT`, `BIGINT` and
  `SMALLINT` with `AUTO_INCREMENT`, unless the field gives its own MySQL or
  MariaDB type. Both engines take one auto-increment column per table, and only
  as the first column of a key (`ERROR 1075`), so a serial column that breaks
  either rule is refused by name before anything runs.
- A primary key declared on its column and again as a `PRIMARY KEY`
  constraint over the same columns is one key, and the table is created with
  it once. Both engines refuse a `CREATE TABLE` that holds two primary keys
  (`ERROR 1068`). A new table holds its `PRIMARY KEY` constraint inside its
  `CREATE TABLE`, because both engines refuse an `AUTO_INCREMENT` column that
  no key of the same statement covers (`ERROR 1075`).
  A column added to a table takes a `PRIMARY KEY` clause over it in the same
  statement: `ALTER TABLE t ADD COLUMN b int NOT NULL, ADD PRIMARY KEY (b)`.
- A `KEY` or a `UNIQUE` constraint that is the key of an `AUTO_INCREMENT` column
  shares a statement with the column for the same reason. The column has to come
  first in it, so `PRIMARY KEY (id, seq)` is no key for `seq`. A new table holds
  the key inside its `CREATE TABLE`. A column that comes or starts counting adds it
  in the same `ALTER TABLE`:

  ```sql
  ALTER TABLE `t` ADD COLUMN `seq` int NOT NULL AUTO_INCREMENT, ADD CONSTRAINT `t_seq` UNIQUE (`seq`);
  ```

  The column needs one key at a time. Where several added keys start with it, one of
  them shares the statement and the others follow. A column that has a key already,
  such as the primary key, starts counting alone, and each added key keeps a statement
  of its own after the column changes.

  Where the only key of the column is the primary key that the plan replaces, the column
  starts counting in the statement that replaces it:

  ```sql
  ALTER TABLE `t` DROP PRIMARY KEY, MODIFY COLUMN `seq` int NOT NULL AUTO_INCREMENT, ADD PRIMARY KEY (`seq`, `id`);
  ```

  A column that goes or stops counting keeps a key until that statement. The statement
  drops the last key with the column, and the plan drops the other keys before or after
  it. Where the last key lists another column that the plan changes or drops, the
  column can stop counting first. MySQL refuses a `TEXT` column in a key without a
  length (`ERROR 1170`), and MariaDB refuses to drop a column that a key over two
  columns lists (`ERROR 1072`):

  ```sql
  ALTER TABLE `t` DROP INDEX `u`, MODIFY COLUMN `seq` int NOT NULL;
  ALTER TABLE `t` MODIFY COLUMN `w` TEXT;
  ALTER TABLE `t` DROP COLUMN `seq`;
  ```

  A table has one `AUTO_INCREMENT` column. When another column takes it over, the old
  one gives it up first.
- A column that becomes `TEXT`, `BLOB` or `JSON` changes after the plan drops the keys
  over it. MySQL refuses the change under any key (`ERROR 1170`, or `ERROR 3152` for
  `JSON`). MariaDB refuses it under a primary key (`ERROR 1170`) and under an index
  over more columns (`ERROR 1071`):

  ```sql
  DROP INDEX `x1` ON `t`;
  ALTER TABLE `t` MODIFY COLUMN `w` text;
  ```

  Where the plan also adds a key over the column, the column changes first, because the
  new key can need the new type. A column that stops counting in the same change also
  goes first, because another column can take `AUTO_INCREMENT` only after it. The server
  refuses that change while the column is in the primary key, so drop the counter and
  change the type in two migrations.
- `KEY_BLOCK_SIZE [=] n` on a secondary, unique or primary index is retained
  by MariaDB. MySQL retains it only on a table with `ROW_FORMAT=COMPRESSED`.
  A read shares each selected table's `SHOW CREATE TABLE` result with
  the partition reader. With an unrestricted connection pool, Ptah can
  read definitions on up to eight sessions at once.
  Ptah reads the hint from `SHOW CREATE TABLE` and compares it where the
  server keeps it. `ptah db read` preserves compression so replay retains the
  hint. Zero selects the engine default. Values above 65,535 on MariaDB or
  4,294,967,295 on MySQL are refused because the servers truncate them.
  Changing or removing only a stored secondary-index hint on MySQL requires
  `ALGORITHM=COPY`: an in-place drop and add of an unchanged key keeps the old
  hint. This can copy the whole table, and the safety classification says so.
  With `online_alter`, `LOCK=NONE` makes the server refuse that blocking
  operation. When the key, the uniqueness or the comment changes too, the one
  rebuild writes the new hint without a copy: measured on MySQL 8.4.11, an
  in-place rebuild that changes the definition stores it. MariaDB 11.8.9
  stores a new hint in place in every case. A primary key behaves the same
  way: replacing it for its hint alone asks MySQL for `ALGORITHM=COPY`, and a
  replacement that also changes the columns or the comment does not. The key
  is compared by its table, so a key declared as `CONSTRAINT pk_t PRIMARY
  KEY` matches the one MySQL names `PRIMARY`. An index or a key a YAML or HCL
  source declares has no hint, so applying one removes a stored hint. Other
  dialects refuse the hint.
- Go index annotations use `key_block_size="8"`. A table annotation can use
  `primary_key="id" primary_key_block_size="8" primary_key_comment="lookup"`;
  the hint needs the key declared with `primary_key`, since a field's
  `primary` writes a column key with no place for it, and is refused without
  one. A `PRIMARY KEY` constraint annotation uses `key_block_size` and
  `comment`. A `UNIQUE` or any other constraint annotation that writes
  `key_block_size` is refused when the source is read, as rendering refuses
  it: MySQL keeps a `UNIQUE` key's hint on the unique index it is, so declare
  a unique index with `unique="true"` instead. These attributes belong to the
  MySQL owner: a parse that does not select it refuses them as unknown. Atlas
  HCL output reports the block-size hint it cannot represent.
- An index the optimizer does not use is `INVISIBLE` on MySQL and `IGNORED` on
  MariaDB, and each engine answers `ERROR 1064` to the other's word. Ptah reads
  it from `STATISTICS.IS_VISIBLE` or `STATISTICS.IGNORED`, writes it in the
  target's word, and changes it in place with `ALTER TABLE t ALTER INDEX k
  INVISIBLE` or `IGNORED`. Neither engine hides a primary key (`ERROR 3522`,
  `ERROR 4174`), and the reader refuses one. CockroachDB has such an index,
  spelled `NOT VISIBLE`; see
  [Invisible indexes](../distributed/#invisible-indexes). A target without
  one, PostgreSQL among them, refuses an invisible index rather than build it
  visible. Atlas HCL has no attribute for it, so `schema inspect --format hcl`
  writes the index and reports on stderr that the document makes it visible.
- Two constraints on one table may share a name, and both engines accept
  `CONSTRAINT same UNIQUE (a)` beside `CONSTRAINT same FOREIGN KEY (a)`. Ptah
  identifies a named constraint by its type as well as its table and name, so
  both survive the read, the desired model, and the comparison. MySQL also lets
  a `CHECK` share a name with a `UNIQUE`, where MariaDB answers `ERROR 1826`.
- MySQL before 8.0.16 and MariaDB before 10.2 parse a `CHECK` and discard it.
  A plan for such a MySQL server writes a `WARNING: CHECK constraint ...
  skipped` comment in place of the constraint. `ptah-compat schema diff` plans
  for the server in `--from`, whatever the dev server is. `ptah-compat migrate
  diff` plans for the dev server and needs MySQL 8.0.13 or newer: Ptah refuses
  to clean a dev database without `information_schema.VIEW_TABLE_USAGE`. Ptah
  does not read a MariaDB 10.1 server, whose `information_schema.COLUMNS` has no
  `GENERATION_EXPRESSION`.
- `NOT ENFORCED` after a `CHECK` is kept on MySQL 8.0.16+ and read back from
  `information_schema.TABLE_CONSTRAINTS`; MariaDB has no such clause. A foreign
  key's `MATCH FULL` or `MATCH PARTIAL` is kept on MySQL, which records it in
  `REFERENTIAL_CONSTRAINTS.MATCH_OPTION` and leaves it out of `SHOW CREATE
  TABLE`. MySQL 8.4.11 still checks such a key as `MATCH SIMPLE`. MariaDB
  11.8.9 accepts the clause and records `NONE`, so Ptah refuses it there
  rather than read a key the server does not build. A constraint whose
  enforcement or MATCH type changes is dropped and added again.
- A key part's direction is read back from the catalog, so `KEY (a DESC)` and
  `KEY (a)` are told apart rather than both arriving ascending. It also decides
  which index a foreign key owns: MySQL will not back one with a descending
  leading part and builds its own index instead, while MariaDB reuses whatever
  covers the columns. So a same-named index beside a covering one is the
  author's on MariaDB and the engine's on MySQL, and only the first is planned
  for removal.
- Each key part is compared whole: its column or expression, its prefix length
  and its direction, read from `information_schema.STATISTICS`. Neither engine
  changes a key part in place, so a changed part rebuilds the index in one
  `ALTER TABLE`, as a changed comment does.
- A key part may be an expression on MySQL -- `KEY ((a + 1))`, a functional key
  part -- and an unnamed one takes the name the server gives it,
  `functional_index`, then `functional_index_2` and `functional_index_3`. Two
  refusals go with it, and they are different facts rather than one rule:
  MariaDB has no functional key parts at all and answers `ERROR 1064` to every
  spelling, so the dialect decides, and Ptah refuses the index by name before
  the plan reaches the server; MySQL accepts them in an index and refuses
  one in a `PRIMARY KEY` with `ERROR 3756`, so that refusal holds on both
  engines. A functional part in a table-body `UNIQUE KEY` is read as a unique
  index rather than as a constraint, which is what the server builds: MySQL
  reports one index with `NON_UNIQUE=0`, a null column and the expression, and
  a constraint has nowhere to keep an expression.
- An inline `KEY`, `INDEX` or `UNIQUE KEY` the author did not name is read with
  the name its server would assign: the first key part's column, then `_2`,
  `_3` for a name already taken. A prefix length and a `DESC` direction stay
  out of the name. Names are taken in the order the body writes the keys, and
  a column's own `UNIQUE`, or the index its `REFERENCES` builds on MariaDB,
  takes its name at the column's place: `KEY (a), a INT UNIQUE` names the
  index `a` and the column's key `a_2`, and `a INT UNIQUE, KEY (a)` the other
  way round. The name is decided when the SQL is read rather than when it is
  written, because the catalog reports what the server chose and a desired
  schema that guessed differently would never converge with it.
- An unnamed `UNIQUE`, `KEY` or `INDEX` that `ALTER TABLE ... ADD` adds is
  named by the same rule, against every index the table holds at that point of
  the schema, the earlier files of a directory included. The index a foreign
  key built holds a name too: the key's own name, or its first column's for an
  unnamed key. The server drops that index when the added one covers the key,
  and the added one can then take its name, so `FOREIGN KEY (a) REFERENCES
  p(id)` followed by `ALTER TABLE c ADD UNIQUE (a)` leaves one index, `a`.
  MySQL does not let a descending leading part cover a foreign key and MariaDB
  does, so `ADD KEY (a DESC)` is `a_2` on MySQL and `a` on MariaDB.
- A foreign key the author did not name is read with the name the server gives
  it: `<table>_ibfk_<n>`. In `CREATE TABLE` the unnamed keys are numbered from 1
  in the order they are written, and a named key does not move the count. A key
  that `ALTER TABLE` adds takes one more than the highest `<table>_ibfk_<n>` the
  table held before the statement: a key the same statement drops still
  counts, and a key the statement adds under a name does not. The server names
  the index it builds for such a key after the key's first column, then `_2`
  and on, and that index is read as the key's, so a schema file compares equal
  to the database its own SQL built. A derived name that another foreign key of
  the database already holds is refused, because the server refuses it: MySQL
  answers `ERROR 1826` and MariaDB `ERROR 1005`. So is a derived name the
  server does not keep as it is. MySQL answers `ERROR 1059` to a name over 64
  characters. MariaDB through 12.0 answers it to a name of 64 characters in
  `CREATE TABLE`, and in `ALTER TABLE` cuts a longer name to 64 without a
  warning. Ptah refuses the cut name too, because the key would not have the
  name the file implies.
- On MariaDB a column-level `a INT REFERENCES p(id)` builds a key, numbered
  with the table's other unnamed keys in the order the body writes them: a
  table-level key written before the column takes the lower number. MySQL
  8.4 builds nothing from the clause, and Ptah refuses it under
  `--dialect mysql`.
- The name in `FOREIGN KEY idx (a) REFERENCES p(id)` names the key itself on
  MariaDB, and the key's index takes it. On MySQL it names only the key's
  index, and the key is `<table>_ibfk_<n>`.
- The index the server builds for a foreign key follows its own rule, on both
  engines, and Ptah reads a schema file by it. The server builds one only where
  no other index begins with the key's columns: not where the body declares
  such an index, and not for a key whose columns begin a longer key's, or match
  a later key's. The index outlives its key: `ALTER TABLE ... DROP FOREIGN KEY`
  and `DROP CONSTRAINT` leave it, and it keeps an index of the key's name that
  the author declared. And it gives way to any index added later that begins
  with its columns, which then takes its place and can take its name. The index
  a MySQL `FOREIGN KEY idx (a)` clause names is such an index, under that
  name. An index the author declared never gives way. So a file that drops a
  key, or adds a `UNIQUE` over a key's column, compares equal to the database
  it built.
- A plan that removes the last index a foreign key it keeps can stand on, whoever
  built it, gives the key an index of its own in the statement that drops the
  old one: `ALTER TABLE t DROP INDEX cover, ADD INDEX k (a)`. `DROP INDEX` alone
  answers `ERROR 1553`, and an index added first can make the server drop one it
  built by itself, so that a later `DROP INDEX` answers `ERROR 1091`. The new
  index takes the name the server gives the index it builds for that key. A key
  an exclude selector keeps out of scope gets its index the same way, with a
  comment above the statement that names the key; the selector leaves the new
  index out with the key, so the next run plans nothing.
- A plan that adds an index or a key the foreign key can stand on drops the
  index the server built for the key in the statement that adds it: `ALTER
  TABLE t DROP INDEX k, ADD INDEX i (a)`, and in the same way with `ADD
  CONSTRAINT u UNIQUE (a)`, with `MODIFY COLUMN a INT UNIQUE` and with `ADD
  PRIMARY KEY (a, id)`. Once the addition is there, the server drops the index
  it built by itself, also after `DROP FOREIGN KEY`, so a later `DROP INDEX k`
  answers `ERROR 1091`, and the rollback's removal of the addition answers
  `ERROR 1553` while a key the plan kept stands on it alone. An index the
  author named `k` stays, and the catalog does not tell the two apart, so the
  plan drops it either way. Where the plan makes several such additions, the
  first statement drops `k` and the others leave it out. For a key the plan
  removes, a new index comes after the key's drop and a new key comes before
  it; the rollback adds `k` back before it removes the addition. A descending
  index takes nothing over on MySQL, which stands no key on it, and takes the
  index over on MariaDB, which does.
- A foreign key that moves to another column under its name takes that name for
  its new index, so a plan drops the key, then the old index, then adds the key.
  With the old index in place `ADD CONSTRAINT` answers `ERROR 1061: Duplicate key
  name`. The same order serves a new key named after an index that leaves.
  Every other key the plan moves or removes on that table is dropped first as
  well, since the server answers the index's drop with `ERROR 1553` while one of
  them stands on it. Two keys moved onto one column end on one index under the
  second key's name, as the server builds a key an index of its own in place of
  one it built for another key over the same columns. A rollback drops both keys
  and rebuilds that index under its name in one statement.
  Where a key the plan keeps stands on that index, the statement that gives the
  kept key an index of its own takes the old one out at that point, and a rollback
  drops the moved key first, then rebuilds the index under its name in one
  statement. Where that statement takes out several indexes, each under the name
  of a key the plan moves or adds, it goes once, at the first of those keys.
- MariaDB 12.1 and later name an unnamed key `<n>` rather than
  `<table>_ibfk_<n>`, and the name belongs to the table rather than to the
  database. A schema file does not say which line it is for, so Ptah reads the
  older name and compares a key the server numbered with the key of the same
  definition. Two effects of that choice stay on the newer lines
  ([stokaro/ptah#3762](https://github.com/stokaro/ptah/issues/3762)). A
  document whose older name collides with another key, or is too long for the
  older lines, is refused on every line, although 12.1 and later accept it.
  And a key Ptah creates is written with the older name, so the database
  holds `c_ibfk_1` where the file run by hand would hold `1`; a later
  comparison matches either.
- A `CHECK` the author did not name is read with the name its server gives
  it. MySQL names it `<table>_chk_<n>`: in `CREATE TABLE` the unnamed checks
  are numbered from 1 in the order they are written, on a column or on the
  table, and a named check does not move the count. A check that
  `ALTER TABLE` adds takes one more than the highest `<table>_chk_<n>` the
  table holds once the statement's drops are made; a check the statement adds
  under a name does not count. A derived name that another check of the
  database already holds is refused, because MySQL refuses it with
  `ERROR 3822`, and so is a name past 64 characters, which MySQL refuses with
  `ERROR 1059`. MariaDB names a check written on a column after the column,
  and one written on the table `CONSTRAINT_<n>`, with the smallest number no
  check of the table holds, the names the same statement writes included.
  MariaDB takes one check on a column and answers `ERROR 1064` to a second,
  and Ptah refuses it the same way. For a `JSON` column with an unnamed
  check, Ptah combines `json_valid` and the declared condition in one
  `CHECK` with `AND`. A check with a separate name belongs to the table.
- A `CHECK` name the declaration writes is held where the server holds it.
  MySQL holds it once per schema, across its tables, and compares it without
  case but with accents: `ck` and `CK` are one name, `ek` and `ék` two.
  MariaDB holds it once per table. Ptah folds ASCII letters on both, and on
  MySQL also the letters the server was measured to fold: Latin-1, Latin
  Extended-A and part of Latin Extended-B, basic Greek, Cyrillic and Armenian capitals, the polytonic Greek
  block, the Kelvin and Ångström signs, Roman numerals, and the circled and
  fullwidth capitals. It never refuses a pair the server accepts, such as `ẞ`
  and `ß`. A pair the server refuses that Ptah does not recognize, such as
  `Ḁ` and `ḁ` on MySQL or `é` and `É` on MariaDB, reaches the server, which
  refuses it; MySQL DDL is not transactional, so the statements before it stay
  applied. Two `CHECK` constraints of one name are
  refused before any statement runs, and the refusal ends with the server's
  own error, such as `Error 3822 (HY000): Duplicate check constraint name
  'CK'.` on MySQL and `Error 1826 (HY000): Duplicate CHECK constraint name
  'DD'` on MariaDB. Against a live server the scope is that of the server that
  answers, so a `mysql://` URL that reaches MariaDB holds a name per table.
  Measured on MySQL 26.10 and MariaDB 12.3.
- A column `check` declared in YAML or a Go annotation without `check_name`
  is written without a name, and the comparison looks for the name the server
  gives it: `<table>_chk_<n>` on MySQL, numbered in column order among the
  unnamed column checks, and the column's own name on MariaDB. Measured on
  MySQL 8.4.11 and MariaDB 11.8.9, a table whose columns `a` and `b` each carry
  one holds `e_chk_1` and `e_chk_2` on MySQL, and `a` and `b` on MariaDB.
- A `CHECK` condition and the expression of a functional index are read as
  SQL. MySQL's `information_schema` reports both escaped once more, as the body
  of a string: for `CHECK (c <> 'it''s')` it holds
  ``(`c` <> _utf8mb4\'it\\\'s\')``. Ptah takes that escaping off and reads
  ``(`c` <> _utf8mb4'it\'s')``, the condition `SHOW CREATE TABLE` prints.
  MariaDB reports the condition as SQL, `` `c` <> 'it\'s' ``, and Ptah reads it
  as reported. The comparison reads each string by the value it stands for, so
  `'it''s'`, `'it\'s'` and `"it's"` are one string, and so are `'x\ty'` and the
  same string holding a tab. A generated column's expression and an expression
  default are read the same way.
- MySQL's `information_schema` also reports a character beyond ASCII in these
  expressions encoded once more: each byte of its UTF-8 form arrives as a
  character of its own, so `CHECK (c <> 'é')` holds
  ``(`c` <> _utf8mb4\'Ã©\')``. Ptah takes that layer off where what is left is
  UTF-8, and keeps the text as reported where it is not. A string written in
  another character set, such as `_latin1 x'e9'`, is reported with one layer
  and read as reported. MariaDB reports each character as it is, apart from
  the `CHECK_CLAUSE` case below.
- A `CHECK` condition, a generated expression and a functional index key are compared as
  written first, and where the text differs, as the operations their
  operators group, by the precedence an expression default is read with.
  MySQL 26.10 stores `CHECK (id between 1 and 10 and c is not null)` as
  ``((`id` between 1 and 10) and (`c` is not null))``, `CHECK (NOT a OR id >
  0)` as ``((0 = `a`) or (`id` > 0))``, `CHECK (c NOT LIKE 'x%')` as
  ``(not((`c` like _utf8mb4'x%')))`` and `CHECK (b <> X'41')` as
  ``(`b` <> 0x41)``. MariaDB 12.3 writes `NOT a` as `` `a` = 0 `` and keeps
  `X'41'` compared with a `varbinary` column. Each pair is one condition, so a
  second apply plans nothing, and a
  changed value is still a change. The comparison recognizes `CASE`,
  `->`, `->>`, `JSON_VALUE` with its default return type, `SUBSTRING`,
  `POSITION`, `TRIM`, `DATE` and `TIME`. A JSON path, a cast length or an
  argument that differs still changes the expression. A condition holding
  `LIKE ... ESCAPE` is compared as written, and so is one the server rewrites
  further: MariaDB stores `CHECK (NOT TRUE)` as `0`. Each of these plans the
  condition again on every run.
- MariaDB converts a hexadecimal, bit, national or other character set string
  in a `CHECK` to the character set of the column it is compared with, and
  stores the string that results. Measured on MariaDB 12.3 with a `utf8mb4`
  `varchar` column, `x <> x'41'`, `x <> 0x41` and `x <> b'1000001'` are stored
  as `` `x` <> 'A' ``, and `x <> N'abc'` as `` `x` <> 'abc' ``. The stored
  condition compares by the column's collation rather than by bytes: under
  `utf8mb4_uca1400_ai_ci` it refuses the value `'a'`, which `'a' <> x'41'` in a
  query accepts. The declaration and the condition the server enforces differ,
  and Ptah cannot tell a declared `x'41'` from a declared `'A'` in what the
  server reports. It compares such a `CHECK` as written, so the `CHECK` is
  planned again on every run. Write the string the server stores, `x <> 'A'`,
  and the `CHECK` converges and states the condition the server enforces.
- MariaDB reports `CHECK_CLAUSE` in `utf8mb3`, so a character beyond U+FFFF
  reads as one `?` per byte of its UTF-8 form, while `SHOW CREATE TABLE`
  prints it whole. A `CHECK` holding such a character, such as U+1F600, is
  compared as reported and planned again on every run.
- A `CHECK` written on a column may name only that column on MySQL.
  `CREATE TABLE c (a int, b int CHECK (b > a))` is
  `ERROR 3813 (HY000): Column check constraint ... references other column`
  on MySQL 8.4 and 26.7, and so is the same check on a column that
  `ALTER TABLE` adds or modifies. Ptah refuses such a file when it reads it for
  MySQL, including when backquotes surround the column name. The message
  says to write the check at table level. A unit in `EXTRACT(YEAR FROM d)`
  or `TIMESTAMPDIFF(DAY, d, NOW())` and the type in `CONVERT(d, DATE)`
  refer to no column. MariaDB accepts checks that read another column.
- Both engines accept `CONSTRAINT` without a name before `PRIMARY KEY`,
  `UNIQUE`, `FOREIGN KEY` and `CHECK`, as in
  `CONSTRAINT FOREIGN KEY (p_id) REFERENCES p(id)`. Ptah reads such a clause as
  the same clause written without the keyword, which is how the server builds
  it: it takes the name that clause takes, so an unnamed foreign key counts in
  the same `<table>_ibfk_<n>` sequence as the other unnamed keys of its table,
  and an unnamed `CHECK` in the same sequence as the table's other checks.
  The server answers `ERROR 1064` to every other symbol-less spelling and to a
  `CONSTRAINT` in front of `KEY`, `INDEX`, `FULLTEXT` or `SPATIAL`, with a name
  or without one, and Ptah refuses each of them by name.
- On a column, MySQL accepts `CONSTRAINT` only before `CHECK` and MariaDB only
  before `REFERENCES`, with a name or without one, as in
  `a INT CONSTRAINT ck CHECK (a > 0)` on MySQL. Measured on MySQL 8.4,
  MySQL 26.7 and MariaDB 11.8, the server answers `ERROR 1064` to every other
  kind, such as `a INT CONSTRAINT uq UNIQUE`, `CONSTRAINT pk PRIMARY KEY` or
  `CONSTRAINT nn NOT NULL`, and Ptah refuses each of them by name. Declared at
  table level, a unique key keeps its name on both engines, and a check keeps
  its name on MariaDB. In the column definition of `ALTER TABLE ... MODIFY`,
  MariaDB takes `CONSTRAINT` before nothing, and neither engine takes
  `REFERENCES`, with `CONSTRAINT` in front or without it; Ptah refuses those
  too.
- A bare column `REFERENCES`, as in `a INT REFERENCES p(id)`, means something
  different on each MySQL line: MySQL 8.4 builds nothing from it, while MySQL
  9.7 and 26.7 build the foreign key `<table>_ibfk_<n>` and an index on the
  column. A SQL file is read without the server version, so
  `--dialect mysql` refuses the clause and asks for a table-level
  `FOREIGN KEY`, which every line builds. MariaDB builds the key, and
  `--dialect mariadb` reads it.
- A non-ASCII index name is refused, rather than compared. The two engines fold
  such names differently and not in a way one rule covers: measured on MySQL
  8.4.11 and MariaDB 11.8.9 over a `utf8mb4` connection, `I` beside dotless
  `ı` and `Σ` beside final `ς` are accepted by MySQL and answer `ERROR 1061` on
  MariaDB, while dotted `İ` beside `i` and the Kelvin sign beside `K` do the
  opposite. A lone `prımary` is accepted by MySQL and answers `ERROR 1280` on
  MariaDB, which is why a solitary non-ASCII name is not a safe exception
  either -- it is still an unresolved comparison against the reserved
  `PRIMARY`. ASCII folding is shared and deterministic and is unchanged; a name
  derived from a non-ASCII column is refused for the same reason an explicit
  one is.
- Migration planning refuses a plan whose index names may collide, rather than
  emitting one the server rejects halfway. A name carrying a non-ASCII rune has
  an equivalence class Ptah cannot compute offline, so it is treated as a
  possible conflict with every other index name on that table, ASCII ones
  included -- `İ` collides with plain `i` on MySQL, so grouping only the
  non-ASCII names together would still miss it. Measured, the alternative was a
  half-applied migration: rendering `CREATE INDEX İ` and `CREATE INDEX i`
  against MySQL 8.4.11 creates the first and answers `ERROR 1061` on the
  second.
- **A comparison that reaches the target asks it instead of guessing.** The
  conservative rule above is what an offline run does: `a` beside `ä` is
  accepted by both engines, and offline it is reported as a possible conflict.
  A comparison holding a connection asks, and gets the engine's own answer for
  each pair.
  What is asked is the collision rather than a fold to imitate, because neither
  engine exposes the fold its identifier comparison uses -- measured, none of
  `LOWER()`, `utf8mb4_general_ci`, `utf8mb4_unicode_ci`, `utf8mb4_uca1400_ai_ci`
  or `utf8mb4_bin` reproduces MariaDB's. A temporary table carrying the names as
  keys either creates or answers `ERROR 1061`, which is exactly the question,
  and a temporary table is this session's alone and gives the per-table
  namespace an index name actually lives in.
  A URL that names no database selects none, and an unqualified temporary
  table answers `ERROR 1046` there. On such a run the table goes in the first
  database, in byte order, that the comparison names and that is not one of
  the server's own. A run that names none of the server's databases asks
  nothing and keeps the conservative rule. `PRIMARY` is not asked about in any
  letter case: both engines answer `ERROR 1280` to a key of that name, and it
  is the name of a primary key's index, which no other key may take.
  When every name is ASCII, Ptah needs no probe. Otherwise it sends one
  spelling of each ASCII name and groups names into blocks that fit the
  64-key limit. Every pair involving a non-ASCII name shares a probe.
  If a probe finds a collision, smaller probes locate the pair. A refusal other than
  the duplicate-name answer -- a lost connection, or an account without
  `CREATE TEMPORARY TABLES`, which answers `ERROR 1044` -- is reported rather
  than read as an equivalence.
- Column names are compared ASCII-case-insensitively. Both engines fold ASCII
  case: a table declaring `A` and `a` answers `ERROR 1060`, and a foreign key
  written `a` binds to a column declared `A` and reuses its key -- so modeling
  these names as exact reported drift on every run and missed a duplicate the
  server refuses. Beyond ASCII the two disagree, and the same fold decides both
  questions: MySQL calls `İ`/`i` and the Kelvin sign/`K` one column and MariaDB
  calls `I`/`ı` and `σ`/`ς` one column, each engine accepting a foreign key
  written with either spelling of a pair it folds and reporting a missing key
  column for a pair it does not. Neither folds an accent: `naive` and `naïve`
  are two columns on every line.
- **A comparison that reaches the target asks it about column names too.** The
  server compares a column name by the rule it compares an index name by, so
  the probe above answers both: over 13,896 pairs of names that differ in one
  character related by a case mapping or a canonical decomposition, the pairs
  that answer `ERROR 1061` as keys are exactly the pairs that answer
  `ERROR 1060` as columns, on MySQL 8.4, 9.7 and 26.10 and MariaDB 10.11, 11.4,
  11.8 and 12.3. MySQL and MariaDB up to 11.4 read `İ` as `i`; MariaDB 11.8
  and later compare by a newer case table and read `ı` as `I`. A pair the
  server reads as one column is refused before anything is planned, and a
  declared spelling the server reads as a held column, such as `NAÏVE` for
  `naïve`, is that column rather than a new one. An offline run treats a
  non-ASCII column name as a possible conflict with every column in its table:
  the ASCII half of a pair is why the conflict is table-wide rather than per
  name, since `İ` collides with plain `i` on MySQL.
- A non-ASCII column named by a key, a constraint, or its own `UNIQUE` is
  refused for the same reason, and the disagreement runs deeper there. Asked
  whether two columns differing only by the pair are one name, MySQL folds
  dotted `İ`/`i` and the Kelvin sign/`K` while MariaDB folds `I`/`ı` and
  `σ`/`ς` -- and MariaDB folds the Kelvin pair for that question while treating
  the two as different columns when it resolves a foreign key, so the rule is
  not one per engine either. A column nothing keys takes part in no comparison
  and is kept.
- Two indexes on one table claiming one name are refused. Both engines answer
  `ERROR 1061 Duplicate key name`, so accepting it would describe a table
  neither can create. `KEY (a), KEY a (b)` is that shape: the unnamed index
  takes `a` as soon as it is read, and the later explicit `a` collides with it.
- A table body declares a spatial or full-text index as
  `{SPATIAL|FULLTEXT} [INDEX|KEY] [name] (columns)`, and every optional part of
  that is optional here too — `FULLTEXT (bio)` is as readable as
  `FULLTEXT INDEX ft_bio (bio)`. The `WITH PARSER <name>` clause travels with
  it, as the index's `parser` platform property of MySQL and MariaDB. `KEY` matters as much as `INDEX`: both dump tools normalize to it, so a
  table written with `FULLTEXT INDEX` comes back out of `mysqldump` as
  `FULLTEXT KEY`. An index left unnamed takes the name its server would give
  it, by the rule above.
- `KEY`, `SPATIAL`, `FULLTEXT` and `INDEX` open a table-level index here, and
  both engines reserve all four, so no column carries those names bare. Ptah
  reads the word as an index on this family and in dialect-neutral documents,
  which have no family to ask. A `.sql` source read for another dialect gets a
  column wherever that engine has no table element opening with the word.
  `key`, `spatial` and `fulltext` are columns on PostgreSQL, YugabyteDB,
  CockroachDB, ClickHouse, SQLite and Oracle. SQL Server reserves
  `key`, so only `spatial` and `fulltext` are columns there. `index` is a
  column on PostgreSQL and YugabyteDB, and on CockroachDB unless a
  column list follows it, directly or after a name. SQL Server reads `index` as
  its own inline index and ClickHouse as a data-skipping index, and SQLite and
  Oracle reserve it. All four are columns on an engine a provider serves,
  since no provider states a word that opens an index inside `CREATE TABLE`;
  the Spanner emulator and DuckDB take them so. Read as an index on the other
  dialects, `key text` would be refused, and `spatial nvarchar(32)` has the
  shape of an index named after its type over a column named `32`
  (stokaro/ptah#3089, stokaro/ptah#3299). An index
  names columns, so a column list that is a number is refused, and the refusal
  names the keyword. MySQL and MariaDB answer the same statement with
  `Error 1064`.
- Under `--dialect mysql`, an `ALTER TABLE` in a schema file carrying
  `IF EXISTS` or `IF NOT EXISTS` is refused, because MySQL refuses the guard on
  every operation. MariaDB takes it on `DROP INDEX`, `DROP KEY`,
  `DROP FOREIGN KEY`, `DROP CONSTRAINT`, `DROP COLUMN` and `ADD COLUMN`, and
  Ptah reads it there. MariaDB has no `DROP CHECK` at all, so under
  `--dialect mariadb` a schema file drops a table-level check with
  `DROP CONSTRAINT`. A column-level check is changed with `MODIFY COLUMN`:
  MariaDB refuses `DROP CONSTRAINT` for that check.
- A schema file's `USE app` selects the database of every object a statement
  after it creates without a database, as the server reads it: a table, a
  view, a sequence, a function, a procedure and a trigger's table. So a file
  for a whole server can write `USE app;` and then unqualified names. The
  table a `REFERENCES` clause
  names without a database is looked up in the database of the table holding
  the key, which is where the server looks, whatever `USE` selected.
- A column carrying both a primary key and a `UNIQUE` is written back the way
  it was read, because the two spellings do not mean the same thing.
  `a INT UNIQUE, PRIMARY KEY (a)` builds the primary key and a secondary unique
  index named `a` on both engines, and it is rendered as the table-level key it
  was; `a INT PRIMARY KEY UNIQUE` builds both on MySQL and the primary key
  alone on MariaDB, and it is rendered inline so each engine gives its own
  answer. Folding the first into the second would lose MariaDB's second index.
- A role is a name and nothing else. `CREATE ROLE` takes no attribute on
  either engine, so a declared `login`, `password`, `superuser`, `createdb`,
  `createrole` or `replication` is refused before any SQL is written: what it
  asks for is a user, and Ptah does not manage users. A role always passes on
  the privileges of the roles granted to it, and there is no `NOINHERIT`
  (`Error 1064` on both engines). So every role reads back as inheriting,
  which is what a declaration defaults to, and a declared `inherit="false"` is
  refused rather than created as a role that inherits anyway.
- DDL commits implicitly on both engines, so a failed migration cannot be
  rolled back by the surrounding transaction.
- A schema file's column `COMMENT 'text'` and table `COMMENT = 'text'`, with
  or without the `=`, hold the text the server stores. A doubled quote and a
  backslash escape are read as the server reads them, and of two `COMMENT`
  clauses on one column the last is kept.
- A Go or YAML literal default, a column, table or index comment, an enum
  value and a declared row's value are written with each quote doubled. Under
  the default `sql_mode` each backslash is doubled too, so `a\b` stores those
  three characters. A text default is compared by the string it stores, so
  `'it\'s'` and `'it''s'` are one default. A literal `NULL` on a text column is
  the string `'NULL'`; a schema file writes SQL `NULL` without quotes.
- A session whose `sql_mode` names `NO_BACKSLASH_ESCAPES` reads a backslash in
  a string as the character, so `'a\\b'` stores two backslashes there. Ptah
  reads the mode once, when it connects, and writes the literals above for the
  session that runs them, with each backslash single on such a session:
  `schema apply`, its declared rows, `--dry-run`, and what a dev database
  builds for `schema diff` and for the `--dev-url` rehearsal. Text Ptah writes
  for later is written for the default `sql_mode` whatever the session's: a
  migration file from `migrations generate`, `migrations data`,
  `migrations checkpoint` or `ptah-compat migrate diff`, a saved plan file, and
  the SQL that `schema diff`, `migrations plan`, `schema compare`, `db read` and
  `schema inspect` print.
- SQL a user wrote is sent byte for byte: a view or routine body from a schema
  file, the plan's SQL after `--edit`, and a migration file. `schema apply`
  cuts the `--edit` text into statements the way the session reads it, so the
  prompt rates each statement the session receives. `migrations up` sends a
  migration file as written and cuts it the way the default `sql_mode` reads
  it, so a file Ptah generated stores each such backslash twice on a
  `NO_BACKSLASH_ESCAPES` session. `migrations up` on such a session also needs
  `--tx-mode none`; see [Apply migrations](../../versioned/apply/).
- Two refusals keep text off a session that reads it differently, before
  anything runs. `schema apply --plan` refuses a saved plan that holds a
  backslash on a `NO_BACKSLASH_ESCAPES` session; apply the desired schema
  without `--plan` there. The `--dev-url` rehearsal refuses a plan that holds a
  backslash when the dev session and the target session disagree on
  `NO_BACKSLASH_ESCAPES`; give the dev database the target's `sql_mode`. A plan
  without a backslash runs on either session. With `--format json`, both refusals end
  the run as `refused` with the code `backslash-mode`.
- `ptah-compat` writes these literals the same way, so on a
  `NO_BACKSLASH_ESCAPES` session it stores the declared value. The community
  binary stores four backslashes where the declaration holds one (measured
  with the community binary v1.3.0 and v1.4.0). We are stricter here,
  deliberately: that spelling changes the data the user declared; see
  [Compatibility differences](../../atlas/retained-divergences/#a-backslash-on-a-no_backslash_escapes-session).

## A primary key's name

MySQL and MariaDB name every primary key `PRIMARY`. Both servers accept
`CONSTRAINT items_pk PRIMARY KEY (id)` and keep the key as `PRIMARY`, so a
name the schema gives the key would be lost when the table is created. Ptah
refuses a primary key name other than `PRIMARY` in every format that carries
one: a SQL, DBML or YAML schema file, a Go constraint annotation, and the label
of an HCL `primary_key` block. The name is compared as the server compares
index names, so `primary` passes. A key with no name passes too.

```text
table "items" declares primary key "items_pk", and mysql names every primary
key PRIMARY, so the key cannot carry the name; remove the name
```

The refusal comes before anything is rendered or planned, so nothing reaches
the server. On MariaDB the message names `mariadb`.

`ptah-compat` refuses both spellings. A SQL file given as the `--to` schema is
refused as it loads, with `load --to schema:` in front of the message, and the
database stays empty. The HCL label is refused with `remove the label`. The
community binary drops the label, and it replays the SQL file on the dev
database, where the server names the key `PRIMARY`, and applies that; see
[Compatibility differences](../../atlas/retained-divergences/#a-primary_key-block-label).

## Table options

A table's storage engine, the first value of its auto-increment column and its
default character set are the options `CREATE TABLE` takes as `ENGINE=`,
`AUTO_INCREMENT=` and `CHARSET=`. In a SQL file the equals sign is
optional for these options, `COLLATE` and `ROW_FORMAT`. You can write
`DEFAULT CHARACTER SET utf8mb4` or `DEFAULT CHARSET utf8mb4` and
`DEFAULT COLLATE utf8mb4_bin`. The engine, character set and collation
names may be bare, backquoted or single-quoted.

A Go annotation declares the engine with the
table's `engine` attribute and the others as platform properties of the
target:

```go
//ptah:schema:table name="orders" engine="InnoDB" platform.mysql.auto_increment="1000" platform.mysql.charset="utf8mb4" platform.mariadb.charset="utf8mb4"
type Order struct{}
```

YAML places `auto_increment` and `charset` in the target's platform group, and
an HCL table block takes `engine`, `auto_increment` and `charset` as
attributes, for MySQL and MariaDB alike. An engine or a character set that is
not a name of letters, digits and underscores, and an auto-increment value
that is not a whole number, is refused where it is written.

A YAML table states the engine as `engine`, beside `columns`. That one, and the
`engine` attribute of a Go annotation or an HCL table, hold for every target.
An engine in the platform group of a target goes before them on that target.

The engine and the starting auto-increment value apply when a table is
created. A declared engine that differs from the live one produces a
diagnostic because the planner cannot convert a table to another engine.
The comparison knows the other names the server accepts, such as `HEAP` for
`MEMORY`. A table declared with no engine accepts the one the database holds.
Inspection keeps a non-default engine and an explicitly set
`ROW_FORMAT` so a copy uses the same storage. A read also keeps the default
collation and the character set it names. HCL table blocks omit a character
set or collation already stated by their schema block.

Inspection names storage options that it cannot describe, such as a table's
`KEY_BLOCK_SIZE`, `COMPRESSION` or `STATS_PERSISTENT`. A read of a selected
table with an `INVISIBLE` or `SRID` column is refused, because a later
`MODIFY COLUMN` would remove the attribute. Exclude that table to read the
rest of the database.

## A secondary engine (MySQL HeatWave)

A MySQL HeatWave table names its analytics engine with `SECONDARY_ENGINE`, and
`NOT SECONDARY` keeps a column out of it. Ptah declares, reads, compares and
plans both on MySQL 8.0.16 and later. A community server stores them too,
without the engine they name. MySQL 8.0.16 shows both only in `SHOW CREATE TABLE`,
and Ptah reads them there. In a SQL schema file:

```sql
CREATE TABLE orders (
  id BIGINT NOT NULL PRIMARY KEY,
  note TEXT NOT SECONDARY
) SECONDARY_ENGINE = RAPID;
```

An HCL document writes the spellings Atlas documents:

```hcl
table "orders" {
  secondary_engine = RAPID
  column "id" {
    type = bigint
  }
  column "note" {
    type      = text
    secondary = false
  }
}
```

Go annotations and YAML state them as platform properties of the `mysql`
target: `platform.mysql.secondary_engine="RAPID"` on a table and
`platform.mysql.secondary="false"` on a field, and the same keys in a YAML
`platform: {mysql: {...}}` group.

A plan adds and changes what the declaration states. What the declaration
leaves out stays as the database has it:

| The declaration | The plan |
| --- | --- |
| names an engine the table does not name | `ALTER TABLE ... SECONDARY_ENGINE = name`, after the table's other changes |
| names another engine than the table | `SECONDARY_ENGINE = NULL` first, then the new name, because the server refuses a second engine (`ERROR 3889`) |
| leaves the engine out | nothing; the table keeps its engine |
| states `SECONDARY_ENGINE = NULL`, or `"NULL"` in HCL, YAML and Go | `ALTER TABLE ... SECONDARY_ENGINE = NULL` |
| adds `NOT SECONDARY` to a column | `MODIFY COLUMN` with the whole definition |
| leaves `NOT SECONDARY` out | nothing, and a `MODIFY COLUMN` for another reason keeps the attribute |
| states `secondary = true`, which SQL has no spelling for | `MODIFY COLUMN` without the attribute |

Ptah never loads a table into the engine and never unloads one. Run
`ALTER TABLE ... SECONDARY_LOAD` yourself, for example in a migration of its
own.

MariaDB has neither clause. A MariaDB SQL or HCL schema that states one is
refused, and so is a table or a column that carries one on MySQL before 8.0.16:

```text
SECONDARY_ENGINE needs MySQL 8.0.16 or later, and the target lacks capability secondary_engine
```

## A database's character set

An HCL `schema` block takes `charset` and `collate`, the defaults a table
created later in the database takes. A plan compares them with the database
the URL names and changes the ones that differ, as it does for each database
of a whole server:

```sql
ALTER DATABASE `app` CHARACTER SET latin1 COLLATE latin1_swedish_ci
```

One the block leaves out is the server's to choose. The server keeps the
character set and collation of every table that exists through the change.
A name spelled with the `utf8` alias is compared as the name the server
stores it under, as for a [column collation](#column-collations): on MySQL,
`charset = "utf8"` and `collate = "utf8_general_ci"` are the `utf8mb3` and
`utf8mb3_general_ci` a database holds, and plan no change. With a `--dev-url`
the rehearsal leaves the `ALTER DATABASE` out; see
[dev databases](../../concepts/database-urls-and-dev-databases/).

A SQL schema file states them as options of `CREATE DATABASE` or `CREATE
SCHEMA`, which `ptah schema inspect --format sql` writes for each database of a
whole server, so the file it writes reads back:

```sql
CREATE SCHEMA IF NOT EXISTS `app` DEFAULT CHARACTER SET latin1 COLLATE latin1_swedish_ci;
```

Each option is `[DEFAULT] CHARACTER SET [=] name` (or `CHARSET`) or `[DEFAULT]
COLLATE [=] name`, in any order. The reader refuses two different character
sets, as both engines do (`Error 1302`), and two different collations: MariaDB
refuses those with `Error 1302`, and MySQL keeps the last one and drops the
other. MariaDB's `COMMENT` and MySQL's `ENCRYPTION` are refused, because Ptah
does not model them.

`mysqldump --databases` and `mariadb-dump --databases` write the options in
version guards, and each guard the server runs is read:

```sql
CREATE DATABASE /*!32312 IF NOT EXISTS*/ `app` /*!40100 DEFAULT CHARACTER SET latin1 */ /*!80016 DEFAULT ENCRYPTION='N' */;
```

A guard on a version after 50700, such as the `ENCRYPTION` one, is stepped
over as any such guard is, because its effect depends on the server's version.

## Table partitioning

Ptah declares, reads, renders and plans MySQL and MariaDB partitioning:
`RANGE`, `LIST`, `HASH` and `KEY`, `LINEAR HASH` and `LINEAR KEY`, the
`RANGE COLUMNS` and `LIST COLUMNS` forms, and the partitions with their
bounds. The capability key `inline_partitions` marks the targets that hold
partitions this way. A SQL schema file states it with `PARTITION BY` in
`CREATE TABLE`:

```sql
CREATE TABLE sales (
  id int NOT NULL,
  PRIMARY KEY (id)
) PARTITION BY RANGE (id) (
  PARTITION p0 VALUES LESS THAN (100),
  PARTITION p1 VALUES LESS THAN MAXVALUE
);
```

`mysqldump` and `SHOW CREATE TABLE` write the clause in a version guard after
the table options, `/*!50100 PARTITION BY ... */`. The server runs the guard,
so a schema file read for MySQL or MariaDB reads the partitioning from it. The
guard holds the clause alone. `mysqldump` also writes `ENGINE = InnoDB` on each
partition. The server keeps every partition of a table in one engine, so a
partition engine that names the table's `ENGINE` says nothing more and is read
as absent. One that names another engine, or stands in a table that states no
`ENGINE`, decides the table's engine, and is refused by name. A document that
names no target reads the guard as a comment, so it refuses a guard that holds
`PARTITION BY` and asks for a target rather than lose the partitioning.

A Go annotation or a YAML table states the same clause, without its opening
`PARTITION BY`, in the `partition_by` platform property:

```go
//ptah:schema:table name="sales" platform.mysql.partition_by="HASH (id) PARTITIONS 4"
```

In HCL, use a `partition` block inside the table. Set `type` to `RANGE`,
`LIST`, `HASH` or `KEY`. Supply `by { expr = "id" }` for an expression or
`columns = [column.id]` for `KEY` and the `COLUMNS` forms. For `HASH` or
`KEY`, set `linear = true` for linear partitioning and `partitions` for a
count. For named partitions, add a `partition "name"` block for each one.
Use `values_less_than = ["100"]` for a range or `values_in = ["1", "2"]`
for a list. A partition's `comment` records its SQL `COMMENT`.
Changing only that comment can still copy rows during reorganization.

A read takes the partitioning from `information_schema.PARTITIONS`, so `db
read` and `ptah-compat schema inspect` write it back. The server stores an
expression and a bound in its own spelling, so the comparison reads both
without letter case, backticks and white space outside quoted literals:
`YEAR(created)` compares equal to the `year(`created`)` the server reports.
The comparison also reads equivalent parentheses, `MOD(a, b)` and `a % b`,
and `DAY(d)` and `DAYOFMONTH(d)` as the same expression. Comments between
partition keywords and within partition expressions do not affect the layout.

The bound of a `RANGE` or `LIST` partition that is not a `COLUMNS` form must be
a whole number, `NULL` in a list, or `MAXVALUE`, because the server stores an
expression there as the number it evaluates to. It stores an unquoted whole
number without leading zeros in every form, so `VALUES LESS THAN (010)` and
`VALUES LESS THAN (010, '2020-01-01')` compare equal to the `10` it reports; a
quoted literal keeps its bytes. The values of a `LIST` partition compare as a
set, `COLUMNS` forms included: `VALUES IN (3, 1, 2)` compares equal to
`VALUES IN (1, 2, 3)`. A plan writes a bound as the source declares it.

When the current source omits coverage for partitioning or `KEY_BLOCK_SIZE`,
Ptah reports an explicit request for that property as undecided. A desired source with no claim about the property keeps the current value.

A plan changes the partitions of a table that exists in place:

| Change | Statement |
| --- | --- |
| A `RANGE` partition added after the last one, or a `LIST` partition added | `ADD PARTITION` |
| A `RANGE` partition or a `LIST` partition whose values are all removed | `DROP PARTITION`, which deletes its rows |
| A span of `RANGE` partitions with other bounds, or `LIST` values that move, including a partition rename or merge | `REORGANIZE PARTITION ... INTO` |
| The method, the key, or the `HASH` and `KEY` partitions change, or a changing `LIST` partition retains only some values | `PARTITION BY`, which rewrites the table and requires every row to fit the new layout |
| The partitioning removed | `REMOVE PARTITIONING`, which rewrites the table |

A partitioning change can stand beside another change of the same table,
and the server takes the statements in one order only. A unique key must hold
every column of the partitioning (ERROR 1503), a column the partitioning uses
cannot be dropped (ERROR 3855), and a table that holds a foreign key, or that
one references, cannot be partitioned (ERROR 1506 on MySQL, 1217 on MariaDB).
So the plan writes `REMOVE PARTITIONING` before the table's other changes, and
`PARTITION BY` or a partition statement after them, once the columns and keys
the new partitioning needs exist and the foreign keys into the table are
dropped. A change of the key beside another change of the table removes the
partitioning first and partitions the table again last; a change of the key
alone is one `PARTITION BY`.

A URL without a database reads partitioning for each table in its own
database. Adding partitioning to an existing table then produces the
same plan as a connection to that database.

With `diff.online_alter`, the algorithm and lock come before the
partition clause. Both engines refuse `ALGORITHM=INPLACE` for
`PARTITION BY` and `REMOVE PARTITIONING`. MySQL also accepts algorithm
and lock clauses before individual partition operations. MariaDB has
no such syntax for those operations, so Ptah refuses the online request.
For a planned table copy, MariaDB can accept `ALGORITHM=COPY, LOCK=NONE`.

Migration lint rates each of these statements: `destructive/drop-partition`
reports `DROP PARTITION` and `TRUNCATE PARTITION`, which `ptah migrations up`
refuses without `--allow-destructive`,
`rewrite/reorganize-partition` reports `REORGANIZE PARTITION` and `COALESCE
PARTITION`, and `rewrite/change-partitioning` reports `PARTITION BY` and
`REMOVE PARTITIONING`.

Forms the model does not hold are refused by name, from every source:
subpartitions (`SUBPARTITION BY`), MariaDB's `PARTITION BY SYSTEM_TIME` and
`DEFAULT` partition, `KEY ALGORITHM`, partition options such as
`MAX_ROWS` or `DATA DIRECTORY`, and a version-guarded comment inside
the clause. So is an `ALTER TABLE` in a schema
file that opens with a partition operation, since a schema file declares the
partitioning in `CREATE TABLE`:

```text illustration
unsupported feature: SUBPARTITION BY: Ptah does not model this form of MySQL or MariaDB partitioning
```

A table that holds such a form, created outside Ptah, is read without its
partitioning, and the comparison leaves it undecided rather than remove it.
`information_schema.PARTITIONS` does not show every such form: it holds no
`KEY ALGORITHM` and no partition option other than a comment, and MariaDB
reports a `DEFAULT` partition with the bound `0`, or `MAXVALUE` in a `LIST
COLUMNS` table. So a read also takes `SHOW CREATE TABLE` of each partitioned
table it keeps and reads the clause the way a schema file is read.
The read names the table in the same places it names an [event](#events):
`schema compare` lists it under the report, and `db read`, `schema apply` and
`schema diff` warn on standard error:

```text illustration
warning: table partitioning "sales" in the database is left out: SUBPARTITION BY: Ptah does not model this form of MySQL or MariaDB partitioning, so no comparison sees the partitions, and SQL written from this read creates the table without them
```

The community binary writes a SQL file's clause as an option the server
refuses with ERROR 1064, reports a table that exists without partitions as
synced, and writes no partitioning from `schema inspect`. `ptah-compat` reads,
plans and writes the partitioning instead. We do not copy that defect: the
binary loses what the author wrote.

## System-versioned tables

Ptah does not model MariaDB system versioning: no declaration can state `WITH
SYSTEM VERSIONING`, and SQL written from a read would create the table without
its history. A read of a database that holds a system-versioned table refuses
the table by name, so `db read`, `schema plan`, `schema apply` and
`ptah-compat schema inspect` stop before anything is planned:

```text illustration
unsupported feature: table "app.sv" is system-versioned (WITH SYSTEM VERSIONING), which Ptah does not model; leave it out of the run with --exclude 'sv'
```

A run whose `--exclude` or `--include` leaves the table out reads the rest of
the database. The table, its rows and its history stay as they are. The refusal
names `--exclude` only on a command that has it. The commands that write no SQL
from the read, such as `ptah schema stats` and `ptah migrations baseline`, go on.

The community binary leaves such a table out of what it reads without a word,
so `ptah-compat` is stricter here, deliberately. The measurement is under
[A MariaDB system-versioned table](../../atlas/retained-divergences/#a-mariadb-system-versioned-table).

A MariaDB `UUID`, `INET4` or `INET6` column takes a string literal as a
default. Ptah quotes values such as `::1` when rendering the declaration.

## A column default with an operator

MySQL and MariaDB take an expression default only in parentheses. MySQL 26.10
and MariaDB 12.3 answer ERROR 1064 (42000) to `DEFAULT 1 + 2`, `DEFAULT 5 - 2
NOT NULL` and `DEFAULT (1) + 2`, and take `DEFAULT (1 + 2)`. A SQL schema file
read with `--dialect mysql` or `--dialect mariadb` is refused at the operator,
before anything is planned, and the refusal names the parenthesized form,
`write DEFAULT (1 + 2)`. A version gate after the default, such as
`/*!80023 INVISIBLE */`, stays the column's.

Both engines read `||` as `OR` under their default SQL mode and as a
concatenation only under `PIPES_AS_CONCAT`. MySQL 8.4 to 26.10 store
`DEFAULT ('a' || 'b')` as `((0 <> 'a') or (0 <> 'b'))` and answer
ERROR 1292 (22007) to the INSERT that takes it; MariaDB 11.8 to 12.3 store
`('a' or 'b')` and insert 0. A schema file read with either dialect is
refused at the first `||`, in parentheses or without, and the refusal writes
the default with a call that concatenates under every mode where the
operands stand: `write DEFAULT (CONCAT('a', 'b'))`, and
`write DEFAULT (coalesce(CONCAT('a', 'b'), 'c'))` for
`(coalesce('a' || 'b', 'c'))`. Write `OR` where a logical or is meant.

On MariaDB, a rollback that restores a dropped column also restores its
column check. This includes `json_valid` on a `JSON` column stored as
`LONGTEXT`.

## Column character set and ON UPDATE

A column's `CHARACTER SET` and its `ON UPDATE` clause, such as
`ON UPDATE CURRENT_TIMESTAMP(6)`, exist only in MySQL and MariaDB, so the MySQL
owner holds them rather than the common column. Each source binds them to that
family:

- SQL: `CHARACTER SET` or `CHARSET`, and `ON UPDATE`, in a column definition.
- Atlas HCL: the `charset` and `on_update` attributes of a `column` block.
- Go annotations and YAML: the platform properties `charset` and `on_update`,
  as `platform.mysql.charset="latin1"` on a `//ptah:schema:field` directive or
  under a column's `platform: {mysql: {...}}` group. The key is read for the
  target it names, so a MariaDB target needs `platform.mariadb`.

Another target leaves the settings out without a report, because the binding
says they are not meant for it. A value bound to no target is refused there.

Adding, changing or removing `ON UPDATE` plans a `MODIFY COLUMN`. Equivalent
spellings such as `NOW()` and `CURRENT_TIMESTAMP` agree. The fractional
precision matters.

Ptah compares a character set through the [column collation](#column-collations)
it selects. A change from `utf8mb4` to `latin1` alone plans a destructive
`MODIFY COLUMN` because the server converts every value. A database read
reports a character set for every text column, inherited ones included,
and an export writes what it read.

## Column collations

A column's `COLLATE` is written on the column, in `CREATE TABLE` and in
`MODIFY COLUMN`, and compared with the collation the column holds. A read
reports that collation whether the column declares it or takes it from its
table, so `COLLATE utf8mb4_unicode_ci` on a column of a table whose default is
`utf8mb4_unicode_ci` is no change. Names compare ignoring case, and
`COLLATE 'utf8mb4_bin'` is the same name as `COLLATE utf8mb4_bin`. A changed
collation is planned as `MODIFY COLUMN`, which restates the column with the
declared collation and its declared character set.

A name the server stores under another name is compared as the stored name.
MySQL stores a collation of the `utf8` character set under `utf8mb3`, so
`COLLATE utf8_bin` holds as `utf8mb3_bin`. MariaDB does the same while its
`old_mode` holds `UTF8_IS_UTF8MB3`, which is the default, and stores it under
`utf8mb4` when `old_mode` leaves that flag out. Ptah asks the server what
`utf8` names in the session it reads with, so a URL that sets `old_mode`, such
as `mariadb://user:pass@host:3306/app?old_mode=%27%27`, is compared the way the
server stores what that session writes.

MariaDB also takes a collation without its character set, so
`COLLATE uca1400_ai_ci` on a `utf8mb4` column holds as `utf8mb4_uca1400_ai_ci`,
and `COLLATE DEFAULT`, which selects the
default collation of the column's character set and is compared as no
collation. Both servers accept a collation on a type that holds none, such as
`int COLLATE utf8mb4_bin`, and keep none, so such a collation is not compared.

A column that declares no collation takes one from the server: the default
collation of a character set the column names, or else its table's default
collation. `CHARACTER SET utf8mb4` in a table whose default is
`utf8mb4_unicode_ci` gives `utf8mb4_0900_ai_ci` on MySQL 8.4 and
`utf8mb4_uca1400_ai_ci` on MariaDB 12.3, and `CHARACTER SET latin1` gives
`latin1_swedish_ci` on both. Ptah reads each character set's default from the
server it compares with, in the session it reads with: MySQL's
`default_collation_for_utf8mb4` and MariaDB's `character_set_collations` are
honored.

The column is compared with the collation it takes, and one that holds
another is reset with a `MODIFY COLUMN` that names no collation, so the server
resolves it the same way. A column that names no character set is not compared
where the declaration names neither a character set nor a collation for its
table, since the database's default decides it. Nor is a column whose type
carries an attribute that selects a collation of its own, such as
`varchar(20) BINARY`.

A table's default collation is compared too, where the declaration names it or
names the table's character set. A changed one is planned in one statement
with the reset of each column that takes it,
``ALTER TABLE `t` COLLATE utf8mb4_general_ci, MODIFY COLUMN `n` varchar(20)``,
which names the character set too where it changes:
``ALTER TABLE `t` CHARSET latin1, COLLATE latin1_bin, MODIFY COLUMN `n` varchar(20)``.
The table option alone leaves the collation of every existing column as it
is. In the same statement the server gives a reset column the new default, so
one apply converges. A change of a table's default collation is rated a
warning, because a column added or restated without a collation takes it.

The pinned Atlas community binary plans the same statement when it is given a
dev database, and the table option alone without one; see
[A changed MySQL table collation](../../atlas/retained-divergences/#a-changed-mysql-table-collation).
MariaDB lists its UCA 14.0.0 collations, such as `utf8mb4_uca1400_ai_ci`, with
no character set, and the binary reads no character set for a table that
holds one. `ptah-compat` writes the change between two of them as the binary
does, `COLLATE utf8mb4_uca1400_ai_ci` without `CHARSET utf8mb4`. The collation
names its character set, so the server makes the same change.

Where the other side is not a UCA 14.0.0 collation, `ptah-compat` writes the
character set the collation names, and a column that takes the table's new
collation is restated without a character set, so it takes the collation the
table declares. The binary writes the dev database's character set on the
table and `CHARSET utf8mb3` on the column, which MariaDB can refuse, or which
gives the column the default collation of `utf8mb3`; see
[A MariaDB table changed to a UCA 14.0.0 collation](../../atlas/retained-divergences/#a-mariadb-table-changed-to-a-uca-1400-collation).

A foreign key stands on the collation of both its ends, so the server refuses
a change of either end's collation while the key stands: MySQL with Error 3780
and MariaDB with Error 1832. Ptah drops the key, changes both ends, and adds
the key back, as it does for a change of the columns' type, so one apply
changes a key and the column it references together. A change of the
character set is a change of the collation. The statements are not one
transaction: where the referenced table fails with Error 1366 after the
referencing one converted, the key stays dropped, and the next plan finishes
the change and adds it back, as it does after a failed change of type.

Changing a column from `utf8mb3` to `utf8mb4`, or from `ascii` to either
of those character sets, keeps every existing character at the same byte
length. Ptah warns about the collation change. It rates other character set
conversions as destructive and reports `column_charsets_converted` in
`ptah schema drift`. For example, converting a long `latin1` value to
`utf8mb4` can exceed a `TEXT` column's byte limit. The table's
change and the column resets are one statement, so a value that fails the
conversion leaves the table's default and its columns as they were.

A diff of two schema files predicts what the server gives the tables of the
`--from` file, as a read of the tables built from it would report: each
table's default collation, and the collation of each column that names none.
The character set defaults come from the dev database's session where
`--dev-url` names one, so a dev URL that sets `default_collation_for_utf8mb4`
is honored, and otherwise from the defaults of the newest release line Ptah
tests: `utf8mb4_0900_ai_ci` on MySQL and `utf8mb4_uca1400_ai_ci` on MariaDB
for `utf8mb4`. The `--to` file is resolved from the same defaults, so a file
compared with itself plans nothing, and a changed table default or column
character set is planned as it is against a server.

MySQL and MariaDB compare `DEC` and `FIXED` as `DECIMAL`, `INT1` as
`TINYINT`, `INT3` and `MIDDLEINT` as `MEDIUMINT`, and `LONG` as
`MEDIUMTEXT`. MySQL reports `GEOMETRYCOLLECTION` as `GEOMCOLLECTION`.
Precision, scale and integer width still matter.

`NATIONAL CHAR` and `NCHAR` select `CHAR` in the national character set.
`NATIONAL VARCHAR` and `NVARCHAR` do the same for `VARCHAR`. Ptah compares
the resulting column with the national character set's default collation.

A character type with `CHARACTER SET binary` is stored as the binary type of
the same length: `varchar(10) CHARACTER SET binary` as `varbinary(10)`,
`char(4) CHARACTER SET binary` as `binary(4)`, and `text CHARACTER SET binary`
as `blob`. This also applies when a Go field or a platform override includes
the character set in its type. The comparison accepts the stored type.
A `--from` schema file holds its columns at the stored type too, so two files
that spell one column both ways diff as synced in either direction.

A `mysql://`, `mariadb://` or `maria://` URL cannot say whether the server is
MySQL or MariaDB, and the server can. A `schema diff` or `schema inspect` that
creates a schema file on the dev database reads the file again for the dev
server's dialect where the URL named the other, so the table options the file
states, such as `COLLATE=utf8mb4_unicode_ci`, reach the tables it creates, as
`schema apply` and `migrations generate` read a file from the start. The second
read resolves the source again: a desired schema that a `data "external_schema"`
program writes runs that program a second time, so the program has to print the
same schema on each run and change nothing else.

## FULLTEXT parser

A FULLTEXT index's parser plugin, such as `ngram`, is an option of the MySQL
family, declared as the index's `parser` platform property. A Go annotation
and YAML state it for each target that should write it:

```go
//ptah:schema:index name="ft_bio" fields="bio" type="FULLTEXT" platform.mysql.parser="ngram" platform.mariadb.parser="ngram"
```

An HCL index block takes `parser`, as Atlas writes it, for MySQL and MariaDB
alike, and a schema file's `WITH PARSER` reads the same way. A parser that is
not a name of letters, digits and underscores is refused where it is written.
Ptah writes `WITH PARSER` directly so the dev database can replay the
statement. It refuses executable version comments during replay.
Ptah reads the parser from `SHOW CREATE TABLE`. Adding, changing or
removing a parser rebuilds the index. Another target leaves it out.

## TLS with a private certificate authority

A server whose certificate a private certificate authority signed is verified
against that authority with the `ssl-ca` URL parameter. It names a PEM file of
one or more CA certificates:

```text
mysql://app:secret@db.internal:3306/shop?ssl-ca=/etc/ptah/mysql-ca.pem
```

`ssl-ca` requires TLS and verifies two properties: the server's certificate
chains to a certificate in the bundle, and the certificate names the URL's
host. That is what the MySQL client's `--ssl-mode=VERIFY_IDENTITY` checks.
[`ssl-mode=VERIFY_CA`](#choose-what-the-connection-verifies) leaves out
the host name.

The bundle replaces the system roots for this connection only. The process trust
store is neither read nor changed, so two URLs naming different bundles connect
side by side. `mariadb://`, `maria://` and the Go-driver form
`mysql://app:secret@tcp(db.internal:3306)/shop?ssl-ca=...` take the parameter
the same way, and `tls=true` beside it changes nothing. The name is read
without regard to case, and `ssl_ca` is the same parameter, as in MySQL option
files.

The name is the MySQL and MariaDB client option for the same file, and the
name the Atlas URL documentation gives a custom CA. `ptah-compat` reads it in
the same URLs. The pinned Atlas CLI community binary does not apply it.
Without `tls`, it sends `ssl-ca` to the server as a session variable, and the
server answers `Error 1064`. With `tls=true`, the handshake fails with
`x509: certificate signed by unknown authority` whichever file `ssl-ca` names.
`PTAH_ATLAS_STRICT_COMPAT=1` refuses the parameter for that reason (see [Strict Community Edition mode](../../atlas/strict-ce-mode/)).

### Try it locally

These commands create a certificate authority and a server certificate for
`127.0.0.1` and `localhost`, start MySQL with them, and read the database
through the authority. They need `openssl`, Docker and a free port 3306.

```sh
mkdir tls
openssl req -x509 -newkey rsa:2048 -nodes -days 30 -subj "/CN=Local MySQL CA" \
  -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=critical,keyCertSign,cRLSign" \
  -keyout tls/ca-key.pem -out tls/ca.pem
openssl req -newkey rsa:2048 -nodes -subj "/CN=127.0.0.1" \
  -keyout tls/server-key.pem -out tls/server.csr
printf 'subjectAltName=IP:127.0.0.1,DNS:localhost\n' > tls/server.ext
openssl x509 -req -in tls/server.csr -CA tls/ca.pem -CAkey tls/ca-key.pem \
  -CAcreateserial -days 30 -extfile tls/server.ext -out tls/server-cert.pem
chmod 0644 tls/*.pem
```

The server runs as another user inside the container, so the files are made
readable to it. These keys exist for this example only.

```sh
docker run -d --name mysql-tls -p 3306:3306 \
  -e MYSQL_ROOT_PASSWORD=secret -e MYSQL_DATABASE=app \
  -v "$PWD/tls:/etc/mysql-tls:ro" \
  mysql:8.4 \
  --ssl-ca=/etc/mysql-tls/ca.pem \
  --ssl-cert=/etc/mysql-tls/server-cert.pem \
  --ssl-key=/etc/mysql-tls/server-key.pem
until docker exec mysql-tls mysql -uroot -psecret -h127.0.0.1 -e 'SELECT 1' >/dev/null 2>&1; do sleep 2; done
docker exec mysql-tls mysql -uroot -psecret -h127.0.0.1 app -e 'CREATE TABLE notes (id int PRIMARY KEY)'
ptah db read --db-url 'mysql://root:secret@127.0.0.1:3306/app?ssl-ca=tls/ca.pem'
```

The read prints the `notes` table. A bundle that did not sign the server's
certificate stops the command at exit 2:

```sh
openssl req -x509 -newkey rsa:2048 -nodes -days 30 -subj "/CN=Another CA" \
  -addext "basicConstraints=critical,CA:TRUE" -keyout other-key.pem -out other-ca.pem
ptah db read --db-url 'mysql://root:secret@127.0.0.1:3306/app?ssl-ca=other-ca.pem'
```

```text
Error connecting to database: failed to ping database: tls: failed to verify certificate: x509: certificate signed by unknown authority
```

Remove the server with `docker rm -f mysql-tls`.

### A bundle Ptah cannot use

The bundle is read when the connection opens, before the server is contacted.
Every PEM block in it must be a certificate that parses; text between blocks,
such as the comments a distribution bundle carries, is ignored. A missing or
unreadable file, a file holding no PEM certificate, a damaged certificate, and
a block that is not a certificate, such as a private key, each stop the command
at exit 2 and name the file by its absolute path:

```text
the ssl-ca parameter names a CA bundle Ptah cannot use: CA bundle /work/tls/server-key.pem holds a PEM block that is not a certificate: block 1 is "PRIVATE KEY", and the bundle takes CA certificates only
```

A server certificate issued for another host name fails the handshake with
`x509: certificate is valid for ..., not ...`, unless the URL sets
`ssl-mode=VERIFY_CA`. No failure falls back to an unverified or an unencrypted
connection, and no message repeats the password.

Ptah refuses a URL that contradicts `ssl-ca`, before it connects:

- `tls=false`, `tls=skip-verify`, `tls=preferred` and
  `allowFallbackToPlaintext=true`, each of which leaves the connection
  unverified or unencrypted;
- a socket address, `mysql+unix://` or `unix(...)`, which names no host to
  verify. Every `ssl-mode` applies to TCP connections only, too;
- a port with no host, as in `mysql://app@:3306/shop`, unless `ssl-mode` leaves
  out the host name. A URL that names no address at all dials
  `127.0.0.1:3306`, and the certificate must name `127.0.0.1`;
- an empty `ssl-ca`, or `ssl-ca` given twice, in any spelling.

Every URL parameter whose name starts with `ssl-` or `ssl_`, in any case,
belongs to Ptah. Ptah reads `ssl-ca`, `ssl-cert`, `ssl-key` and `ssl-mode`. It
refuses other names in that group, such as `ssl-cipher`, before it connects.
The driver would send such a parameter to the server as a
session variable, which the server refuses with an error that carries the
value. So the URL cannot set a session variable whose name starts with `ssl_`.

### Choose what the connection verifies

The `ssl-mode` URL parameter says which checks the server's certificate has to
pass. It takes three values of the MySQL client option with the same name. Each
requires TLS and never continues without it:

| Value | Chain, validity dates and use as a server | Host name |
| --- | --- | --- |
| `VERIFY_IDENTITY` | verified | verified |
| `VERIFY_CA` | verified | not compared |
| `REQUIRED` | not verified | not compared |

A URL with `ssl-ca` or a client certificate and no `ssl-mode` verifies both, as
`VERIFY_IDENTITY` does. Set `VERIFY_CA` for a server whose certificate names another host or none:

```text
mysql://app:secret@db.internal:3306/shop?ssl-ca=/etc/ptah/mysql-ca.pem&ssl-mode=VERIFY_CA
```

PostgreSQL calls this level `sslmode=verify-ca`. Ptah accepts every server that presents a certificate of an authority in
the bundle, so name a bundle whose authorities sign for your database servers
only. Give the server a certificate for its host name where you can, and leave
`ssl-mode` out.

- `VERIFY_CA` needs `ssl-ca`. Public authorities sign certificates for every
  host, so a certificate of theirs says nothing about the server unless its host
  name is compared.
- `VERIFY_IDENTITY` without `ssl-ca` verifies the server against the certificate
  authorities of the system, as `tls=true` does.
- Case does not matter, and `verify-ca` is the same value as `VERIFY_CA`. An
  empty value, a repeated parameter and any other value are refused. The `tls`
  parameter sets the other levels of encryption.
- Every value works with a client certificate. `VERIFY_CA` and `VERIFY_IDENTITY`
  refuse the `tls` values listed above.

`REQUIRED` is for an account that needs a client certificate on a server whose
certificate nobody can verify:

```text
mysql://app:secret@db.internal:3306/shop?ssl-mode=REQUIRED&ssl-cert=/tls/client.pem&ssl-key=/tls/client-key.pem
```

It is the level of `tls=skip-verify`, and PostgreSQL calls it `sslmode=require`.
Anyone who can answer in place of the server can receive the password and the SQL,
so verify the server wherever you can. `REQUIRED` refuses `ssl-ca`, which it
would not read. It also refuses `tls=false`, `tls=preferred` and
`allowFallbackToPlaintext=true`, which allow a connection without TLS, and
`tls=true`, which verifies the server.

The pinned Atlas CLI community binary sends `ssl-mode` to the server as a session
variable, and the server answers `Error 1064`. `PTAH_ATLAS_STRICT_COMPAT=1`
refuses the parameter.

### Where the path is read

A relative path is read from the directory the command runs in, not from the
directory of a configuration file that holds the URL. Percent-encode a `%`,
`&`, `+` or `#` in the path; a `/` may be written as is or as `%2F`.

The Ptah process reads the file, so when Ptah runs in a container the bundle
has to be inside that container, and the URL names the path there:

```sh
docker run --rm -v "$PWD/tls/ca.pem:/tls/ca.pem:ro" ghcr.io/stokaro/ptah:latest \
  db read --db-url 'mysql://app:secret@db.internal:3306/shop?ssl-ca=/tls/ca.pem'
```

In Kubernetes, mount the CA certificate from a ConfigMap or a Secret and name
the mounted file. A CA certificate is public, and a ConfigMap is enough for it.

A dev database or shadow database URL takes `ssl-ca` the same way, and a
scratch database Ptah creates on the server a URL names is reached with that
URL's `ssl-ca`.

### A CA certificate is not a client certificate

An account with `REQUIRE SSL` needs an encrypted connection. Accounts with
`REQUIRE X509`, `REQUIRE ISSUER` or `REQUIRE SUBJECT` also need a client
certificate. For mutual TLS, give both paths in the database URL.

- `ssl-cert` names a PEM file with the client certificate first, followed by
  any intermediate certificates. Each certificate must parse.
- `ssl-key` names the matching unencrypted private key in PEM format. Keep it
  readable only by the account running the command. In a container, mount it
  as a read-only secret.

Each file must be a regular file of at most 4 MiB. Keep a single private
key in the key file.
For example, append `&ssl-cert=/tls/client.pem&ssl-key=/tls/client-key.pem`
to a URL that already names `ssl-ca`. The client still uses the account's
password. Each connection in the pool and each scratch database on that
server uses the pair. A missing file, a damaged pair or a key that does
not match the certificate stops the connection before the first dial.

Ptah's built-in connector checks the server's certificate chain and its host
name, unless [`ssl-mode`](#choose-what-the-connection-verifies) asks for less.
Without `ssl-ca`, Ptah trusts the system authorities. With `ssl-ca`, it trusts
only that bundle. The same rules for TCP, path spelling, repeated parameters
and conflicting TLS options apply to the pair. Both `ptah` and the default
`ptah-compat` accept it. Strict Community Edition mode refuses it.

A MySQL server started without certificates generates its own, and the
generated server certificate names no host. Host name verification cannot pass
against it, so give the server a certificate whose `subjectAltName` holds the
host name or address the URL uses. Ptah does not read a host name from the
certificate's common name. To keep the generated certificate, copy `ca.pem` from
the server's data directory, name it in `ssl-ca` and set `ssl-mode=VERIFY_CA`.

### Tools Ptah starts

The `mysqldump` pre-flight hook and the online-DDL tools, gh-ost and
pt-online-schema-change, open their own connections. Ptah holds each to the TLS
the URL demands, or refuses to start it:

| The URL sets | `mysqldump` of MySQL | `mysqldump` of MariaDB | gh-ost | pt-online-schema-change |
| --- | --- | --- | --- | --- |
| `ssl-ca` | `--ssl-mode=VERIFY_IDENTITY --ssl-ca` | `--ssl --ssl-verify-server-cert --ssl-ca` | `--ssl --ssl-ca` | refused |
| `ssl-ca` and `ssl-mode=VERIFY_CA` | `--ssl-mode=VERIFY_CA --ssl-ca` | refused | refused | refused |
| Client pair with `ssl-ca` | CA options plus `--ssl-cert` and `--ssl-key` | CA options plus `--ssl-cert` and `--ssl-key` | refused | refused |
| Client pair with system roots | refused | refused | refused | refused |
| `tls=true` or `ssl-mode=VERIFY_IDENTITY` alone | refused | refused | `--ssl` | refused |
| `tls=skip-verify` or `ssl-mode=REQUIRED` | `--ssl-mode=REQUIRED` | refused | `--ssl --ssl-allow-insecure` | refused |
| Client pair with `ssl-mode=REQUIRED` | `--ssl-mode=REQUIRED`, `--ssl-cert` and `--ssl-key` | refused | refused | refused |
| no `tls`, `tls=false`, `tls=preferred` | no option | no option | no option | no option |

`tls=true` verifies the server against the certificate authorities of the
system, and `mysqldump` verifies it only against a file it is given. Name that
file in the URL to use the hook, for example
`ssl-ca=/etc/ssl/certs/ca-certificates.crt`. The MariaDB program has no option
that refuses an unencrypted connection without verifying the server, and Ptah has
no TLS setting to give pt-online-schema-change. A migration that this tool should
run is refused, also when a row threshold chose the tool. Use gh-ost, or write
`fallback: plain` under `online_ddl` or the directive `online_ddl_fallback=plain`:
a plain `ALTER TABLE` then runs on Ptah's own connection.

The MariaDB program and gh-ost have no option that verifies the authority and
leaves out the host name. Ptah refuses both for `ssl-mode=VERIFY_CA` instead of
starting them with a weaker check. Remove `ssl-mode` where the server's
certificate names the URL's host. For gh-ost, `fallback: plain` works as
described above.

For a client certificate, choose the built-in connection directly. If Ptah
selects an installed online-DDL tool, it refuses the client identity before
launching the tool, even with `fallback: plain`.

The MariaDB program of 11.8 does not compare the certificate's host name when the
URL names a loopback address, such as `127.0.0.1`. The certificate still has to be
signed by an authority of the bundle.

The dump program reads the certificate and key at the paths in the URL.
Use the hook only with a program you trust to read those files.

A command you name with `--pre-up-hook` or `--pre-down-hook` receives the URL as
text in `PTAH_DB_URL`. Ptah cannot hold that command to the TLS settings of the
URL. If it connects to the server, apply them there.

A provider manifest can claim a MySQL-family engine, such as `mysql`, and a
command can name it with `--provider-engine`. The provider is then handed the URL as
text, and Ptah's connector does not take part. Ptah refuses a URL with
`ssl-ca`, `ssl-cert`, `ssl-key` or `ssl-mode` before the provider receives it.
The provider contract cannot require these checks or the client identity.

## What the connecting account needs

`information_schema` lists only what the connecting account holds a privilege on,
and MySQL and MariaDB have no other catalog an ordinary account can read. A
comparison reads a missing row as a missing object, so a read that cannot prove it
saw a kind of object is refused rather than answered. The refusal comes before any
result, at exit 2, and names what is missing:

```text
the account reader@% cannot see everything in database "app": information_schema lists only what an account holds a privilege on, and a comparison reads a hidden object as absent. The account needs:
  - triggers: TRIGGER on `app`.*
  - procedures and functions: SHOW_ROUTINE on *.*
```

Every command that reads a schema gives this answer: `schema diff`, `schema
compare`, `schema drift`, `schema inspect`, `schema plan`, `schema apply`,
`migrations generate` and `db read`. A plan needs it as much as a report does: an
apply that believes an object is absent plans from that belief. `ptah-compat` gives
the same answer at exit 1, the one failure code its surface has.

The documents of `schema plan`, `schema apply` and `schema drift` report a refused
read of the target with the kind `permission_denied` and a `missing_privileges`
list, so a caller need not read the sentence.
[Why a command failed](../../reference/exit-codes/#why-a-command-failed) gives the
fields.

Ptah reads `SHOW GRANTS` for the connecting account before it decides which
objects the account can see. If the server or proxy rejects this statement, the
read fails. The privilege visibility described below was measured on direct
MySQL and MariaDB servers. It has not been verified on AWS RDS, Aurora, Google
Cloud SQL, Azure Database for MySQL, ProxySQL, or Vitess. If one of these
services gives a different result, open an issue with the product and version,
account grants, and a reproducible read failure.

What each kind of object takes, measured on MySQL 8.4 and 26.10 and on MariaDB
11.8 and 12.3:

| Objects | MySQL | MariaDB |
| --- | --- | --- |
| Tables and views, with their columns and indexes | `SELECT`, `INSERT`, `UPDATE` or `REFERENCES` on the database or globally | The same |
| Primary keys, unique keys, foreign keys, `CHECK` constraints | Nothing more | A privilege beyond `SELECT` on the table or above it, such as `SHOW VIEW` |
| View definitions | `SELECT` and `SHOW VIEW` on the view or above it | The same |
| Triggers | `TRIGGER` on each table or above it | The same |
| Procedures and functions | `SHOW_ROUTINE` globally, or `SELECT` globally | `SHOW CREATE ROUTINE` on the database or globally, `SELECT` globally, or `SELECT` on `mysql.proc` |
| Events, which no comparison reads | `EVENT` on the database or globally, for a report to [name them](#events) | The same |

So this account gets the same comparison as `root`, roles and grants aside:

```sql
-- MySQL
GRANT SELECT, SHOW VIEW, TRIGGER ON app.* TO reader;
GRANT SHOW_ROUTINE ON *.* TO reader;

-- MariaDB
GRANT SELECT, SHOW VIEW, TRIGGER, SHOW CREATE ROUTINE ON app.* TO reader;
```

`TRIGGER` also lets the account create and drop triggers. Neither engine has a
privilege that only shows them.

Where a grant applies decides what it proves:

- **A grant on one table says nothing about the others.** The list of tables needs
  a privilege on the database or a global one, however many tables the account holds
  a grant on. `TRIGGER` and the MariaDB constraint privilege are read table by table
  once the list is complete, so a grant on every table counts.
- **A database-level grant is a pattern, and the most specific one applies.**
  ``GRANT TRIGGER ON `a%`.*`` beside ``GRANT SELECT ON `app`.*`` leaves the account
  with `SELECT` on `app` and no `TRIGGER`. An unescaped `_` is a wildcard, so a grant
  on ``my_app`` ranks below a grant on ``my\_app``.
- **`partial_revokes` changes both of those on MySQL.** With it on, a name in a grant is
  literal, so `%` and `_` match only themselves, and `REVOKE TRIGGER ON app.*` takes a
  global `TRIGGER` away on `app`.
- **A role counts while it is active**, through `SET DEFAULT ROLE` or
  `activate_all_roles_on_login`. Connections do not run `SET ROLE`, so a role that is
  granted and not set holds nothing here.
- **An active role changes which row applies on MySQL.** With a role active, a name
  with no `%` or `_` matches byte for byte, so ``GRANT SELECT ON `qa\bc`.*`` reaches
  `qabc` only without one, and with `partial_revokes` on ``GRANT SELECT ON `X_Y`.*``
  reaches `x_y` only with one. Ptah asks the session's `CURRENT_ROLE()`, which is
  `NONE` while no role is active, and applies the lookup that answer selects: a
  login granted a role it has not made active reads `qabc` through that row.
  Measured on 8.4.13 and 26.10.0.
- **`ALL PRIVILEGES` on the database** shows everything on MariaDB 11.4 and newer. On
  MySQL and on MariaDB 10.11 it lists every routine and shows the body only of the
  account's own, as `EXECUTE`, `ALTER ROUTINE` and `CREATE ROUTINE` on the database do:
  a routine of another definer is refused by name until the account holds the routine
  privilege.
- **A URL that names no database** covers the databases the account can see, and each
  of them is held to this table. A database the account holds nothing on is outside the
  comparison. `schema diff` names this visible-scope limit instead of claiming
  that two servers are fully synced.
  `SHOW DATABASES` lists every database, so an account that holds it has to see them
  all or name the ones it reads with `--schemas`.

### A run that does not depend on a kind

A selector that leaves out a whole kind relieves the read of answering for it, so
the account needs no privilege for it:

| Selector | The account does not need |
| --- | --- |
| `--exclude '*[type=trigger]'` | `TRIGGER` |
| `--exclude '*[type=view]'` | `SHOW VIEW` |
| `--exclude '*[type=function]'` | The routine privilege |
| `--exclude '*[type=constraint]'` | The MariaDB constraint privilege |
| `--exclude '*[type=table]'` | `TRIGGER` and the MariaDB constraint privilege |
| `--include '*[type=table]'` | `SHOW VIEW` and the routine privilege |

MariaDB can hide constraint rows from an account with only `SELECT`. The read
still gets each primary and unique key from its visible index, and each foreign
key's columns and referenced table from `KEY_COLUMN_USAGE`, which MariaDB shows
that account. The selector leaves each key out as it does for an account that
sees the row, so both accounts plan the same. The index the server built for a
foreign key leaves the comparison with its key, and a plan that drops an index
the author declared under the key adds one for the key in the same statement,
so no plan drops an index the server refuses to drop while the key stands.

A selector that names objects does not count, because a read that cannot see a
trigger cannot say what it is called: `--exclude 'audit_*[type=trigger]'` still needs
`TRIGGER`. Neither does `--exclude '*[type=foreign_key]'` or `--exclude '*[type=check]'`,
since the catalog view that hides a foreign key or a CHECK constraint from a MariaDB
account hides a primary key with it.

`diff.skip` relieves nothing. It leaves destructive changes out of a plan, and the
comparison still reads the kind to find what to add.

`schema apply` refuses a selector that matched nothing, and an account that cannot
see a trigger matches none with `--exclude '*[type=trigger]'`. Set
`PTAH_ATLAS_ALLOW_UNMATCHED_EXCLUDE=1` to run it.

### A dev database

A dev or shadow database holds what the same run created there, and the account that
created a trigger or a routine is shown it. A read of one needs a privilege that
lists the columns and nothing else from the table above, on top of what
[emptying a dev database](#dev-database-cleanup-privileges) takes. A view or routine
that came back without a body is still refused, because it has another definer.

A read through a URL that names one database names its views, routines,
triggers and, on MariaDB, sequences without that database, as it names its
tables. The server stores a view body with each relation of the view's own
database qualified by that database, and the read takes the qualifier off; a
relation of another database keeps its name. So the rollback
`ptah migrations down --plan` derives from a shadow database, the checkpoint
`ptah migrations checkpoint` writes from one, and the migration
`ptah migrations generate --replay` writes from a dev database name neither
database and run in the database they are applied to. An event is not among
them: Ptah does not model [events](#events), so a derived rollback leaves one as
it is and names it on standard error.

```sql
CREATE FUNCTION `f_double`(x int) RETURNS int DETERMINISTIC SQL SECURITY DEFINER RETURN x * 2
CREATE SQL SECURITY DEFINER VIEW `v` AS
select `t`.`id` AS `id`,`f_double`(`t`.`n`) AS `d` from `t`
```

MariaDB stores a column default that reads a sequence with the database, as
``nextval(`app`.`s`)`` for `DEFAULT NEXTVAL(s)`, and the read takes the
database off there too: the rollback creates the table drawing from the
sequence of the database it runs in, and `ptah schema apply` of
`DEFAULT NEXTVAL(s)` finds nothing to change on the next run. A default that
reads another database's sequence keeps that database. A declared default
compares by the sequence it reads, so `NEXTVAL(app.s)` and
``NEXTVAL(`app`.`s`)`` are the stored reference too, through a URL that names
the database and through one that names none.

Through a URL that names no database, the statements run with no database
selected, and the server resolves a default's sequence and a view's tables
when it creates them. So the plan writes the table's database in front of a
sequence the default reads by a bare name, and the view's database in front of
each table a view body reads by a bare name:
`DEFAULT NEXTVAL(s)` on `app.t` is written ``NEXTVAL(`app`.s)``, and
`SELECT id FROM t` in `app.v` is written ``SELECT id FROM `app`.t``.

A call by a bare name to a function the schema declares in the view's
database gets that database too, so `SELECT f(1)` in `app.v` is written
``SELECT `app`.f(1)``. Nothing else in the text tells a stored function from a
built-in one, so a function the schema does not declare keeps its bare call,
and such a view fails to apply there with Error 1046 on MySQL and Error 1305
on MariaDB. A function named like a built-in one, such as `abs`, keeps its
bare call too: the server sends a bare call to the built-in, and creating the
function raises Note 1585 to say so.

A database on the target's server that has the shadow or the dev database's
name is left alone. A read through a URL that names no database describes the
whole server and names the database of each object, since there the name is
what tells the objects of one database from another's.

`ptah schema inspect` through a URL that names one database writes view bodies
without that database too. A comparison takes the view's own database off the
declared body and off the body it reads, with the same recognition of a
qualifier, whether the URL names one database or none. So a declaration that
names the view's own database, as an inspection of the whole server writes it,
plans no change. On a server started with `lower_case_table_names` 1 or 2 the
qualifier matches in any case, as the server matches it, so `APP.t` in a
declared view of `app` is that view's own table. With
`lower_case_table_names=0`, `APP` is another database. A body that names
another database is another query.

`schema diff` compares a migration directory's views with views in the target
database even when the dev and target databases have different names. A view
whose body is the same reports no change; a changed body still produces a plan.

The server stores a join in a spelling of its own. MySQL stores
`FROM t INNER JOIN u AS a ON a.id = t.id` as
``from (`t` join `u` `a` on((`a`.`id` = `t`.`id`)))``, and MariaDB writes
one pair of parentheses after `on`. A comparison reads the two spellings
alike: the parentheses that open a `FROM` clause of joins, the parentheses
around a whole `ON` condition, `AS` before a table alias, and `INNER`,
`CROSS` and `OUTER` in a join keyword. A declared join of the same query
plans nothing.

The server also rewrites three join shapes, and a comparison reads each the
way the server stores it:

- `t RIGHT JOIN u ON c` is stored as `u left join t on c`. Everything the
  right join takes on its left moves to its right, in parentheses where it
  holds a join.
- `t JOIN u USING (id, a)` is stored as
  `t join u on t.id = u.id and t.a = u.a`, with each column qualified by its
  table's alias, or by its table where it has no alias. A column of the list
  that the query names without a table is stored as the left table's column,
  or the right table's in a `RIGHT JOIN`, so `SELECT id FROM t LEFT JOIN u
  USING (id)` is `select t.id`. The table stays part of the comparison: under
  a `LEFT JOIN`, `u.id` is NULL where `u` has no row, so a stored
  `select u.id` over the same join is another query and the view is
  replaced. In a `RIGHT JOIN`, MySQL writes the right table's column first,
  `u.id = t.id`, and MariaDB the left table's. An equality of two columns
  that is a join's `ON` condition, or one `AND`-joined part of it, reads the
  same either way round, and is compared so. A comparison in the select list
  or a `WHERE` clause is compared as written.
- `FROM t, u` is stored as `from t join u`. A comma binds looser than
  `JOIN`, so `FROM t, u JOIN w ON c` is `from t join (u join w on c)`.

A `USING` list after another join is stored the same way, with the column of
the one table on the left that gives it: the table that alone holds it, or the
table an earlier `USING` list takes it from, the left one, or the right one of
a `RIGHT JOIN`. So `t JOIN u USING (id) JOIN w USING (id)` is stored with
`t.id = w.id`, and `t JOIN u USING (a) JOIN w USING (b)`, where only `u`
holds `b`, with `u.b = w.b`. A column of the list that the query names
without a table is the column the last list gives: in
`SELECT id FROM t JOIN u USING (id) RIGHT JOIN w USING (id)` it is `w.id`.
The view body does not say which table holds a column, so a comparison reads
it from the tables the schema declares.

Both servers store every column of a view body with its table, and a
comparison keeps a table the declaration writes in front of a column. Where
the declaration writes a column with its table in one place and without it in
another, as a common table expression or a subquery beside the outer query
does, a comparison writes each column without a table with the declared table
that holds it, read the way the server reads it: a table of the column's own
query block, or failing that of the block around it.

A table of a query block around the column's own is kept wherever the server
stores it, as a correlated subquery that reads the outer row does. The server
reads a column without a table from the subquery's own tables first, so
`SELECT (SELECT COUNT(*) FROM u WHERE u.k = b) FROM t` is stored with
`u.k = u.b` where `u` holds `b`, and `u.k = t.b` is another query. A view
whose subquery's table gains a column of the name it reads without a table is
replaced too: the server bound the column to the outer table when it created
the view, and the same declaration created again reads the subquery's own
column.

A name the select list gives an expression is read before a column in some
places: as a whole `ORDER BY` item, anywhere in `HAVING` outside an
aggregate, and on MariaDB as a whole item of a window's `ORDER BY`. MySQL
reads the column in a window's `ORDER BY`. Both servers store an `ORDER BY`
item that names an expression as the expression, so
`SELECT a AS k FROM t ORDER BY k` is stored with `order by t.a`, and a
comparison reads the two alike. A table in front of a column in those places
is part of the query: `ORDER BY t.k` beside `a AS k` orders by the column `k`,
and `ORDER BY k` orders by `a`, so the two compare as different views.

The server stores some expressions in a spelling of its own too, and a
comparison reads each the way the server stores it:

- MySQL stores `DATE(d)` as `cast(d as date)`, `WHERE active` as
  `WHERE 0 <> active` and `LIMIT 5 OFFSET 2` as `LIMIT 2,5`.
  It writes the default separator and sort direction for `GROUP_CONCAT`.
  The comparison keeps changes to a separator, a literal or the grouping
  of an expression.
- Ptah reads `COUNT(*) c` and `id x` as aliases. It compares a star over
  another declared view by column order when it can read every output name.
- MySQL writes a minus before a number or a column with the operand in
  parentheses, `ABS(-3)` as `abs(-(3))`. MariaDB writes `abs(-3)`.
- Both servers store `COUNT(*)` as `count(0)`, `SUBSTRING(s FROM 2)` and
  `MID(s, 2, 3)` as `substr`, `POSITION('a' IN s)` as `locate('a',s)`, and
  `CAST(d AS CHAR)` with the character set of the session that creates the
  view named: `cast(d as char charset utf8mb4)` on a session in `utf8mb4`,
  `charset latin1` on one in `latin1`. Under a binary collation, such as
  `utf8mb4_bin`, MariaDB adds `binary` after the character set; MySQL does
  not. A comparison reads the character set and the collation of the
  connection that applies the plan, and reads what that session would store
  as `CAST(d AS CHAR)`. A Ptah connection is in `utf8mb4` unless its URL
  names another character set or collation, such as `charset=latin1`. A view
  stored with another character set is another query, so a view a `utf8mb4`
  session created is replaced when a `latin1` session applies the file.
- Spaces around binary operators make no difference to a view comparison.
  `a=1` and `a = 1` compare alike. Spaces inside a string literal count.
- A bare `date`, `year` or `day` names a column when a single table in the
  query provides it. A unit in `INTERVAL 1 DAY` or `EXTRACT(YEAR FROM d)`
  keeps its meaning.
- MySQL puts each condition, and each select-list expression that holds an
  operator, in parentheses: `WHERE a > 1 AND id < 5` is stored as
  `where ((a > 1) and (id < 5))`. A group of an `OR` under an `AND` changes
  the query and is compared as written.
- A derived table with a column list, `FROM (SELECT 4) AS d (c)`, is stored
  with a name for each column of its query, ``(select 4 AS `4`) `d` (`c`)``.
  The list renames the columns, so those names are not compared, unless the
  query reads one itself, as an `ORDER BY k` inside it does. Only a name
  written after `AS` is left out: without `AS`, the last name of an
  expression cannot be told apart from an operand, as the `1` of `a + 1`.
- MariaDB writes a named window where `OVER` reads it and leaves the
  `WINDOW` clause out, while MySQL keeps the clause. A comparison reads both
  with the window written where `OVER` reads it.

These declarations still compare as another body, so the view is replaced on
every apply:

- A `USING` list after another join, or a column written without its table
  next to one written with it, where a table the view reads is not declared
  in the schema, two declared databases hold a table of its name, or the
  column belongs to a common table expression or to a derived table without a
  column list. Then the comparison cannot say which table holds the column.
- A star over another view when the comparison cannot determine its output
  names, for example when that view selects an expression without an alias.
- An operand MySQL writes in parentheses outside a condition or a whole
  select-list expression, such as the operands of a `CASE` in
  `sum((case when (a > 1) then (b - x) else 0 end))`, and an `ORDER BY`
  expression, `ORDER BY 1 + id` as `order by (1 + t.id)`.
- A select list that names another expression after a column of the `USING`
  list and reads the name in `GROUP BY`, `HAVING` or `ORDER BY`, as in
  `SELECT u.b AS id FROM t LEFT JOIN u USING (id) GROUP BY id, u.b`. There
  the name may stand for the alias, and the two servers store it differently,
  so the list is not read.

`migrations drift` and `migrations up --check-drift` replay the applied history in a
shadow database and compare it with the target. A view, a routine, or on MariaDB a
sequence that the migrations create there is the target's own object, whatever the
two databases are named, and a changed view body is still reported. So is a grant the
migrations write there: `GRANT SELECT ON t` compares as the target's grant on its own
table, and `GRANT SHOW VIEW ON *` as the target's grant on its own database.
Drift checks distinguish a stored pattern from an escaped grant on the
same database. Replacing `ON *` on `my_app` with ``ON `my\_app`.*`` changes
which databases the privilege covers. The check reports the missing
pattern and the extra literal grant. A shadow name without wildcards
stores both spellings alike, so the check treats a grant on that name
as `ON *` under the target name.

An object a migration creates in another database is compared under
that database's name. A
`schema apply --dev-url` rehearsal writes the target's grants onto the dev database's
objects in the same way.

### View security

A MySQL or MariaDB view runs with its definer's privileges under `SQL SECURITY
DEFINER`, and with its caller's under `SQL SECURITY INVOKER`. Set
`security="INVOKER"` on a `//ptah:schema:view` annotation, or `security:
INVOKER` on a YAML view, to run it with its caller's privileges. A SQL schema
file can declare `CREATE [OR REPLACE] SQL SECURITY DEFINER VIEW` or `CREATE [OR
REPLACE] SQL SECURITY INVOKER VIEW`; reading the file preserves that mode.

The read keeps `information_schema.VIEWS.SECURITY_TYPE`. A declaration that
omits `security` states the server default, `DEFINER`, because a `CREATE OR
REPLACE VIEW` without the clause selects it. A new view declared without
`security` takes `DEFINER`, and so does a view held as `DEFINER`. A plan that
creates a view writes no `DEFINER` clause. A plan that replaces a view held as
`DEFINER` names the view's definer when a database read answers for the plan,
as the definer paragraphs below describe. A plan made from a replay or from
two descriptions names no definer.

When a view holds `SQL SECURITY INVOKER` and the declaration names no mode, the
plan refuses before the server changes, whatever else changes on the view.
Without the clause the view would run with its definer's privileges, not its
caller's, and no statement would fail. A view altered by hand, or a declaration
written before the mode was set, is the usual case:

```text
unsupported feature: view my_docs holds SQL SECURITY INVOKER and the schema does not state it. Without it the view runs with its definer's privileges, not its caller's. Declare SQL SECURITY INVOKER to keep it, or SQL SECURITY DEFINER to change it. A Go annotation states the mode as security="INVOKER", a YAML view as security: INVOKER, and an HCL view as security = INVOKER
```

Declare `INVOKER` to keep the mode: `security="INVOKER"` on the annotation,
`security: INVOKER` in YAML, `CREATE SQL SECURITY INVOKER VIEW` in a SQL file, or
`security = INVOKER` in HCL. The plan then writes the clause with any other
change. Declare `DEFINER` to change it, and the plan runs as usual. Keeping the
mode in silence would ignore an author who removed it on purpose. `schema drift`
plans nothing, so it reports the difference under `views_modified` and does not
refuse, and a rollback migration that restores the earlier mode is not refused
either. Under `--format json`, `schema plan` and `schema apply` report the refusal as
`outcome: refused` with the code `view-security-option`, and `view_options`
names the view with the option `sql_security`. The rule matches the one for
[PostgreSQL view options](../postgresql/#a-security-option-the-declaration-leaves-out).

A `CREATE OR REPLACE VIEW` that names no `DEFINER` makes the account that runs
it the view's definer, whatever the mode. The read keeps
`information_schema.VIEWS.DEFINER` and the connected account,
`CURRENT_USER()` with its host, and compares them as it does for a routine.
When a view runs under `SQL SECURITY DEFINER` before and after the change and
its definer is another account, the plan refuses before the server changes.
The replacement would run the view with the connected account's privileges,
and no statement would fail:

```text
unsupported feature: view my_docs runs with the privileges of its definer owner@% under SQL SECURITY DEFINER, and replacing it as app@% would make app@% its definer. Connect as owner@% to replace it, declare SQL SECURITY INVOKER if it should run with its caller's privileges, or leave the view unchanged
```

A read that did not record the definer or the connected account is refused
too, since nothing says the account stays the same. A view held as `INVOKER`
runs with its caller's privileges until the change, and a view declared
`INVOKER` runs with them after it, so the plan replaces either one and the
connected account becomes the definer. Under `--format json` the refusal is `outcome:
refused` with the code `view-definer`, and `view_definers` names each `view`
with its `definer` and the `account` the plan would make its definer.
`schema drift` reports the difference and does not refuse.

When the definer is the connected account, the replacement names it, so the
view keeps its definer whichever account applies the plan later:

```sql
CREATE OR REPLACE DEFINER=`app`@`%` SQL SECURITY DEFINER VIEW `my_docs` AS ...
```

A rollback migration is checked on the same terms. It names the definer the up
migration's read recorded whenever it writes the view under `DEFINER`, since
that is the view it restores. That includes a view the up migration moves from
`DEFINER` to `INVOKER`: the rollback restores the `DEFINER` view for its
definer, whichever account that is, and an account that cannot name the
definer is refused when the rollback runs.

#### A plan made from a replay

`migrations generate --replay`, `ptah-compat migrate diff` and `ptah-compat
schema diff` with a migration directory as `--from` plan from a dev database
that a replay built. Its account and its definers are the dev server's, so
the plan names no definer and refuses no change of definer. The replayed
state still records each view's mode, so a replacement of a view that runs as
its definer warns on standard error, once per view, and the exit code stays
the same:

```text
warning: view my_docs runs with its definer's privileges under SQL SECURITY DEFINER, and the migration replaces it without a DEFINER clause, so the account that applies the migration becomes its definer. To keep a definer, write DEFINER= into the file, or apply it as that definer
```

The warning is not written into the file or to standard output.

A history that names definers needs a dev account that may name them: on
MySQL `SET_ANY_DEFINER`, with `ALLOW_NONEXISTENT_DEFINER` for an account the
dev server lacks, and on MariaDB `SET USER`. An administrative account holds
them. Without them the replay fails with error 1227.

#### Naming another account as the definer

A statement that writes `DEFINER=` for another account fails with error 1227
unless the account that runs it holds a global privilege. MySQL and MariaDB
run DDL outside a transaction, so a failure in the middle of a run would
leave the statements before it applied. `schema apply`, with a computed plan
or with `--plan`, `ptah-compat schema apply` and `migrations up` and `down`
therefore ask before the first statement, and `--dry-run` refuses what the run
would refuse. They scan the statements, and for `migrations` every pending
file, for a `CREATE` or `ALTER` of a view, routine, trigger, event or MariaDB
package that names another account, and refuse when the connected account
cannot name it.

A plan that also holds a provider-native operation is scanned over its SQL
statements. The statements are read as the strict session reads them,
[below](#a-session-without-a-strict-sql-mode), so a clause inside an executable comment the
connected server runs is part of the statement, such as `/*!50013 DEFINER=...
*/` as `mysqldump` writes it. A statement the scan cannot read, one whose
executable comment it cannot read or a `CREATE` or `ALTER` it cannot follow to
a kind of object, is left out, and the server checks the privilege when the
statement runs. The message names the object, the definer, the account and
the privilege. Grant the privilege, or apply as the definer:

```sql
-- MySQL
GRANT SET_ANY_DEFINER ON *.* TO 'deploy'@'%';
-- MySQL, when the definer account does not exist on the server
GRANT ALLOW_NONEXISTENT_DEFINER ON *.* TO 'deploy'@'%';
-- MySQL 8.0 and 8.1, which have neither of the two
GRANT SET_USER_ID ON *.* TO 'deploy'@'%';
-- MariaDB
GRANT SET USER ON *.* TO 'deploy'@'%';
```

`SUPER` covers both on MySQL. Under `--format json` the refusal is `outcome:
refused` with the code `definer-privilege`, and `definer_privileges` names
each `object` with its `definer`, the `account` and the `privilege`. A
statement that names the connected account or `CURRENT_USER` needs no
privilege, and neither does `CURRENT_ROLE` on MariaDB, where it is the current
role. MySQL reads `CURRENT_ROLE` as the account `CURRENT_ROLE@%`, and the check
treats it as one.

On MySQL, naming a definer that holds `SYSTEM_USER` also requires
`SYSTEM_USER`. Ptah checks the definer's direct grants in `mysql.global_grants`
when the connected account lacks that privilege. The server decides this
part of the check if the table is unreadable, a role supplies the privilege,
or the run creates or renames an account.

The check reads plain `SHOW GRANTS`, which on both servers includes the
privileges of an active role and leaves out a role that is granted but not
active, as the server does. The grants are read on a session of their own,
so a role that a file activates with `SET ROLE` is not counted. This is the one
case where the check refuses a statement the server would accept: an account
that holds the privilege only through such a role is refused, although the
server would accept the statement after the `SET ROLE`.

Where the check cannot decide, it refuses nothing, and the server answers with
error 1227 as it would without the check:

- `SHOW GRANTS` fails;
- on MySQL before 8.0, the account lacks `SUPER`, the only privilege that
  names another account there;
- on MariaDB, the account holds `SUPER` without `SET USER`: MariaDB 10.11
  accepts it, 11.4 and later refuse it;
- on MariaDB, the definer is written without a host, so it may name a role;
- on MySQL, the account holds `SET_ANY_DEFINER` without
  `ALLOW_NONEXISTENT_DEFINER`, and it cannot read `mysql.user` to learn whether
  the definer exists, or the run creates or renames an account, since the
  server is read before the run starts;
- a quoted name holds a backslash, whose meaning depends on `sql_mode`.

The plan records the mode before and after each statement on a view, as the
[`sql_security` effect](../../reference/statement-effects/).

### Roles and grants

A database grant names one literal database. Ptah escapes `_`, `%` and
backslash in that name unless MySQL has `partial_revokes` enabled. A live
plan also spells out the selected database for `ON *` when its name contains
a wildcard. A revoke uses the spelling the server stores, including an
unescaped pattern that can reach other databases. A migration can revoke
that pattern with `ON *` when it represents the selected database.
In a SQL schema file, ``ON `my\_app`.*`` names the literal database `my_app`,
so the grants in `ptah db read` output round-trip without a second escape.
On MySQL 8.0.46 a role with an escaped database grant can read a qualified
table even when
`USE` refuses the database. Qualify the table with its database name.

The grant reader matches an account by both its user name and its host. A
privilege of `reader@localhost` is not a privilege of the MySQL role
`reader@%`, or of the MariaDB role `reader`, whose catalog host is empty.
The role's exact name is kept, including an `@`, apostrophe or backslash.
This applies to database, table and column privileges and grants on database
name patterns.

Database, table and column grants to a login on host `%` are read and compared
too, without declaring or managing the login as a role. A generated migration
adds only the privileges the login lacks, so its down file leaves preexisting
grants and their grant option in place. On MariaDB a bare grantee names a role
when that role exists and the login on `%` otherwise; the login's grants
never count as the role's.
A grant declaration names a bare principal. Grants to accounts on other hosts
remain separate and are not described under that bare name.

A URL that names one database reads the grants on that database and on its
objects, and no others. A declared grant or revoke on another database, such
as `GRANT SELECT ON crm.* TO r` or `REVOKE INSERT ON crm.t FROM r` through a
URL naming `shop`, is refused before anything is planned, and the message
names the database. Without the refusal, the grant is planned again on every
run, and the revoke reads as satisfied whether or not `r` holds the
privilege. Declare such grants through a URL that names no database, with
`--schemas` selecting both databases: that read reads the grants on each.

A login's grant is removed only by a `REVOKE` the schema writes. No description
declares a login, so `ptah db read`, `ptah migrations checkpoint` and
`ptah-compat schema inspect` print no grant to one, and a comparison of two
databases plans no `REVOKE` from a login whose grants the other database lacks.
Each of the three prints a note on stderr that counts the grants to logins it
leaves out and names the logins.

A table revoke is still checked against a login's grants. The read reads a
login on `%` the way it reads a role: its grants on the database, its global
grants such as `SELECT ON *.*`, its grants on a database name pattern such as
``SELECT ON `rv%`.*``, and its partial revokes. Where one of them keeps the
privilege on the table, a revoke from the login, or from a role that holds the
login, is refused and names that grant. Measured on 8.4.13 and 26.10.0 and
MariaDB 11.8.9 and 12.3.3, the revoke otherwise takes only the grant on the
table, and the login keeps reading it.

The role reader applies the same rule to roles and memberships. A role is the
account `CREATE ROLE` makes: on MySQL an account on host `%` that cannot log
in, and on MariaDB an account marked as a role, which has no host. A MySQL
account on another host, such as `reader@localhost`, is not the role `reader`
even when it cannot log in, and the reader does not describe it as a role. A
MySQL role on another host is left out the same way, and `ptah schema inspect`
says so: the document's header carries
`ptah:not-described role reason=unsupported provenance=observed "reader@localhost"`,
in the HCL and the SQL format alike. A plan from that document neither creates
nor drops the role.

Each end of a membership is named the way ``GRANT `r` TO `name` `` names it:
the user alone for an account on host `%`, and `user@host` for any other host.
On MariaDB that statement grants to a role of that name where one exists, so a
login on `%` that shares a role's name reads as `name@%`.

MySQL lets a statement grant any account as a role, such as
`CREATE USER legacy ACCOUNT LOCK` followed by `GRANT legacy TO lr`. A session
with `lr` active holds what `legacy` holds, measured on 26.10.0. A login on `%`
is read as a role is, so `ptah schema security` measures `lr` through what
`legacy` holds, and a revoke from `lr` is checked against `legacy`'s grants.
The read reads none of the privileges of an account on another host, such as
a MySQL role `reader@localhost` or the login `'legacy'@'localhost'`.

Where a role or a login on `%` holds an account on another host:

- `ptah db read` prints a note naming the account, the roles and logins that
  hold it and why its privileges are not read in full.
- `ptah schema security` skips the reach rules for `lr` and for every role that
  holds `lr`, with the same reason, and measures the other roles.
- A declared revoke on a table from `lr`, or from a role that holds `lr`, is
  refused, since the account may hold the privilege. Measured on 8.4.13 and
  26.10.0, the revoke otherwise succeeds and a member of `lr` still reads the
  table. A membership the plan removes does not count. A revoke from a login
  on `%` that holds such an account is refused the same way: measured on
  26.10.0, the login `lgy` holding `'rh3'@'localhost'`, which holds
  `SELECT ON *.*`, still reads `t1` after `REVOKE SELECT ON t1 FROM lgy`.
- A revoke from the account itself, such as
  ``REVOKE SELECT ON t1 FROM `rh2@localhost` ``, is refused too. The read does
  not read the account's grants, so a plan finds nothing to revoke, and the
  account keeps the privilege.
- The refusal does not depend on what the account holds, because the read
  cannot tell. A role that holds an account on another host holding no
  privilege has its revoke refused too, though the revoke would take the
  privilege: measured on 26.10.0, after such a revoke from `lr7`, which holds
  `rh2@localhost`, a member of `lr7` is refused the table with Error 1142. End
  the membership, or leave the revoke out.

Two accounts can read as one name: the role `'nm@localhost'@'%'` and the login
`'nm'@'localhost'` are both `nm@localhost`. The read leaves that name out, its
grants and its role with it, and reads everything else, so `ptah db read`,
`ptah schema security` and a plan that names other roles succeed. A schema that
names it, as a role, a grantee, a revoke's role or a `member_of` entry, is
refused before anything is compared, since a plan cannot say which account it
changes. Rename one of the two accounts. A role that holds the name is skipped
by the reach rules as above, `ptah db read` names it in a note, and a declared
revoke on a table from such a role is refused.

On MariaDB, `PUBLIC` is the grantee every account holds, and a role granted to
it is held by every account too. A grant to `PUBLIC` leaves a `PUBLIC` row in
the account tables, and the row stays after the grant is revoked. Ptah never
reads that row as a role, since `CREATE ROLE PUBLIC` is refused with ERROR
1959, so `ptah db read` and `ptah migrations checkpoint` print the grants to
`PUBLIC` and no `CREATE ROLE` for it.

On MySQL, a role named in `mandatory_roles` is granted to every account, and
every account may make it active with `SET ROLE`. The read takes the names from
`@@GLOBAL.mandatory_roles` and records each role as held by `PUBLIC`, so
`ptah schema security` counts its access for every account and every role.
`ptah db read` prints the role and its grants, and no membership for it: the
server refuses to grant a mandatory role to another role (ERROR 4027) or to
revoke it (ERROR 3628).

The read works when the connection sets
`default_collation_for_utf8mb4=utf8mb4_general_ci`, and follows the
account-list grammar of the server it reads: from MySQL 9.7 a comma or
whitespace between double quotes is part of the name, and before it is not.
Measured on 26.10.0 and 8.4.13, `"r,x"` makes the role `'r,x'@'%'` active on the
first and no role on the second. User names stay distinct by case, a login
named in the setting is recorded as a mandatory account too, and a name no
account has is not recorded.

Use the stored account's host spelling in `mandatory_roles`. A name counts only
where its host matches the account's byte for byte: `` `mloc`@LOCALHOST `` makes
a role active that holds nothing, not the privileges of `'mloc'@'localhost'`,
and where two spellings differ only in case the server keeps the first, so the
read leaves such a name out. Where the setting or an account in it cannot be
read, or the server's version does not say which grammar it applies, every
role may hold roles the read does not state. The reach rules then skip every
role, `ptah db read` prints a note with the cause, and every declared revoke on
a table is refused.

A MySQL role may be named `PUBLIC`. It is a role like any other there, held
only by the accounts it is granted to, so a grant to it counts for those alone,
and the reach rules and `PRV03` do not read it as every account. Beside a
mandatory role, the read records no membership of `PUBLIC` in it, because the
name is the role's. The read names the mandatory roles apart from the
memberships instead, and `ptah db read` prints a note naming them. The reach
rules skip every role.

A declared revoke on a table then counts each mandatory role as held by every
account. It is refused where a mandatory role's grant covers the table, or
where a mandatory role holds an account the read does not read in full, and
planned otherwise. Measured on 8.4.13 and 26.10.0, with the mandatory role
holding `SELECT` on the table's database, such a revoke otherwise succeeds and
a session that runs `SET ROLE ALL` still reads the table. With the mandatory
role holding `SELECT` on another database alone, the revoke is applied and the
session is refused the table.

MySQL has no grantee every account holds. `PUBLIC` in a `GRANT` names a role of
that name, and the server answers a grant to it with ERROR 1410 where no such
role exists, after the statements before it ran. So Ptah refuses a declared
grant to `PUBLIC` on MySQL before it changes anything, unless the schema
declares `CREATE ROLE PUBLIC` or the server holds a role of that name. The name
is compared in capitals, as the server compares role names by case: a role
named `public` does not receive a grant to `PUBLIC`. Measured on 8.4.13 and
26.10.0.

A grantee keeps the case it was written in on MySQL, with or without
backticks, so `GRANT SELECT ON t1 TO public` grants to the role `public`, as
the server does. MariaDB reads `public` unquoted in any case as its `PUBLIC`.

A schema file may write a grantee as an account on host `%`, the form
`SHOW GRANTS` and `mysqldump` write: `'r'@'%'`, `` `r`@`%` ``, `"r"@"%"` and
`r@'%'` each name `r`, as `TO r` does. An account on another host, such as
`'r'@'localhost'`, is refused, since a declaration names a principal by its
name alone.

Each role is read with the grants it holds itself, the ones `SHOW GRANTS FOR`
lists under its name, and not with what it holds through the roles granted to
it. On MariaDB the privilege views of `information_schema` list both under the
member, so Ptah reads the grants on databases, tables and columns from
`mysql.db`, `mysql.tables_priv` and `mysql.columns_priv` there. A grant the
schema declares for a role that holds it only through another role is then
planned, and a `REVOKE` of one is refused, since the server would refuse it
with ERROR 1141 or ERROR 1147. MySQL's views list a role's own grants, and
Ptah reads them there.

MySQL role and grantee names with leading or trailing white space are refused
before a schema is compared or rendered. MySQL normalizes this white space in
principal references, so use the unpadded name stored by the server. The same
check applies to SQL, YAML and a schema assembled in Go, including `REVOKE`.
MariaDB keeps leading white space and trailing tabs distinct: `` ` reader` ``
and `` `reader` `` name different roles, and grants, revokes and `ptah db read`
preserve that space. Trailing ASCII spaces are refused on MariaDB too, because
`CREATE ROLE` removes them; use the name stored without trailing spaces.

Reading roles and the grants on them needs `SELECT` on the `mysql` database, which
ordinary schema work does not. An account without it records them as not described
and is not refused. A comparison cannot infer that an unread role or grant is absent.
When a SQL diff finds no changes in the readable objects, it names roles and
grants as a comparison limit instead of claiming the schemas are fully synced.
Native `schema diff --format json` includes these limits in `comparison_limits`.
An account that compares grants needs `SELECT` on `mysql.*`. Separate `SELECT`
grants on `mysql.user`, `mysql.db`, `mysql.tables_priv` and `mysql.columns_priv`
do not suffice: on MySQL the `information_schema` privilege views still hide
other grantees, and Ptah asks for the same grant on MariaDB. Ptah checks the
connecting account's grants before treating the read as complete, for a
database URL and for a URL naming no database.

When the grant read is incomplete, a declared `REVOKE` remains in the plan,
including a revoke on an existing table. The server then decides whether it
can remove that privilege. For example, a table revoke of access a database
grant gives is refused by MySQL or MariaDB with ERROR 1147; the plan does not
claim the role has lost access.

A privilege named in more than one word, such as `SHOW VIEW`, `LOCK TABLES` or
`CREATE TEMPORARY TABLES`, and `DELETE HISTORY` on MariaDB, is read from a SQL
schema file as one privilege. A grant on a database is written the way the
server writes it, ``GRANT LOCK TABLES ON `app`.* TO `r` ``. So what `ptah db
read` writes for them reads back, and a plan against the database it came from
is empty. A global grant, `ON *.*`, is refused in a schema file, which
describes one database. Measured on MySQL 8.4.13 and MariaDB 11.8.

A grant on the database itself, `GRANT INSERT ON * TO r`, names the database
the session selected, whatever its name, and the server answers it with ERROR
1046 where none is selected. The read reports it as a grant on that database by
name, so a schema that declares `ON *`, or `on_database` in an annotation, is
synced with a database holding ``GRANT INSERT ON `app`.* `` when the connection
selected `app`. For names without wildcards, a migration planned against a dev
database and a checkpoint write such a grant as `ON *`, and a grant on a table
or a routine of the database by its name alone. The file grants privileges on the
database where it runs. Measured on MySQL 8.4.13 and 26.10.0 and MariaDB 11.8.9 and 12.3.3.
`migrations plan` prints such grants the same way, since it shows the SQL
`migrations generate` writes; measured on MySQL 26.10.

A grant may name columns of a table or a view, as in
``GRANT SELECT (id, name) ON t1 TO `reader` ``. The server holds it as a
privilege on each column and on nothing else: the role cannot read a column the
grant leaves out. A read takes column privileges from
`information_schema.COLUMN_PRIVILEGES`, and a plan grants and revokes them one
column at a time. `SELECT`, `INSERT`, `UPDATE` and `REFERENCES` take a column
list; any other privilege with one is refused by name before anything runs,
because the server answers it with a syntax error.

A declared `GRANT ALL ON t1` is held once the role holds every privilege the
server's `ALL` grants on a table: `ALTER`, `CREATE`, `CREATE VIEW`, `DELETE`,
`DROP`, `INDEX`, `INSERT`, `REFERENCES`, `SELECT`, `SHOW VIEW`, `TRIGGER` and
`UPDATE`, and `DELETE HISTORY` on MariaDB. `ALL` on a database adds `ALTER
ROUTINE`, `CREATE ROUTINE`, `CREATE TEMPORARY TABLES`, `EVENT`, `EXECUTE` and
`LOCK TABLES`. MariaDB 11.4 and later also grant `SHOW CREATE ROUTINE` there,
which a role is not required to hold, since 10.11 has none. A role the schema
creates keeps every one of them. Measured on MySQL 8.0, 8.4, 9.7 and 26.10 and
on MariaDB 10.11, 11.4, 11.8 and 12.3.

A declared `REVOKE ALL ON t1` takes every privilege the role holds on `t1` and
on its columns, whatever the server calls it: `ALTER`, `CREATE`, `DROP`,
`INDEX`, `CREATE VIEW` and `SHOW VIEW`, and `DELETE HISTORY` on MariaDB, as well
as the privileges PostgreSQL also has. A grant after the revoke in the file is
what the role keeps, and it keeps the grant option only where that grant says
`WITH GRANT OPTION`.

On MySQL and MariaDB a revoke reaches past the row it names. `REVOKE SELECT ON
t1` takes every column `SELECT` the role holds on `t1`, and `REVOKE GRANT OPTION
ON t1` takes the grant option of every privilege the role holds on `t1`,
columns included. So a plan grants a kept column privilege again right after
the revoke on its table that takes it, plans no revoke of a column privilege
that a revoke on its table already takes, since the server refuses a revoke of
a privilege nothing holds, and takes away the grant option a revoked privilege
leaves behind where the role keeps no privilege with it.

A `REVOKE GRANT OPTION FOR SELECT ON t1` in a SQL schema file takes the option
from a role the schema does not create too, and on these servers that is the
option of every privilege the role holds on `t1`. Where the role holds another
privilege on `t1` with the option, or a privilege on one of its columns, and
the schema takes the option for that one as well, the plan takes it in one
`REVOKE GRANT OPTION ON t1`. Where the schema keeps it grantable, the plan is
refused and names it, as in ``cannot revoke the grant option for SELECT on
app.t1 from "r": the server keeps the grant option at the whole object, not at
one privilege, so the revoke also takes it from INSERT, which the schema keeps
grantable``. Measured on MySQL 8.4.13 and MariaDB 11.8.

A SQL schema file may write the revoke in MySQL's own spelling,
`REVOKE GRANT OPTION ON t1 FROM r`, which names `GRANT OPTION` as a privilege.
It is read as `REVOKE GRANT OPTION FOR` each privilege the file grants `r` on
`t1`, so the privileges stay held and lose the option. With no such grant in
the file, it is refused and asks for the `GRANT` it would take the option
from. `GRANT OPTION` written in one list with other privileges, as in
`REVOKE SELECT, GRANT OPTION ON t1 FROM r`, is refused: write the option's
revoke as a statement of its own.

`ptah schema render` also writes one option revoke per grantee and object,
after every declared grant. Privileges on a table and its columns share that
revoke. This order leaves the base privileges in place, avoids a second
option revoke that MySQL refuses with ERROR 1147, and prevents a later plain
grant from making the option grantable again. The render does not inspect
existing grants; use `schema apply` when a comparison must check which
privileges an object-wide revoke reaches.

The server keeps a table or column privilege after `DROP TABLE` and `DROP
COLUMN`, and the privilege applies again to a table or column created under
the same name. So a plan runs every revoke first, before it creates a table or
adds a column; `REVOKE` on a name nothing holds succeeds. A revoke placed after
them leaves the role the new object while the statements before it run, and
for good when one of them fails.

A `REVOKE` on a table takes only a privilege granted on that table, and the
server refuses a revoke of a privilege the role does not hold there with ERROR
1147. A declared revoke on a table the plan creates therefore has a statement
only where the read reports a privilege under the table's name, which a
dropped table of that name leaves behind.

A grant on the table's database (``GRANT SELECT ON d2.* TO `r` ``), on a
database name pattern that matches it (``GRANT SELECT ON `d%`.* TO `r` ``), on
every database (`ON *.*`), or on MariaDB to `PUBLIC`, gives the role the
privilege on the table as well, and a revoke on the table cannot take it away.
The server answers that revoke with ERROR 1147, and a plan that left it out
would read as synced while a member of the role keeps reading the table. So
Ptah refuses a declared revoke on a table, existing or created, that such a
grant keeps, and names the grant: revoke it where it was granted, or grant the
privilege on each table that needs it. Measured on 8.4.13, 10.11.19 and 11.8.9.

With `partial_revokes` on, `REVOKE SELECT ON d2.* FROM r` from a role holding
`SELECT ON *.*` keeps the global grant and takes the privilege away on `d2`
alone. MySQL records the revoke in `mysql.user`, where Ptah reads it, so the
grant on every database keeps nothing on a table of `d2`: a revoke on such a
table is planned, and the reach does not count `d2`. Measured on 8.4.13 and
26.10.0: a session with `r` active, or with a member of `r` active, is refused
every table of `d2` and reads every other database. A partial revoke takes the
privilege from the role's own grant alone, so a session with another role
active that holds `SELECT ON *.*` still reads `d2`.

The role also keeps what a role it is a member of holds, at any depth, and what
`PUBLIC` or a role granted to `PUBLIC` holds, which on MySQL includes the roles
in `mandatory_roles`. So the refusal counts those grants too, a grant on the
table itself among them, and names the role that holds the grant. On MySQL a
role named `PUBLIC` passes its grants only to the roles it is granted to.
Measured on 8.4.13: with `parent` holding ``SELECT ON `gc%`.*`` and granted to
`member`, `REVOKE SELECT ON gcdb.t1 FROM member` succeeds and a session with
`member` active still reads `t1`.

The memberships that count are the ones the server holds once the plan has
run. On MySQL, which plans memberships, a membership the schema declares counts
before the server holds it, and one the plan removes counts for nothing: the
plan revokes the privilege on the table first and the membership after it, and
a session with the member active is then refused the table, measured on
26.10.0. MariaDB plans no membership, so there every membership the server
holds counts.

[`ptah schema security`](../../schema/security/#measure-how-much-of-the-database-a-role-reaches)
counts these grants toward a role's reach, and the finding names a pattern
grant. The server applies one database-level row of all those that reach the
database, so the reach counts only that row: a role holding
``SELECT ON `d%`.*`` and `INSERT ON d2.*` writes the tables of `d2` and reads
none of them. The refusal above counts every row that reaches the table's
database, a shadowed one included, because a shadowed pattern's privilege
applies again once the row that shadows it is gone.

A pattern matches a database name as the server's privilege check reads it,
which is not how SQL `LIKE` reads it. `%` is any run of bytes and `_` is one
byte, so `` `nx__d` `` reaches `nxéd`, where `é` is two bytes. A backslash takes
the next character literally under every `sql_mode`, `NO_BACKSLASH_ESCAPES`
included, so `` `ab\_c` `` reaches `ab_c` and no other database. A backslash
that ends a pattern is the character itself, so `` `ab%\` `` reaches `abx\`.
Measured on 8.4.13 and 11.8.9.

On MySQL, a role's grant on a name with no `%` or `_` compares the name byte
for byte, backslashes included, so through a role `` `a\bc` `` reaches no
database `abc`. Ptah reads that backslash as an escape, as MySQL does for a
user's own grant and MariaDB does for both, and refuses a revoke the server
would carry out. Measured on 8.4.13 and 11.8.9.

Case counts on a server with `lower_case_table_names=0` and does not on one
that folds names, so a grant on `` `D%` `` reaches no table of `d1` there.
MySQL with `partial_revokes` on reads `%` and `_` as the characters themselves,
so a pattern grant reaches no other database. Through a role, a name holding
them still reaches the database it names in another case, where
`lower_case_table_names` is `0`: ``SELECT ON `X_Y`.*`` reaches `x_y` and not
`xay`, while ``SELECT ON `XY`.*`` reaches no `xy`, and an account holding the
row itself reads neither. Ptah counts such a row and refuses a revoke on a table
it keeps. Measured on 8.4.13 and 26.10.0. Where
several database rows match, the server applies one of them, but a shadowed
pattern's privilege applies again once the row that shadows it is gone. So Ptah
counts every row that matches, and refuses a revoke on a table such a pattern
keeps. Measured on 8.4.13 and 11.8.9.

A database grant the schema declares under `grants:` with `on_schema` keeps
the privilege too, before the server holds it, because the plan grants it.
Where the role holds a database grant the schema also declares, the refusal
does not advise revoking it, because the plan would grant it again. A grant on
another database keeps nothing on the table: a table named without its
database is in the database the connection selected. On a server that keeps
names apart by case, a database whose name differs only in case still counts,
so such a revoke is refused. Measured on 8.4.13, 26.10.0, 10.11.19, 11.8.9 and
12.3.3.

A database grant the plan removes keeps nothing: one the schema revokes under
`revokes:` with `on_schema`, and an undeclared one held by a role the schema
declares. A revoke of `ALL` on a table names what `ALL` grants on a table, so a
database grant of a privilege no table carries, such as `EXECUTE` or
`LOCK TABLES`, keeps nothing it names. Measured on 8.4.13, 26.10.0, 10.11.19,
11.8.9 and 12.3.3.

A kept column privilege that a revoke on its table takes comes back right
after the revokes where its column exists, and after the `CREATE TABLE`,
`CREATE VIEW`, `CREATE OR REPLACE VIEW` or `ADD COLUMN` that brings the column
back where it does not: the server refuses a grant on a missing column with
ERROR 1054 and on a missing table or view with ERROR 1146. Until that statement
runs, the role holds nothing there. An apply that completes leaves the role
with what the declaration states, and the next plan is empty.

On MariaDB the column of a column privilege is compared without regard to
case, as the server compares column names. A declaration that spells `name`
where the database holds a privilege on `Name` matches it, and a privilege the
plan adds on that column names it `Name`. MariaDB 11.8.9 and 12.3.3 serve
either spelling to a user holding the role.

On MySQL the column of a column privilege is compared by its spelling. A
column privilege a role gives serves only a statement that spells the column
as the grant does: measured on MySQL 8.4.13 and 26.10.0, with `SELECT (Name)`
granted to the role, a user holding it runs `SELECT Name` and is refused
`SELECT name` with ERROR 1143. So a declaration of `SELECT (name)` does not
match a held privilege on `Name`: the plan revokes the privilege on `Name`
first, then grants the one on `name`, as the declaration spells it. The grant
runs right after the revokes where the column exists, and after the statement
that adds the column where it does not. A statement that fails later in the
plan leaves the role with the column under the declared spelling.

This holds for a role the schema does not create too. A declared grant of
`SELECT (name)` replaces a held `SELECT (Name)`, and a declared
`REVOKE SELECT (name)` takes the privilege under every spelling the server
accepts for the column. A privilege the declaration says nothing about stays.
So where such a role keeps `UPDATE (Name)`, a plan that grants it
`SELECT (name)` would leave the column under two spellings, and it is refused
before it runs. Declare the role's privileges on the column under one
spelling, or revoke them as the catalog spells them: `REVOKE UPDATE (Name)`
beside `GRANT SELECT (name)` names no privilege twice.

The server keeps a column privilege in memory under one name and in
`mysql.columns_priv` under each spelling, so a grant under one spelling and a
revoke under the other leave the two disagreeing: measured on MySQL 8.4.13 and
26.10.0 and MariaDB 11.8.9 and 12.3.3, a user holding the role reads a column
the plan revoked and cannot update one it granted. So these are refused before
anything runs:

- a declaration that grants one column of a table under two spellings to one
  role;
- a `REVOKE` that takes back, under another spelling, a privilege a grant gives
  on the column: `GRANT SELECT (Name)` beside `REVOKE SELECT (name)` asks for
  one privilege both held and absent;
- a plan that changes a role's privileges on a table where the database holds
  one of its columns under two spellings. Revoke the privileges under both
  spellings by hand, then plan again.

A revoke of another privilege on the column, and two revokes, are accepted
under any spelling, because a revoke takes the privilege under every spelling.

A privilege on a function or procedure names the routine by its kind and its
name alone: ``GRANT EXECUTE ON FUNCTION `f1` TO `r` `` or
``GRANT EXECUTE, ALTER ROUTINE ON PROCEDURE `p1` TO `r` ``. The read takes a
role's grants on the routines of the database from `mysql.procs_priv`, on the
routine as the database spells it, since a routine name compares without case,
and the comparison grants and revokes them as it does a table's. `ALL` on a
routine is `EXECUTE` and `ALTER ROUTINE`. A function and a procedure of one name
are two routines, and a grant on one is not a grant on the other. These are
refused before anything runs, each with the spelling to use:

- `ON ROUTINE`, and an argument list after the routine's name, which the server
  answers with a syntax error;
- a privilege other than `EXECUTE` and `ALTER ROUTINE` on a routine, which MySQL
  answers with ERROR 1144. MariaDB accepts `SHOW CREATE ROUTINE` there and does
  not record it in `mysql.procs_priv`, so a read could not see it;
- `EXECUTE` or `ALTER ROUTINE` on a target named without `FUNCTION` or
  `PROCEDURE`, as in `GRANT EXECUTE ON rt TO r`: the server reads such a target
  as a table and answers with ERROR 1144 after the statements before it ran.

Measured on MySQL 8.4.13 and 26.10.0 and MariaDB 11.8.9 and 12.3.3.

A `REVOKE` on a function or a procedure takes only a privilege granted on that
routine, as one on a table does, and the server answers a revoke of a
privilege the role does not hold there with ERROR 1403. A declared revoke on a
routine the plan creates therefore has no statement. Measured on MySQL 8.4.13
and 26.10.0 and MariaDB 11.8.9 and 12.3.3.

A grant on the routine's database (``GRANT EXECUTE ON * TO `r` ``), on a
database name pattern that matches it (``GRANT EXECUTE ON `d%`.* TO `r` ``), on
every database (`ON *.*`), or on the routine itself to a role the role holds or
on MariaDB to `PUBLIC` keeps the privilege. So Ptah refuses a declared revoke
on a routine, existing or created, that such a grant keeps, and names the
grant, as it does for a table. A grant on the function of the name keeps
nothing on the procedure. The read takes `EXECUTE` and `ALTER ROUTINE` from the
grants on every database and on a pattern.

Where the account cannot read those privileges, a revoke on a routine has no
known cover, and one on a routine the plan creates is planned. Like every
revoke on MySQL and MariaDB, it runs before the `CREATE`. There it takes a
privilege that a dropped routine of the name left behind under
`automatic_sp_privileges=0`, and where the role holds nothing on the routine
the server answers with ERROR 1403 before anything is created. An account
without the grant option gets ERROR 1370 from the revoke, before the `CREATE`
or after it. The grants on every table stay known. Measured on MySQL 8.4.13
and MariaDB 11.8.9.

A routine whose body changes is replaced with `DROP` and `CREATE`, and so is
one whose `COMMENT` differs. The `CREATE` writes only the comment the
declaration states, so a `COMMENT` the routine holds and the declaration leaves
out is removed.

Under the
default `automatic_sp_privileges=1` the `DROP` deletes every privilege on the
routine, whoever holds it, measured on MySQL 8.4 and MariaDB 11.8. So the read
takes the rows of `mysql.procs_priv` for the routines of the databases it
describes, and a plan that replaces a routine grants each of them again after
the `CREATE`: to a user with its host, to a role, and with the grant option
where it was held. The `GRANT` names the routine as the `CREATE` does, with
its database only where the schema names one. A privilege or a grant option the
same plan revokes from a role is not granted again: the revokes run before the
`DROP`, and granting it after the `CREATE` would undo them.

Two rows are not granted again. The `CREATE` gives its account `EXECUTE` and
`ALTER ROUTINE` on the routine when the account cannot already run and change
it, so the applying account's own row of exactly those two privileges, without
the grant option, comes back with the `CREATE`. On MySQL it comes back only
when the session has no role active: after the `DROP`, a `CREATE` from a
session with an active role writes no row, whatever the role holds, measured
on 8.4.13. So on MySQL a session with an active role, such as a default role,
keeps that row, and the plan grants it back or is refused as below. MariaDB
11.8 writes the row back either way. With
`automatic_sp_privileges=0` the `DROP` keeps every row and the `CREATE` adds
none, so the read reports no rows, a plan grants nothing back, and
`mysql.procs_priv` is not read.

The `GRANT`s run as the applying account, and the server refuses one from an
account without the grant option with `ERROR 1370`, after the `DROP` and the
`CREATE` have run. So the read records whether the account may grant each row
again: it needs the grant option and the row's privileges on the routine's
database or on every database. If several database patterns may apply, each
must allow the grant. `ALL PRIVILEGES` alone does not grant that option.
The check treats functions and procedures of the same name separately.
A plan that would replace a routine with a row
the account may not grant again is refused before anything runs:

```text
cannot replace procedure app.rt: the DROP that replaces it takes EXECUTE on it from `svc`@`10.1.%`, and the account may not grant it again without the grant option on `app`.*; grant the account EXECUTE ON `app`.* WITH GRANT OPTION, or replace the routine as an account that holds it
```

Reading `mysql.procs_priv` needs `SELECT` on it. Where the server refuses that
read, a plan that would replace a routine is refused before anything runs,
because nothing says what the `DROP` would take:

```text
cannot replace procedure app.rt: the account may not read mysql.procs_priv, so nothing says who holds privileges on the routine, and the DROP that replaces it takes them all; grant the account SELECT on mysql.procs_priv
```

A generated rollback of a routine removal also restores these rows, including
privileges held by users and roles the schema does not declare. Generation
is refused before writing the rollback when the account cannot read
`mysql.procs_priv`. A row for a routine that the database does not hold is left out:
`automatic_sp_privileges=0` can leave such rows after a drop, and granting them
on a later routine of the same name would restore stale access.

A plan that neither replaces a routine nor writes the rollback of its removal
needs neither privilege. A versioned migration grants back what the database
it was planned against holds, which is not
always what the database it later runs on holds, and the grant option it
checks is the planning account's, not the one of the account that later runs
the migration.

The down file `ptah migrations generate` writes for a body change replaces the
routine back the same way. It drops the routine the up file created, creates it
again with the body, the `SQL SECURITY` mode, the deterministic flag, the data
access (`NO SQL`, `CONTAINS SQL`, `READS SQL DATA` or `MODIFIES SQL DATA`), the
`COMMENT` and the `sql_mode` the database it was planned against held, under
the name the schema gives it, and grants the same rows of `mysql.procs_priv` again.

A parameter or result with its own character set or collation is written with
`CHARSET` and `COLLATE`. A parameter name that needs quoting, such as a reserved
word, is written between backquotes.

Ptah refuses `REAL`, `ZEROFILL` and national character types such as
`NCHAR`, `NVARCHAR` and `NATIONAL CHARACTER` in routine signatures.
The catalog spelling cannot reliably identify the declaration. This
applies to function results and to parameters of both functions and
procedures, including `IN`, `OUT` and `INOUT`.

Routine comparison uses the connected database's character set defaults and recognizes the server's
spellings for type aliases, decimal scale, and character, bit and binary
lengths. A dump's explicit default `CHARSET` therefore compares equal to an
omitted clause. Precision, collation changes and spaces inside enum members
remain significant.

Some of what the routine held does not come back:

- The `CREATE` writes no `DEFINER`, so the account that runs the down file
  becomes the routine's definer.
- A `NOT DETERMINISTIC` function that held `CONTAINS SQL` or
  `MODIFIES SQL DATA` comes back `READS SQL DATA`, with a warning. A server
  with binary logging on and `log_bin_trust_function_creators` off, the
  defaults of MySQL, refuses the stored pair with error 1418, and a down file
  is written for a server whose settings it does not know.

A change confined to a routine's data access, its `SQL SECURITY` mode or its
`COMMENT` is made in place, and the down file alters the routine back:

```sql
ALTER PROCEDURE `p` MODIFIES SQL DATA SQL SECURITY DEFINER COMMENT '';
```

The statement writes the data access, the security mode when the routine
states one, and the comment, `''` when the routine states none. The routine
keeps its definer, the privileges granted on it and its `sql_mode`, so
nothing is granted again. A `SQL SECURITY DEFINER` routine that another
account defined is altered rather than refused. Any other change, to the body,
the parameters, the result, the deterministic flag or the `sql_mode`, creates
the routine again as described above. `ALTER FUNCTION` refuses
`NOT DETERMINISTIC CONTAINS SQL` and `NOT DETERMINISTIC MODIFIES SQL DATA`
with error 1418 as `CREATE FUNCTION` does, so the rule below decides which
data access it writes, with the same warning. Measured on MySQL 26.10.0 and
MariaDB 12.3.4.

When the up migration also drops a table the old body reads, the down file
restores the table before the routine. Creation order includes the tables,
views and routines a definition names, in both migration directions.
MySQL and MariaDB look up a body's tables when the routine runs, so a restored
routine can read the restored table when called.

A plan whose rollback finds no routine to restore is refused before anything
is written. That happens when the read holds no routine of the name, the kind
(function or procedure) and the argument list the change names:

```text
invalid schema diff: cannot plan the rollback of changing rt(): the database read holds no such routine to restore
```

A function stated `NOT DETERMINISTIC` with `CONTAINS SQL` or
`MODIFIES SQL DATA` keeps that data access only in a plan applied now to a
server with binary logging off or `log_bin_trust_function_creators` on. Ptah
reads both settings when it connects. Every other plan, migration file and
saved plan creates or alters the function `READS SQL DATA`, which every server
accepts, with a `-- WARNING:` comment above the statement and a warning on
stderr. A
server with binary logging on and the variable off, the defaults of MySQL,
refuses the stated pair with error 1418, for an account with `SUPER` too, and
a plan that dropped the function to create it again would lose it. For a
function the server holds as `READS SQL DATA` or with the stated pair, no
statement is planned for its data access.

`ptah schema compare` and `ptah schema drift` find the differences
`ptah schema apply` finds on the same server: where the server accepts the
stated pair, a function it holds as `READS SQL DATA` is a difference. The SQL
`ptah schema compare` prints is written for later, so it alters the function
`READS SQL DATA`, with the warning.

Measured on MySQL 26.10.0 and MariaDB 12.3.3.

A database name is matched exactly. On a server started with
`lower_case_table_names=0`, the Linux default, `app` and `APP` are two
databases, and a read of one reports nothing of the other, although
`information_schema` compares names without regard to case in its privilege
views on both engines, and in `TRIGGERS` and `EVENTS` on MariaDB. On a server
started with `lower_case_table_names=1`, a URL may spell the database in any
case: the server folds the name, and the read describes the database under the
name the server gives it.

Under every setting, accents count. The server keeps `áb_c` and `ab_c` apart
and reaches neither through the other, while the privilege views compare names
without regard to accents. A read of `ab_c` reports no grant on `áb_c`, and a
declared revoke on a table of `ab_c` is not refused because of such a grant.
Measured on MySQL 8.4.13 and 26.10.0 and MariaDB 11.8.9 and 12.3.3.

On a server started with `lower_case_table_names` 1 or 2, a schema file may
spell a database or a table in any case too. The comparison matches each name
to the spelling the server holds: a table, view, routine, trigger, foreign key,
grant or revoke that the file qualifies with `FA` is in `fa` when the URL names
`fa`, and one that names `Items` is on `items`. So `REVOKE SELECT ON FA.items
FROM r` and `REVOKE SELECT ON Items FROM r` revoke the privilege, `CREATE TABLE
Items` beside `items` declares that table, and a plan made a second time is
empty. On a URL that names no database, a name is matched the same way against
every database the server holds: `CREATE DATABASE FA` beside `fa` declares
`fa`, and the plan drops nothing.

Such a server reads two spellings that differ only in case as one name. A file
that declares two databases in two cases, or two tables, views or sequences of
one database, is refused before anything is planned, and the error names both
spellings. Planned, the second CREATE would fail on the object the first made.

On a server started with `lower_case_table_names=0`, `FA` is another database
and `Items` another table. A table in `FA` is refused as outside the URL's
database, and a revoke on `FA.items` leaves the grant on `fa.items`.

A comparison that no connection to the server makes, such as a `schema diff`
between two files, does not know the setting. It refuses a database or table
name that matches another only without regard to case, rather than plan under
either answer, and the error names both spellings. Compare against the
database, or spell both names the same way.

A native `--schemas` list must agree with a database the URL already names.
For example, `mysql://localhost/m1 --schemas m1,m2` is refused before
connecting, rather than reporting a successful run that reads only `m1`.
Use `mysql://localhost/ --schemas m1,m2` with a whole-server command to read
both databases, or keep only `m1` in the list for a single-database URL.
This check also applies to `PTAH_SCHEMAS` and the project's effective schema
list. The list must use the database's exact spelling in the URL, since the
server's case-folding rule is not known before connecting. TCP, driver-DSN and
`+unix` socket URLs follow the same rule. A list containing only the URL's
database remains accepted.

After that preflight, a selection runs after the names are matched. Commands
that take `--schemas`, `--include` or `--exclude`, in both binaries (`--schema`
in `ptah-compat`), select a database by the spelling the server holds. On a
whole-server URL whose server folds names, `--schemas Sales` and `--schemas sales` both select
the database `sales` and the file's `Sales`, so the plan keeps both sides
of the database and changes only what the file and the database disagree on.

A whole-server read compares each name in `--schemas` with the databases the
server holds by the server's own rule: byte for byte with
`lower_case_table_names=0`, and lower-cased with 1 or 2. On a server that keeps
names apart, `--schemas Sales` reads no database `sales`, and on one that
folds names, `--schemas s` reads `s` and not `ſ`, a lower-case letter of its
own. The same holds on MySQL and MariaDB, whatever order the names are listed
in.

The server lowers a name by its own case table, which is older than current
Unicode, and Ptah lowers by the same table. It turns `İ`, the Kelvin sign and
the Ohm sign into `i`, `k` and `ω`, and keeps `ẞ` (U+1E9E), `ϴ` (U+03F4) and
`Ꞵ` (U+A7B4) as they are, so the tables `ẞ` and `ß` are two tables. Measured
over every character a MySQL name may hold, on MySQL 8.4.13 and 26.10.0 and
MariaDB 11.8.9 and 12.3.3.

An `--include` or `--exclude` pattern follows the same rule. On a server that
folds names, `--exclude Sales.u` and `--exclude sales.U` both name the table
`sales.u`, as the server reads it, and `--include T` selects `t`. Both names are
lowered by the server's table, so `--include ß` selects `ß` and not `ẞ`, and
`ſ` still matches only `ſ`.

A server that folds names holds two names that lower to one only when
`lower_case_table_names` was raised after both were created. MariaDB starts on
such a data directory, and MySQL refuses to start on it. The server then
reaches the lowered name by either spelling: with `NM2` beside `nm2`, `DROP
DATABASE NM2` drops `nm2` and every table in it, and a URL naming `NM2` opens a
session on `nm2`. The server also describes `nm2` by the rows of both
databases, so a primary key on `id` reads as `(id, id)`. Measured on MariaDB
12.3.3 started again with `lower_case_table_names=1`.

So a run that keeps both names after its selection is refused before anything
is planned, and the error names both. Each of these keeps them:

- a `--schemas` name or an `--include` pattern that meets both;
- no selector at all, which covers every name the server holds, and an
  `--exclude` pattern that leaves both databases in, such as one that names a
  table in them;
- a URL that names either database. It is refused when it connects, so every
  command on it is refused: `schema apply`, `migrations generate`, `db
  drop-all`, and `schema apply` and `schema clean` in `ptah-compat` among them;
- a read that keeps two tables or views of one database held the same way,
  such as `T` beside `t`. A `db read`, and a `schema inspect` with no
  selector, keeps every one it reads.

Drop or rename all but one of the names under the setting they were created
with, or leave both out of the run. A `--schemas` name or an `--include`
pattern that meets neither name leaves both out, and so does an `--exclude`
pattern, which meets every spelling the server lowers to one name: `--include
'plain.*'` and `--exclude NM2` each run on the server above.

With `lower_case_table_names=0` a pattern is matched byte for byte, and `--exclude Sales.u` names no table
`sales.u`. A pattern that names nothing is refused by the apply, as it refuses
every exclusion that protects nothing; `migrations plan` and `migrations
generate` warn about it instead. Where no connection says how the server
compares names, as in a `schema diff` between two files, a pattern is matched
byte for byte, and a selection whose two sides spell a database in two cases
is refused.

A database that holds an object the selection leaves out is not dropped. For
example, `--exclude app.t` keeps `app.t` even when the desired schema declares
no `app`, and `--include app.u` keeps the tables of `app` it does not select.
The comparison does not plan the drop and reports it as blocked, with the
object the drop would remove. The commands that plan or apply SQL refuse the
run: `schema apply`, `schema plan`, `migrations plan` and `migrations generate`,
and `schema apply` and `migrate diff` in `ptah-compat`. `schema drift` counts
the blocked drop under `removals_blocked`, and `schema compare` and `schema
diff` print a warning for it and leave it out of the SQL they print.

The refusal names the ways out that work for its cause. Declare `app` in the
desired schema to keep it and remove its other tables. After `--exclude`,
exclude the whole database to leave all of it unchanged. After `--include`,
select everything in it, as `--include 'app.*'` does, to drop it. A selector
that leaves an entire object kind unread, such as
`--exclude '*[type=function]'`, also blocks the drop of an undeclared database,
even an empty one, because the read cannot establish that the database holds
none of those objects. That refusal names the kind the read left out, and the
way out is to declare the database, to exclude it as well, or to run without
the selector. The community binary drops the database; see
[A drop that would remove an excluded object](../../atlas/retained-divergences/#a-drop-that-would-remove-an-excluded-object).

A database the desired schema records with `ptah:not-described schema`,
unnamed or by name, is never dropped, whatever it holds.

Applying a saved JSON plan checks this protection again. An excluded object
created after planning still blocks a drop of its database, even when the
filtered schema fingerprint is unchanged. Changes to excluded objects do not
block a saved plan that leaves their database intact.

A plan that creates a database and drops another whose name differs from it
only in case is refused, unless the comparison that produced it read a server
that keeps names apart. On a server that folds names, the two are one
database: the create makes nothing, and the drop would remove the database
with every table in it. A diff built by hand records no setting, so the
planner refuses such a pair there too. Measured on MySQL 8.4.13 and 26.10.0
and MariaDB 11.8.9 and 12.3.3.

With `lower_case_table_names=2`, which needs a file system that ignores case,
MariaDB answers `DATABASE()` in the spelling of the URL while its privilege
views spell the database in lower case. The read describes the database and its
grants under the first spelling, so a plan converges. Measured on MariaDB 11.8.9 and 12.3.3 and MySQL 26.10.0 with that
setting; Ptah's CI runs no server with it.

### Role memberships

On MySQL 8, `member_of` on a role names the roles it joins, and a plan runs
``GRANT `group` TO `member` `` and `REVOKE`. A membership may state the `admin`
option, which is `WITH ADMIN OPTION`. MySQL has no per-membership `inherit` or
`set` option, so a declaration that states one is refused.

A `GRANT WITH ADMIN OPTION` on a membership that exists adds the option. MySQL
has no statement that withdraws the option alone (`REVOKE ADMIN OPTION FOR` is a
syntax error on 8.4), and a plain `GRANT` leaves it on, so a plan that removes
the option revokes the membership and grants it again. A declaration that states
no option means the default, no admin option, so a membership that holds the
option is brought back to it. The server commits each statement as it runs,
so the member holds no role between the `REVOKE` and the `GRANT`, and keeps none
if the `GRANT` fails. The plan carries a warning comment before the pair, and
runs the pair after every other membership change.

Every other membership a role gains is granted before one it loses is revoked,
so a refused `GRANT` leaves the member with the roles it held. MySQL refuses a
grant that closes a loop of memberships (error 4027, measured on 26.10), so a
membership that would close one with a membership the plan revokes is granted
after that revoke, under a warning comment.

Which memberships a plan revokes follows the rule on the PostgreSQL page: only
a role that states `member_of` loses one, and deleting the key revokes nothing.
See [Role memberships](../postgresql/#role-memberships), which also shows the
`UNMANAGED` line for a membership the plan keeps. MariaDB refuses a declared
membership.

### Events

A read reports an event rather than refuses over one, because Ptah does not model
it. No schema source can declare an event: a SQL file that says `CREATE EVENT` fails
with `unsupported CREATE target: EVENT`, and a dev database replay refuses it, since
what an event does on its schedule cannot be confined to that database. So no
comparison reads events and no plan creates, changes or drops one. `schema apply`
leaves them where they are.

An event made by hand is therefore not a difference, and a report that found nothing
else says so rather than claiming the database matches. `drift`, `failed`, the
findings and the exit code stay what they would be without it:

```text
No schema drift found, but 1 event was not compared.
Failure threshold: all. Failing: false.
Database: mysql://root:***@db/app

Not compared:
- event "nightly_cleanup": Ptah does not model events, so nothing compares or plans this one
```

The JSON report carries the same objects under `not_compared`, each with a `kind`, a
`name` and a `reason`, and the `schema` it is in when the URL names no database.
`github-actions` annotates each one as a warning. `schema compare` opens with
`No schema differences detected, but 1 event was not compared:` over the same list,
and `schema serve` lists them under `Not compared`. `schema diff`, `schema inspect`,
`db read`, `schema apply`, `schema plan` and `migrations plan` keep their output as it
is and name them in a warning on standard error. `migrations generate` writes files
for what differs and does not name them.

What a report says depends on what the read can list. `schema drift`, `schema compare`
and `schema serve` claim to have compared, so they say when the read could not list
events. The verbs that warn on standard error claim nothing about them, so they warn
only about an event the read saw, and an account without `EVENT` runs them without
this warning:

| Read | `schema drift` | The verbs that warn on standard error |
| --- | --- | --- |
| The account holds `EVENT` and the database has none | `No schema drift detected.` | Nothing |
| The account holds `EVENT` and the database has some | Names each one under `Not compared` | Names each one |
| The account holds no `EVENT` on the database | An entry with no `name`, whose `reason` asks for the privilege | Nothing |
| The server refuses the catalog | An entry with no `name`, whose `reason` gives the server's answer | Nothing |

`information_schema.EVENTS` lists a database's events only to an account holding
`EVENT` on it, at the database level, on a pattern or globally. Measured on MySQL
8.4 and 26.10 and on MariaDB 11.8 and 12.3, every other privilege answers no rows
and no error, including `SELECT` on `mysql.*`, so an empty answer alone says nothing.
Nothing the comparison does depends on the answer, so that account is not refused.
MariaDB with `--event-scheduler=DISABLED` refuses the query for every account with
error 1577, and MySQL answers it.

To have a report name the events, add `GRANT EVENT ON app.* TO reader`. `EVENT` also
lets the account create and drop events, and neither engine has a privilege that
only shows them. A run that does not depend on them can say so with
`--exclude '*[type=event]'`, as for any other kind, and nothing reads or reports
events then. This whole-kind selector does not warn that it matched no objects,
even when the account cannot list events. A selector naming one event, such as
`--exclude 'e_tick[type=event]'`, counts as a match and takes that event out of
the report, since the run is not about it. An `--include` selection leaves out
of the report every event it does not name. An event is not something to
compare, so an `--include` that names only events matched no objects, and
`schema apply` refuses it as it refuses any empty selection.

## Dev-database cleanup privileges

Database-realm cleanup requires global `SELECT`, `DROP`, `ALTER`,
`ALTER ROUTINE`, `EVENT`, `LOCK TABLES`, and `PROCESS`. MySQL also requires
global `TRIGGER` and, on MySQL 8.0.20 and newer, `SHOW_ROUTINE`; MariaDB
requires global `SHOW VIEW`. Ptah verifies this privilege set before destructive
DDL. Cleanup fails closed when another user database contains a routine, event,
or trigger because its body can reference the cleanup realm without a catalog
dependency. Grant these privileges only to credentials used with a dedicated
disposable dev database.

The cleanup runs its checks and its drops under a `LOCK TABLES ... WRITE` over
the views and tables it drops, so no other session can come to read one of them
in between. A MySQL server that enforces GTID consistency, as MySQL 26.10 does
by default, refuses one such lock over a transactional table, such as InnoDB,
and a non-transactional one, such as MyISAM (error 1785). There the cleanup
locks, checks and drops each kind on its own, with the views that read it. It
groups the tables by what `information_schema.ENGINES` says about their engine,
and the server confirms each group with one lock; a table the catalog does not
classify, and every view, is placed by asking the server.

Some objects cannot be locked on such a server, and the cleanup refuses each by
name before the first drop, a foreign key included, so a refused cleanup leaves
the database as it was:

- a view that reads both kinds of table;
- a table with a trigger that writes a table of the other kind, because the
  lock takes in the tables its triggers use.

When MariaDB runs with `event_scheduler=DISABLED`, `db drop-all --dry-run`
reads event names from `mysql.event` if `information_schema.EVENTS` refuses the
query. Existing events remain in the plan. MariaDB also refuses `DROP EVENT`
while the scheduler is disabled, so executing that plan requires a server that
can drop the events.

A dev server, a `--dev-url` that names no database, is emptied database by
database and needs none of these. The run found no user database there before
it replayed, so it drops only the databases the session sees, which are the
ones it created; see
[A whole dev server](../../atlas/migrate-commands/#a-whole-dev-server).

## Views that read other views

The server checks a view's query when the view is created, so a view has to be
created after every view it reads. Ptah reads the body of each view the plan
adds or replaces, and creates a view after the views of the plan it reads,
whatever order the schema file or the names give. A name is a read where a
relation can appear, as after `FROM` or a `JOIN`; a column alias, a table alias
or a common table expression that has the name of another view is not.
`depends_on` adds an order the body does not show. A name inside a string is
not a reference, and a string is read as the server reads it: `"x\"y"` is one
string.

Views the plan adds that read one another in a ring are refused before anything
is applied, because no order creates them:

```text
error: generate schema apply operations: the views a_v, b_v read one another in a cycle, so none of them can be created first: a_v reads b_v reads a_v
```

## A view that becomes a table

A table and a view share one namespace on both servers, so `CREATE TABLE v`
fails with Error 1050 while a view `v` exists, and `CREATE VIEW v` fails the
same way while a table `v` exists. When a schema turns a view into a table of
the same name, the plan drops the view before it creates the table. When it
turns a table into a view, the plan drops the table before it creates the
view. The foreign keys the plan removes go first, since neither server drops a
table a key still names, and the table's triggers go with the table.

## Dropping a table read by a view

MySQL accepts `DROP TABLE` when a view still reads the table. The view stays in
the catalog, but querying it fails. When a plan drops a table that a declared
view still reads, the generated SQL warns and names the view. The warning does
not block apply. Remove or replace the view, or keep the table, before applying
the plan. A view the plan removes is dropped before the table. The warning
cannot identify a view absent from the declaration and hidden from the read.

A dev database can hold such a view after a replay, for example when
`migrate lint` replays a migration that drops a table a view reads. Both
servers refuse to lock that view with error 1356, so cleanup drops the views
the server cannot open first, then locks and drops the others. The checks for
views and stored programs in other databases run again before that first drop.

A `SQL SECURITY DEFINER` view whose definer account does not exist on the dev
server cannot be opened either. MySQL refuses the lock with error 1449 and
MariaDB with error 1446. A replayed file that writes `DEFINER=` for an account
of the target server leaves such a view, because an account with the
privileges to name another definer creates it with a note. Cleanup drops it
with the other views the server cannot open. A `SQL SECURITY INVOKER` view
naming the same account opens and goes through the usual lock.

## Stored program SQL modes

MySQL and MariaDB keep the `sql_mode` under which each function, procedure or
trigger was created. That mode can change the program: `||` concatenates under
`PIPES_AS_CONCAT` and computes logical OR without it. A connection's current
mode does not change how an existing program runs.

Ptah's schema model does not carry those parsing modes. Reading a function,
procedure or trigger therefore refuses, by object name and mode, when its
stored mode or the reading session's mode includes `PIPES_AS_CONCAT`,
`HIGH_NOT_PRECEDENCE`, `IGNORE_SPACE`, `REAL_AS_FLOAT`,
`EMPTY_STRING_IS_NULL`, `SIMULTANEOUS_ASSIGNMENT` or
`NO_UNSIGNED_SUBTRACTION`. The composite modes `ANSI`, `ORACLE`, `DB2`,
`MAXDB`, `MSSQL`, `POSTGRESQL`, `MYSQL323` and `MYSQL40` are refused too.
The refusal also holds when the stored and session modes match: an exported
schema or a generated migration may run under a different session later.

This stops schema planning, export, generated migrations and derived
rollbacks before they recreate a program with different behavior. It does not
change the stored program. Manage such an object with migration SQL that saves
the session mode, sets the object's stored mode around its `CREATE`, and
restores the session mode. A run that excludes the entire routine or trigger
kind does not depend on that kind and does not get this refusal.

Ordinary strict modes remain accepted. The modes `ANSI_QUOTES` and
`NO_BACKSLASH_ESCAPES` change how tokens are spelled and are outside this
parsing-mode refusal; see [Session SQL modes](#a-session-without-a-strict-sql-mode).

Every other mode is part of the routine or trigger. A function created
without a strict mode returns 127 for a `TINYINT` value it cannot hold, and
the same body created under the server's strict default fails with error
1264. Ptah reads the mode each object holds, without `ANSI_QUOTES` and
`NO_BACKSLASH_ESCAPES`, which decide only how the server reads the text. It
compares the modes as sets, so `TRADITIONAL` and the modes it stands for, in
any order or case, are one mode. A plan creates the object between the
statements mysqldump writes around it:

```sql
SET @ptah_sql_mode = @@SESSION.sql_mode;
SET SESSION sql_mode = 'NO_ENGINE_SUBSTITUTION';
CREATE FUNCTION `f_loose`() RETURNS tinyint DETERMINISTIC RETURN 200;
SET SESSION sql_mode = @ptah_sql_mode;
```

A generated migration carries the same statements, so `ptah migrations up`
creates the object under its mode, on any session. The down file creates a
replaced or removed object under the mode the database held. An empty mode
is written as `''`: the object then runs with no mode at all.

A Go declaration states the mode with `sql_mode=` on `ptah:schema:function`,
`ptah:schema:procedure` or `ptah:schema:trigger`; `sql_mode=""` is the empty
mode. A declaration without `sql_mode` leaves the mode the server holds
alone: the comparison ignores it, and an object created again for another
change keeps it. A new object without one is created under the session's
mode. A schema read from a database, as `--to` takes it, states the mode of
each object.

A SQL schema file states the mode its `SET sql_mode` statements leave the
session in, for each routine and trigger after them, until the next one. A
`SET` inside an executable comment counts where the server runs it, so the
lines mysqldump and mariadb-dump write around each object read as written:

```sql
/*!50003 SET @saved_sql_mode       = @@sql_mode */ ;
/*!50003 SET sql_mode              = 'NO_ENGINE_SUBSTITUTION' */ ;
DELIMITER ;;
CREATE FUNCTION f_loose() RETURNS tinyint DETERMINISTIC RETURN 200 ;;
DELIMITER ;
/*!50003 SET sql_mode              = @saved_sql_mode */ ;
```

`f_loose` states `NO_ENGINE_SUBSTITUTION`, and an object after the last line
states none, as before the first. The value read is a string literal, a user
variable the file sets, or the session's own mode. Every value of one `SET`
is read before any is assigned, and `GLOBAL` holds for the
assignments after it that name no scope, as on MySQL 26.10 and MariaDB 12.3.
A routine or a trigger after any other value, such as `DEFAULT` or an
expression, is refused, because the mode it is created under is not known.
So is one whose text holds a double quote under `ANSI_QUOTES`, or a
backslash under `NO_BACKSLASH_ESCAPES`, since Ptah reads the statement
without those modes.

A dev or shadow database that Ptah builds from a migration directory or a
schema file is read the same way, except for an object that holds the mode
of the session that built it. That mode belongs to the dev session, not to
the source, so the object states no mode. A derived rollback, a checkpoint or
a migration generated from a replay then creates it under the mode of the
session that runs the result, as running the directory would. An object that
a file creates under another mode, after a `SET SESSION sql_mode`, keeps
that mode. A file that sets the dev session's own mode cannot be told apart
from one that sets none.

## How trigger and routine bodies are read

`information_schema` reports a trigger's or a routine's body rewritten. MySQL
writes a string literal's value between its quotes, so `'a\'b'` reads back as
`'a'b'` and `'a\qb'` as `'aqb'`, and a `\0` in a routine's literal cuts the
body short. It rewrites a quoted name that holds a backquote too, so the name
in ``` NEW.`a``b` ``` reads back as `` NEW.`aa`bb` ``. MariaDB writes a literal
again with its own escapes, so `'a\\b'` reads back as `'a\b'`, which is a
backspace. Both drop the character set introducer of a hex or a bit literal,
so `_latin1 0xE9` reads back as `0xE9`, which is another value. A declared
body compared with that text differs on every run, and a body created again
from it is another program, or one the server refuses.

Ptah reads every trigger and routine body from `SHOW CREATE TRIGGER`,
`SHOW CREATE FUNCTION` or `SHOW CREATE PROCEDURE`, which keep it as it was
written. Nothing in the reported text says whether it was rewritten, so each
body costs one statement. Over a connection pool Ptah sends them on up to
eight connections at once where the account and the server allow that many,
and on one otherwise; over a single session, such as a transaction, it sends
them one after another. An object that `--exclude` or `--include` leaves out
costs no statement. An object dropped by another session between the catalog
read and its statement fails the read, and the error names the object; run
the command again.

The body is read under the `sql_mode` it was stored with. Where that mode
changes how the text splits into tokens, Ptah writes the body again for the
reading session: a backslash under `NO_BACKSLASH_ESCAPES` and a double quote
under `ANSI_QUOTES`. `SET NEW.code = 'a\b'` stored under
`NO_BACKSLASH_ESCAPES` reads as `SET NEW.code = 'a\\b'` on a session without
it. A mode that changes what a token means, such as `PIPES_AS_CONCAT`, refuses
the read before any body is read; see
[Stored program SQL modes](#stored-program-sql-modes). An object created again
under such a mode after the catalog read is refused when `SHOW CREATE` reports
the mode. Ptah does not rewrite
the text of an executable comment, so where the modes differ it refuses a body
with a quote or a backslash inside one.

The read needs no privilege beyond the one that shows the body in
`information_schema`; see
[What the connecting account needs](#what-the-connecting-account-needs). It
needs no connection beyond the first either: where the account's
`MAX_USER_CONNECTIONS`, the `max_user_connections` variable or the server's
`max_connections` refuses another connection, the read goes on with the
connections it holds. When the read ends, Ptah closes every connection it
opened for the bodies, so `ptah schema diff` between two databases of one
server can still open its connection to the second.

In an SQL schema file or a migration, a trigger's body is one statement, as
the server's grammar has it: a `BEGIN ... END` block, a plain statement such
as `SET NEW.n = 1`, or a compound statement written without `BEGIN`, such as
`IF ... END IF` or a labeled `LOOP`. Ptah reads such a body to the `END` that
closes it, and a migration sends the whole trigger as one statement. A
migration sends a procedure or a function whose body is written without
`BEGIN`, such as `CREATE PROCEDURE p() IF ... END IF`, whole in the same way,
and so it sends an event's `DO BEGIN ... END` body, in `CREATE EVENT` and in
`ALTER EVENT`, and a MariaDB `CREATE AGGREGATE FUNCTION`.

A `DELIMITER` line is read only between statements, as the clients read it:
at the start of the script, or after the terminator of the statement before it,
with nothing but white space and comments in between. Inside an open statement,
a line that starts with `delimiter`, such as a column named `delimiter`, is
part of that statement. Under a declared delimiter a semicolon does not end it,
so write the delimiter before the next `DELIMITER` line.

`DELIMITER` takes its first argument. For example, `DELIMITER '$$' -- routine`
selects `$$`. An Atlas `-- atlas:delimiter` directive takes the rest of the line.

After a `DELIMITER` line, such as `DELIMITER //`, the delimiter it declares
ends the statement wherever it stands, as it does in the `mysql` and `mariadb`
clients. A body Ptah would read as still open, such as an `IF` that no
`END IF` closes, ends there too: the migration sends the statement as written
and the server refuses it, and the statement after the delimiter is not sent
with it. `migrations up`, `migrations lint` and a schema file all end the
statement at the same place. A semicolon written right before the delimiter, as
in `END;//`, belongs to the routine. Before one delimiter, statements are still
sent one at a time, so `SELECT 1; SELECT 2//` is sent as two statements.

`BEGIN` and `END` are not reserved, so a body may name a column `begin` or
`end`. Ptah reads either word as a block keyword only where a statement starts,
and an `END` also where it ends a `CASE` expression or the condition after the
`UNTIL` of a `REPEAT`. An `end` where an operand starts, as in `CASE WHEN end <
NOW()`, is a column. So is any word after a dot or an `@`: `t.end`, `@case` and
`@loop` open and close nothing.

## Replacing a trigger

A trigger runs with its definer's privileges. Ptah refuses to replace it
when a live read shows a different definer from the connected account or
cannot establish that they match. This includes an unchanged trigger that
must be created again to keep its firing order. Connect as its definer or
leave the group unchanged.

A plan runs every trigger change in one block, after the columns a new trigger
body uses are added and before the columns an old body reads are dropped. Both
servers accept a trigger whose body writes a column that does not exist yet,
and a column dropped while a trigger reads it through `NEW`; in both cases
every write to the table fails with error 1054 until the plan moves on.

MySQL has no `CREATE OR REPLACE TRIGGER`, so a changed trigger is replaced with
`DROP TRIGGER` and `CREATE TRIGGER`. A renamed trigger is created before the
old one is dropped, so a body the server refuses leaves the old trigger in
place. A write between two such statements sees no trigger or both of them, so
when the block both removes or replaces a trigger and creates one on a table,
it runs under `LOCK TABLES ... WRITE` and the write waits instead:

```sql
ALTER TABLE `secondtable` ADD COLUMN `NewColumn` VARCHAR(100);
-- Writes to these tables wait until their triggers are replaced
LOCK TABLES `mytable` WRITE;
CREATE TRIGGER `mytable_after_insert_v2` AFTER INSERT ON `mytable` FOR EACH ROW
  INSERT INTO secondtable (tbl_time, NewColumn) VALUES (NOW(), NEW.name);
DROP TRIGGER IF EXISTS `mytable_after_insert_v1`;
UNLOCK TABLES;
```

MariaDB replaces a trigger that keeps its name with one
`CREATE OR REPLACE TRIGGER`, which keeps the old trigger when the server
refuses the new body and takes no lock. A rename takes the lock there too.

Triggers of one table, timing and event run in an order the server keeps,
which `information_schema.TRIGGERS` reports as `ACTION_ORDER`. A trigger
created without `FOLLOWS` or `PRECEDES` runs after the others. Ptah reads the
order as the trigger each one follows, and a trigger that follows another one
than the schema states is a change. A plan writes `FOLLOWS` with the trigger
it runs after, and every trigger after one it creates, or creates again, in
its group is created again too, in order, because the first trigger of a
group has none to follow. On MySQL, a changed body of `tr_b`, which runs
before `tr_c`, gives this plan. The statements that set and restore `sql_mode`
around each `CREATE TRIGGER` are left out here; see
[Stored program SQL modes](#stored-program-sql-modes).

```sql
-- Writes to these tables wait until their triggers are replaced
LOCK TABLES `t` WRITE;
DROP TRIGGER IF EXISTS `tr_b`;
CREATE TRIGGER `tr_b` BEFORE INSERT ON `t` FOR EACH ROW SET NEW.n = 20;
DROP TRIGGER IF EXISTS `tr_c`;
CREATE TRIGGER `tr_c` BEFORE INSERT ON `t` FOR EACH ROW FOLLOWS `tr_b` SET NEW.n = 3;
UNLOCK TABLES;
```

The rollback of a migration restores the order the database had the same
way. A schema read from a database states the order, and
`ptah schema inspect --format sql` writes it as `FOLLOWS`, each trigger after
the one it follows. An SQL schema file states the order of a group in which a
trigger is written with `FOLLOWS` or `PRECEDES`: each trigger is placed where
the server places it when the statements run in the file's order.

A trigger declared with a Go annotation or in YAML, or in a group of an SQL
file that no clause orders, states no order, and its group keeps the order the target runs
it in. A plan that creates one of its triggers again, for a body change,
creates the triggers after it again too, each `FOLLOWS` the one before it, as
above, and a trigger the target does not hold comes after the ones it holds.
Created again without `FOLLOWS`, a trigger runs after every other trigger of
its group: measured on MySQL 26.10.0 and MariaDB 12.3.4, a group created as
`tr_a`, `tr_b`, `tr_c` runs `tr_b`, `tr_c`, `tr_a` after `CREATE OR REPLACE
TRIGGER tr_a` or `DROP TRIGGER` and `CREATE TRIGGER`.

A trigger follows only a trigger the comparison sees. Where `--exclude` or
`--include` leaves out the trigger it follows on the source, it follows the
nearest trigger before it that the selection keeps, or none. `FOLLOWS` naming
a trigger the target does not hold is refused with error 3011 on MySQL and
4031 on MariaDB, after the plan has dropped the trigger it creates again.

The plan check rates the `DROP TRIGGER` of a trigger the block creates again as
the change it is, a warning, so `--check-destructive` passes a changed
trigger. The `DROP TRIGGER` of a renamed trigger's old name removes that
trigger, and is destructive.

- The statements run in order on one session, as `migrations up`,
  `schema apply` and `ptah-compat migrate apply` run them. A program that runs
  planned statements on a connection pool can leave a statement waiting behind
  the lock another connection holds.
- The migration account needs the `LOCK TABLES` privilege.
- `LOCK TABLES` waits for a metadata lock while another transaction still
  holds the table, and later writes queue behind it. A migration's
  `lock_timeout` bounds that wait, as it bounds every DDL statement's, and the
  migration then stops before it touches a trigger. Without one the wait lasts
  as long as the server's `lock_wait_timeout`: a year on MySQL and a day on
  MariaDB.
- The migrator refuses `CREATE TRIGGER` and `LOCK TABLES` inside a migration
  transaction. `migrations generate` writes such a file with
  `-- +ptah no_transaction` and `ptah-compat migrate diff` with
  `-- atlas:txmode none`, so it applies with the default `--tx-mode`. A file
  written by hand needs one of them, or `--tx-mode none`.
- When MySQL refuses the new body of a trigger it replaces by name, the old
  trigger is already gone, the migration is recorded dirty, and the lock ends
  with the session. `migrations up --allow-dirty` takes the lock again before
  it retries the failed statement.
- A dev-database replay runs the lock too, and refuses a lock on a table in
  another database unless the dev server belongs to the run.
- `schema apply --dev-url` rehearses a view or trigger body whose columns are
  qualified with a table or alias the body reads, as in
  `SELECT u.id FROM users u`, and a trigger body's `NEW.col` and `OLD.col`.
  Where a table name is read, as in `INSERT INTO new.audit`, a qualifier names
  a database, and one other than the target's refuses the rehearsal. So do a
  routine call such as `other.f()`, a sequence such as `NEXTVAL(other.s)` and
  a three-part path such as `other.t.v`.

## A column's fractional seconds

`timestamp`, `datetime` and `time` hold no fractional-second digits where a column
declares none, on both servers. So `datetime` and `datetime(0)` are one type and plan
nothing, and `datetime(6)` declared `datetime` plans a `MODIFY COLUMN` that drops the
digits: MySQL rounds `10:00:00.987654` to `10:00:01` and MariaDB cuts it to
`10:00:00`, both under a strict `sql_mode`. The plan rates that destructive. See
[how a column change is rated](../../direct/plan-and-approve/#how-a-column-change-is-rated).
While a row holds a value the change would alter, `ptah schema plan`,
`ptah schema apply`, `ptah migrations plan` and `ptah migrations generate` refuse the
change, and a generated migration file reads the rows again where it runs; see
[A change that rounds stored values](../../direct/plan-and-approve/#a-change-that-rounds-stored-values).

## A column's size

`decimal` and `numeric` are `decimal(10,0)` where a column declares no precision, on
both servers. So `decimal` and `decimal(10,0)` are one type and plan nothing, and
`decimal(10,2)` declared `decimal` plans a `MODIFY COLUMN` that rounds `1.50` to `2`,
rated destructive, and refused while a row holds such a value. `char`, `binary` and `bit` are the same types with a length of one.
`float(p)` is `float` up to a `p` of 24 and `double` above it, and `real` is `double`
unless `REAL_AS_FLOAT` is set.

`text` and `blob` hold 65535 bytes, the `tiny` types 255, the `medium` types 16 MB and the
`long` types 4 GB, so `longtext` declared `text` is rated destructive, and in strict mode
the server refuses a value that does not fit. `text(n)` and `blob(n)` read as the type the
server builds for them, so `blob(100)` and `tinyblob` are one type, and `text(60)` and
`tinytext` are one type. `text(n)` and a `varchar(n)` under a text type are read at four
bytes a character, which is utf8mb4. `double` declared `float` reads
`1.23456789012` back as `1.23457`, without a word, and is rated destructive. So are a lost
sign (`int` declared `int unsigned`, or `decimal(10,2)` declared `decimal(10,2) unsigned`), half a range lost (`int unsigned` declared `int`),
and a member an `enum` or a `set` stops naming.

On MariaDB a `json` column is a `longtext` with `CHECK (json_valid(c))` under the column's
own name, and a column declared `json` plans nothing against that shape. A `longtext` with
no such `CHECK` plans the `ADD CONSTRAINT`, and any other type plans a `MODIFY COLUMN` that
writes the `CHECK` with the type. Declaring a checked `int` as plain `int`, or a `json`
as plain `longtext`, removes the column's check with `MODIFY COLUMN`.
The plan rates removal or replacement of a column check as destructive because
the new definition may stop enforcing the old condition.

## A session without a strict SQL mode

A session whose `sql_mode` names neither `STRICT_TRANS_TABLES` nor
`STRICT_ALL_TABLES` lets `ALTER TABLE` rewrite each row the new column
definition does not fit. The server writes a warning and the statement
succeeds:

- a removed `ENUM` member becomes the empty string;
- a removed `SET` member leaves the set, so `'a,c'` becomes `'a'`;
- a narrower `VARCHAR` or `TEXT` cuts the string;
- a narrower integer or `DECIMAL` is clamped to its largest value;
- a `NULL` in a column that becomes `NOT NULL` becomes the type's zero value.

The global mode decides this, and so does a `sql_mode` query parameter in the
database URL.

`ptah schema apply`, `ptah-compat schema apply`, the rollback that
`ptah migrations down --plan` derives, and the `apply_schema` step of
`ptah schema test` and `ptah migrations test` run their plan on a session
that has `STRICT_ALL_TABLES` added to its mode. On that session the server
refuses a statement that would store a value out of the column's range, a
string too long for the column, or an `ENUM` or `SET` member the new
definition drops. The table keeps its rows and its definition. The error names
the column and keeps the server's own error:

```text
column "n": the server would change a value to fit its column: failed to execute SQL statement: SQL execution failed: Error 1265 (01000): Data truncated for column 'n' at row 1
```

A strict mode does not refuse a change that rounds a value. `DECIMAL(8,3)`
changed to `DECIMAL(8,1)` turns `1234.567` into `1234.6`, and changed to `INT`
into `1235`. `DATETIME(6)`
changed to `DATETIME` turns `10:00:00.987654` into `10:00:01` on MySQL and
into `10:00:00` on MariaDB. Both statements succeed on the strict session too,
so `ptah schema plan`, `ptah schema apply`, `ptah migrations plan` and
`ptah migrations generate` read such a column before the plan runs; see [A change that rounds stored values](../../direct/plan-and-approve/#a-change-that-rounds-stored-values).

A strict mode also refuses a definition that a session without one adjusts.
In a `utf8mb4` table, `VARCHAR(20000)` becomes `mediumtext` on a loose
session, with a warning. On the strict session it fails with error 1074,
`Column length too big`. Declare the type the server would build.

Every other mode of the session stays, `ANSI_QUOTES` and
`NO_BACKSLASH_ESCAPES` among them. Three modes are taken out:
`ERROR_FOR_DIVISION_BY_ZERO`, `NO_ZERO_DATE` and `NO_ZERO_IN_DATE`. A strict
mode changes what these three do. On a session without one, each stores a
value with a warning: `NULL` for a division by zero, a zero date, and
`0000-00-00` for a date with a zero month or day, such as `2020-00-01`. On a
session with one, they refuse a copy of a table that holds such a value, even
when the copy changes none of them. With the three taken out, a statement of
the plan stores `2020-00-01` as written. A session that already names a
strict mode is left as it is, and its error has no column in front. When the
plan ends, the session's mode is set back to what it was.

The server keeps the `sql_mode` of the session that defines a trigger, a
stored procedure, a stored function, an event, or a MariaDB package or package
body, and runs the body under it each time. An `ALTER EVENT` that writes `DO`
stores the session's mode with the event too. An `ALTER PROCEDURE`, an `ALTER
FUNCTION` and an `ALTER EVENT` without `DO` keep the mode the object has. A
statement of the plan that stores the mode runs under the session's own mode,
as mysqldump writes each body, and the strict mode is set again after it,
whether the statement succeeds or fails. So an object that states no mode
keeps the mode the session had, and a later insert from the application's
loose session runs such a trigger as it would without the strict session. An
object that carries a mode is created under it; see
[Stored program SQL modes](#stored-program-sql-modes).

The window reads each statement by the rules of the session that sends it.
The session's `sql_mode` decides whether a backslash escapes the next
character in a string (`NO_BACKSLASH_ESCAPES`), whether `"..."` is a name
(`ANSI_QUOTES`), and on MariaDB whether `[...]` is a name (`MSSQL`). The other
rules were measured on MySQL 8.4 and MariaDB 11.8 under a UTF-8 client
character set (`utf8mb4`, `utf8mb3` or `utf8`). A loose session whose client
character set is another one, from a `charset` or `collation` parameter of
the URL or from the server's default, reads the same bytes by other rules, so
the plan is refused before the window opens. Connect with `utf8mb4`, as
`charset=utf8mb4` in the URL does, or give the session a strict `sql_mode`,
which needs no window. The rules:

- a `#` or `-- ` comment ends at a line feed, never at a carriage return
  alone;
- a backslash in a backtick-quoted name is a character;
- `$` is a name character. On MySQL the one dollar-quoted string is the
  source of a routine that names a `LANGUAGE` other than `SQL`, right after
  its `AS`, which MySQL 26.10 reads and MySQL 8.4 refuses;
- a name may begin with digits, as `1other` does;
- a character outside ASCII is a name character, so `--` followed by a
  no-break space opens no comment;
- a keyword is matched in ASCII letters of either case, so `ſET`, with a
  long s, is a name.

A `DEFINER` clause may follow `CREATE` or `ALTER`. Its host is a quoted name,
or else the bytes after the `@` that the server reads as a host: ASCII letters
and digits, `.`, `_`, `$`, and any byte outside ASCII. So `app@localhost.localdomain`
and `app@$` both name a host. On MariaDB, a `SET STATEMENT ... FOR` is read as
the statement after `FOR`. The text of an executable comment the server runs
is part of the statement: `/*! ... */`, a `/*!NNNNN ... */` comment gated on a
version no later than the server's, and on MariaDB `/*M! ... */`.

A statement the window cannot read is refused, and the whole plan is read
before any of it is sent, so nothing of the plan runs. The window cannot read
a `CREATE` or `ALTER` whose words it cannot follow to a kind of object it
knows, or a statement whose executable comment has a version of seven or more
digits, holds another comment, does not close, or leaves a string, a quoted
name or a line comment open where the comment ends.

Migration files run under the session's mode as written, since a file may
depend on it. To change a column that a row no longer fits, update or delete
those rows first, in a migration of their own or by hand.

## Making a column NOT NULL

A plan that makes an existing column `NOT NULL` writes `MODIFY COLUMN` with
the whole new definition. What the server does with a row that holds `NULL`
depends on the session's SQL mode:

- Under strict SQL mode, the default on both servers, the statement fails:
  MySQL answers error 1138 and MariaDB error 1265, and the row keeps its `NULL`.
  A plan that `schema apply` runs always takes a strict mode; see
  [A session without a strict SQL mode](#a-session-without-a-strict-sql-mode).
- A migration file runs under the session's mode. Without
  `STRICT_TRANS_TABLES`, both servers apply the statement and rewrite the
  `NULL` to the type's zero value, such as `0` or the empty string, with a
  warning. A `DEFAULT` in the same `MODIFY` is not what they write.

The safety report lists the statement as a warning for both reasons. Update
the `NULL` rows in a migration of their own first. A `MODIFY` that repeats
`NOT NULL` for a column that already has it, because its type or default
changed, is judged by that change instead.

## TiDB

TiDB speaks the MySQL protocol, so a `mysql://` URL reaches it and the dialect
is `mysql`. Ptah recognizes the server by its version string, such as
`8.0.11-TiDB-v8.5.8`, and plans with the `TiDB75` capability preset. Support is
best effort: the integration suite runs a small set of tests on TiDB 8.5, and
the [support matrix](../support-matrix/) has no line for it. Use TiDB 7.5 or
later.

Reading, planning, applying and cleaning a schema, drift, and migrations with a
dev or shadow database work for tables, indexes, foreign keys, views and
generated columns. These rules differ from MySQL:

- TiDB has no stored routines, triggers or events, so a read needs no privilege
  on them.
- A `CHECK` exists only where the global variable `tidb_enable_check_constraint`
  is on. While it is off, TiDB drops the clause, and Ptah leaves the constraint
  out of the plan with a warning.
- An index that keeps its name is dropped and created in two statements. TiDB
  refuses both in one `ALTER TABLE`. It also refuses to drop an index that a
  foreign key uses, so drop and add the foreign key in migrations of their own.
- TiDB stores some definitions in another form than the one you write, and each
  plan then changes the object again. Write the stored form in the schema: a key
  part without `DESC`, an integer without `ZEROFILL`, and in a view an explicit
  `JOIN` in place of a comma, `CAST(a AS CHAR(20) CHARSET utf8mb4)` in place of
  `CAST(a AS CHAR)`, and no hexadecimal or exponent literal and no `LIKE ...
  ESCAPE`.
- A change of a table's collation needs two runs. The first one changes the
  table, and the second one its columns.
- `AUTO_RANDOM`, TTL, placement policies, `NONCLUSTERED` keys and sequences are
  not modeled. An inspection names each one it leaves out, so add it to the
  inspected schema yourself before you build another database from it. A global
  temporary table is read as an ordinary one.
- The cleanup of a database takes no table locks, because TiDB ignores `LOCK
  TABLES`. Stop other sessions that change the schema before you run it, and turn
  off `CACHE` on a cached table, which TiDB does not drop.
- A check before a migration runs in an ordinary transaction that is rolled back,
  because TiDB has no read-only one. A check that calls `NEXTVAL` or `SETVAL` is
  refused, because a rollback does not take a sequence back.
- Run one migration or plan at a time on a server. TiDB keeps the advisory locks
  in a table, and two runs can end with `pessimistic lock retry limit reached`,
  also on different databases.
- TiDB refuses to change a primary key and to add `AUTO_INCREMENT` to a column.
  The plan holds the statement, and the server stops it.
- A migration that names an account, such as `GRANT SELECT ON t TO app`, is
  refused on a dev database. TiDB has no `APPLICABLE_ROLES` view, so Ptah cannot
  tell that account from its own.

## Online DDL for large tables

For large tables, `ptah migrations up` and `down` can route `ALTER TABLE`
through gh-ost or pt-online-schema-change. Both tools use their own
connections, so the default `--tx-mode file` refuses a statement that
might go to a tool. Put `-- +ptah no_transaction` in each affected up
and down file, or run with `--tx-mode none`.

```sql
-- +ptah no_transaction
-- +ptah online_ddl_tool=ghost
ALTER TABLE users ADD COLUMN bio TEXT;
```

You can also configure automatic routing in `ptah.yaml`. With
`online_ddl.tool` set, **every** file with an eligible `ALTER TABLE`
needs the same transaction setting, even on an empty table. Ptah checks
the transaction mode before it estimates the row count. To keep file
mode, put `-- +ptah online_ddl_tool=none` in that file to run a plain
`ALTER TABLE`.

```yaml
online_ddl:
  tool: ghost
  threshold_rows: 1000000
```

On MySQL 8 and later, Ptah reads an uncached row estimate for routing.
If the count falls below the threshold, the log states both values.
Project-supplied `online_ddl.args` require `--allow-config-exec`.

Comments between the keywords or around the table name do not change routing.
With an explicit tool directive, an unreadable target or missing clause stops the
migration. With `--format json`, tool output goes to standard error. With `--log-format json`,
each line becomes a log record.

Ptah refuses an `ALTER TABLE` routed to gh-ost if it adds a primary or unique
key, including a key declared inline on a column. gh-ost can skip rows that
violate the new key. Use `-- +ptah online_ddl_tool=none` to let the database
apply and validate the statement directly.

A tool-routed migration runs on the tool's own connections and is not atomic:
keep online-DDL migrations minimal, ideally one `ALTER` per file. The
`online_ddl` keys, including `fallback` and `args`, are listed in
[Configuration](../../reference/configuration/).

## Next steps

- Which release lines are declared and at what support level: [Database support matrix](../support-matrix/).
- Capability keys per dialect: [Capabilities](../../reference/capabilities/).
- The `online_ddl` keys and every other configuration key: [Configuration](../../reference/configuration/).
