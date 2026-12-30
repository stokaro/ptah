package devclean_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/internal/devclean"
)

func TestReplayGuardPostgresFamily_HappyPath(t *testing.T) {
	guard := devclean.NewReplayGuard(catalog.ServerInfo{
		Dialect: platform.Postgres,
		Schema:  "public",
	}, devclean.ReplayRealmDatabase)
	tests := []struct {
		name      string
		statement string
	}{
		{
			name:      "schema qualified table",
			statement: `CREATE TABLE archive.users (id bigint PRIMARY KEY)`,
		},
		{
			name:      "database extension",
			statement: `CREATE EXTENSION IF NOT EXISTS citext`,
		},
		{
			name:      "copy into managed table",
			statement: `COPY public.users FROM STDIN`,
		},
		{
			name:      "drop local foreign table",
			statement: `DROP FOREIGN TABLE app.remote_users`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := guard.ValidateStatement(test.statement)
			c.Assert(err, qt.IsNil)
		})
	}
}

func TestReplayGuardPostgresFamily_FailurePath(t *testing.T) {
	guard := devclean.NewReplayGuard(catalog.ServerInfo{
		Dialect: platform.Postgres,
		Schema:  "public",
	}, devclean.ReplayRealmDatabase)
	tests := []struct {
		name      string
		statement string
		wantErr   string
	}{
		{
			name:      "role",
			statement: `CREATE ROLE app_user`,
			wantErr:   `postgres migration replay rejects CREATE ROLE .*`,
		},
		{
			name:      "alter system",
			statement: `ALTER SYSTEM SET work_mem = '64MB'`,
			wantErr:   `postgres migration replay rejects ALTER SYSTEM .*`,
		},
		{
			name:      "copy program",
			statement: `COPY public.users TO PROGRAM 'cat > /tmp/users'`,
			wantErr:   `postgres migration replay rejects external COPY .*`,
		},
		{
			name:      "copy file",
			statement: `COPY public.users TO '/tmp/users'`,
			wantErr:   `postgres migration replay rejects external COPY .*`,
		},
		{
			name:      "event trigger",
			statement: `CREATE EVENT TRIGGER ddl_watch ON ddl_command_end EXECUTE FUNCTION watch_ddl()`,
			wantErr:   `postgres migration replay rejects CREATE EVENT .*`,
		},
		{
			name:      "foreign data wrapper",
			statement: `CREATE FOREIGN DATA WRAPPER remote_db`,
			wantErr:   `postgres migration replay rejects CREATE FOREIGN .*`,
		},
		{
			name:      "temporary table",
			statement: `CREATE TEMP TABLE users (id bigint)`,
			wantErr:   `postgres migration replay rejects TEMP object .*`,
		},
		{
			name:      "session authorization",
			statement: `SET SESSION AUTHORIZATION admin`,
			wantErr:   `postgres migration replay rejects SET SESSION AUTHORIZATION .*`,
		},
		{
			name:      "function definition",
			statement: `CREATE FUNCTION public.answer() RETURNS integer LANGUAGE SQL AS $$ SELECT 42 $$`,
			wantErr:   `postgres migration replay rejects CREATE routine definition .*`,
		},
		{
			name:      "anonymous block",
			statement: `DO $$ BEGIN UPDATE public.users SET active = true; END $$`,
			wantErr:   `postgres migration replay rejects DO sublanguage .*`,
		},
		{
			name:      "procedure call",
			statement: `CALL public.refresh_materialized_data()`,
			wantErr:   `postgres migration replay rejects CALL sublanguage .*`,
		},
		{
			name:      "search path mutation",
			statement: `SET search_path TO pg_catalog`,
			wantErr:   `postgres migration replay rejects SET search_path .*`,
		},
		{
			name:      "foreign table",
			statement: `CREATE FOREIGN TABLE public.remote_users (id bigint) SERVER remote_srv`,
			wantErr:   `postgres migration replay rejects CREATE FOREIGN .*`,
		},
		{
			name:      "foreign schema import",
			statement: `IMPORT FOREIGN SCHEMA remote FROM SERVER remote_srv INTO public`,
			wantErr:   `postgres migration replay rejects IMPORT FOREIGN SCHEMA .*`,
		},
		{
			name:      "alter foreign table",
			statement: `ALTER FOREIGN TABLE app.remote_users ADD COLUMN label text`,
			wantErr:   `postgres migration replay rejects ALTER FOREIGN .*`,
		},
		{
			name:      "cte select into protected namespace",
			statement: `WITH source AS (SELECT 1 AS id) SELECT id INTO pg_catalog.ptah_leak FROM source`,
			wantErr:   `postgres migration replay rejects protected namespace "pg_catalog" mutation .*`,
		},
		{
			name: "select into protected namespace past a CYCLE column named cycle",
			statement: `WITH RECURSIVE source (id) AS (SELECT 1) CYCLE id SET seen USING cycle ` +
				`SELECT id INTO information_schema.ptah_leak FROM source`,
			wantErr: `postgres migration replay rejects protected namespace "information_schema" mutation .*`,
		},
		{
			name: "select into protected namespace past a SEARCH column named set",
			statement: `WITH RECURSIVE source (id) AS (SELECT 1) SEARCH DEPTH FIRST BY id SET set ` +
				`SELECT id INTO information_schema.ptah_leak FROM source`,
			wantErr: `postgres migration replay rejects protected namespace "information_schema" mutation .*`,
		},
		{
			name:      "drop second aggregate in protected namespace",
			statement: `DROP AGGREGATE app.keep(integer), pg_catalog.ptah_leak(integer)`,
			wantErr:   `postgres migration replay rejects protected namespace "pg_catalog" mutation .*`,
		},
		{
			name:      "drop second collation in protected namespace",
			statement: `DROP COLLATION app.keep, pg_catalog.ptah_leak`,
			wantErr:   `postgres migration replay rejects protected namespace "pg_catalog" mutation .*`,
		},
		{
			name:      "drop second conversion in protected namespace",
			statement: `DROP CONVERSION app.keep, pg_catalog.ptah_leak`,
			wantErr:   `postgres migration replay rejects protected namespace "pg_catalog" mutation .*`,
		},
		{
			name:      "drop second domain in protected namespace",
			statement: `DROP DOMAIN app.keep, pg_catalog.ptah_leak`,
			wantErr:   `postgres migration replay rejects protected namespace "pg_catalog" mutation .*`,
		},
		{
			name:      "drop second foreign table in protected namespace",
			statement: `DROP FOREIGN TABLE app.keep, pg_catalog.ptah_leak`,
			wantErr:   `postgres migration replay rejects protected namespace "pg_catalog" mutation .*`,
		},
		{
			name:      "drop second function in protected namespace",
			statement: `DROP FUNCTION app.keep(integer), pg_catalog.ptah_leak(integer)`,
			wantErr:   `postgres migration replay rejects protected namespace "pg_catalog" mutation .*`,
		},
		{
			name:      "drop second index in protected namespace",
			statement: `DROP INDEX app.keep, pg_catalog.ptah_leak`,
			wantErr:   `postgres migration replay rejects protected namespace "pg_catalog" mutation .*`,
		},
		{
			name:      "drop second materialized view in protected namespace",
			statement: `DROP MATERIALIZED VIEW app.keep, pg_catalog.ptah_leak`,
			wantErr:   `postgres migration replay rejects protected namespace "pg_catalog" mutation .*`,
		},
		{
			name:      "drop second operator in protected namespace",
			statement: `DROP OPERATOR app.=== (integer, integer), pg_catalog.=== (integer, integer)`,
			wantErr:   `postgres migration replay rejects protected namespace "pg_catalog" mutation .*`,
		},
		{
			name:      "drop second procedure in protected namespace",
			statement: `DROP PROCEDURE app.keep(integer), pg_catalog.ptah_leak(integer)`,
			wantErr:   `postgres migration replay rejects protected namespace "pg_catalog" mutation .*`,
		},
		{
			name:      "drop second routine in protected namespace",
			statement: `DROP ROUTINE app.keep(integer), pg_catalog.ptah_leak(integer)`,
			wantErr:   `postgres migration replay rejects protected namespace "pg_catalog" mutation .*`,
		},
		{
			name:      "drop second schema in protected namespace",
			statement: `DROP SCHEMA app, pg_catalog`,
			wantErr:   `postgres migration replay rejects protected namespace "pg_catalog" mutation .*`,
		},
		{
			name:      "drop second sequence in protected namespace",
			statement: `DROP SEQUENCE app.keep, pg_catalog.ptah_leak`,
			wantErr:   `postgres migration replay rejects protected namespace "pg_catalog" mutation .*`,
		},
		{
			name:      "drop second statistics in protected namespace",
			statement: `DROP STATISTICS app.keep, pg_catalog.ptah_leak`,
			wantErr:   `postgres migration replay rejects protected namespace "pg_catalog" mutation .*`,
		},
		{
			name:      "drop second type in protected namespace",
			statement: `DROP TYPE app.keep, pg_catalog.ptah_leak`,
			wantErr:   `postgres migration replay rejects protected namespace "pg_catalog" mutation .*`,
		},
		{
			name:      "drop second view in protected namespace",
			statement: `DROP VIEW app.keep, pg_catalog.ptah_leak`,
			wantErr:   `postgres migration replay rejects protected namespace "pg_catalog" mutation .*`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := guard.ValidateStatement(test.statement)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

func TestReplayGuardMySQLFamily_HappyPath(t *testing.T) {
	guard := devclean.NewReplayGuard(catalog.ServerInfo{
		Dialect: platform.MySQL,
		Schema:  "ptah_dev",
	}, devclean.ReplayRealmDatabase)
	tests := []struct {
		name      string
		statement string
	}{
		{
			name:      "qualified table",
			statement: "CREATE TABLE `ptah_dev`.`users` (id bigint PRIMARY KEY)",
		},
		{
			name:      "qualified index target",
			statement: "CREATE UNIQUE INDEX `users_email` ON `ptah_dev`.`users` (`email`)",
		},
		{
			name:      "qualified update target",
			statement: "UPDATE `ptah_dev`.`users` SET `active` = 1",
		},
		{
			name:      "insert with table modifier",
			statement: "INSERT INTO TABLE `ptah_dev`.`users` VALUES (1)",
		},
		{
			name:      "table named temp",
			statement: "CREATE TABLE `ptah_dev`.`temp` (id bigint)",
		},
		{
			name:      "ordinary block comment",
			statement: "/* migration metadata */ CREATE TABLE comments (id bigint)",
		},
		{
			name:      "executable marker in string",
			statement: "INSERT INTO comments VALUES ('/*! CREATE USER escaped */')",
		},
		{
			name:      "definer view without stored body",
			statement: "CREATE DEFINER = CURRENT_USER VIEW active_users AS SELECT id FROM users WHERE active = 1",
		},
		{
			// A planned trigger swap (stokaro/ptah#4014): the lock ends with
			// the replay session and names only the dev database.
			name:      "lock tables in the dev database",
			statement: "LOCK TABLES `users` WRITE, `ptah_dev`.`orders` AS o READ LOCAL",
		},
		{
			name:      "unlock tables",
			statement: "UNLOCK TABLES",
		},
		{
			name:      "table as select with engine column",
			statement: "CREATE TABLE copied_users AS SELECT engine FROM users",
		},
		{
			name:      "local update with leading cte",
			statement: "WITH source AS (SELECT 1 AS id) UPDATE ptah_dev.users SET active = 1",
		},
		{
			name:      "local multi-table update",
			statement: "UPDATE ptah_dev.users AS users, ptah_dev.audit AS audit SET users.active = 1",
		},
		{
			name:      "local multi-table drop",
			statement: "DROP TABLE ptah_dev.users, ptah_dev.audit",
		},
		{
			name:      "client character set in the UTF-8 family",
			statement: "SET NAMES utf8mb4 COLLATE utf8mb4_0900_ai_ci, character_set_client = 'utf8mb4'",
		},
		{
			name:      "session variables",
			statement: "SET SESSION max_statement_time = 1, @@session.sql_mode = 'ANSI_QUOTES', @@local.autocommit = 1",
		},
		{
			name:      "local write a SET STATEMENT runs",
			statement: "SET STATEMENT max_statement_time=0 FOR INSERT INTO users VALUES (1)",
		},
		{
			name:      "local update a SET STATEMENT runs that names a column global",
			statement: "SET STATEMENT max_statement_time=0 FOR UPDATE users SET active = 1, global = 2",
		},
		{
			name:      "local delete an ANALYZE runs",
			statement: "ANALYZE FORMAT=JSON DELETE FROM users WHERE id = 1",
		},
		{
			name:      "table maintenance",
			statement: "ANALYZE NO_WRITE_TO_BINLOG TABLE users",
		},
		{
			name:      "replaced table",
			statement: "CREATE OR REPLACE TABLE users_copy (id bigint)",
		},
		{
			name:      "online table change",
			statement: "ALTER ONLINE TABLE users ADD COLUMN nickname varchar(10)",
		},
		{
			name:      "name with a long s",
			statement: "UPDATE users SET \u017fet = 1",
		},
		{
			name:      "local table named with a leading digit",
			statement: "INSERT INTO ptah_dev.1t VALUES (1)",
		},
		{
			name: "local multi-table rename",
			statement: "RENAME TABLE ptah_dev.users TO ptah_dev.users_old, " +
				"ptah_dev.audit TO ptah_dev.audit_old",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := guard.ValidateStatement(test.statement)
			c.Assert(err, qt.IsNil)
		})
	}
}

// TestReplayGuardServerDatabases_HappyPath is a replay on a whole MySQL or
// MariaDB server the operator named as the dev server, with a URL naming no
// database (stokaro/ptah#3789): every user database there is the run's, so
// databases are created, changed and dropped, and any of them is written.
func TestReplayGuardServerDatabases_HappyPath(t *testing.T) {
	guard := devclean.NewReplayGuard(catalog.ServerInfo{
		Dialect:     platform.MariaDB,
		WholeServer: true,
	}, devclean.ReplayRealmServerDatabases)
	tests := []struct {
		name      string
		statement string
	}{
		{name: "create a database", statement: "CREATE DATABASE app"},
		{name: "create a schema if absent", statement: "CREATE SCHEMA IF NOT EXISTS `audit` DEFAULT CHARACTER SET utf8mb4"},
		{name: "change a database", statement: "ALTER DATABASE app CHARACTER SET latin1"},
		{name: "drop a database", statement: "DROP DATABASE IF EXISTS app"},
		{name: "a table in a database", statement: "CREATE TABLE app.t (id int PRIMARY KEY)"},
		{name: "a key into another database", statement: "ALTER TABLE audit.x ADD CONSTRAINT x_t FOREIGN KEY (t_id) REFERENCES app.t (id)"},
		{name: "rows in another database", statement: "INSERT INTO audit.x (id) VALUES (1)"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(guard.ValidateStatement(test.statement), qt.IsNil)
		})
	}
}

// TestReplayGuardServerDatabases_FailurePath refuses on a dev server what
// outlives the cleanup, which drops databases and nothing else: a user, a
// role, a privilege, a stored body, a server setting.
func TestReplayGuardServerDatabases_FailurePath(t *testing.T) {
	guard := forSession(qt.New(t), devclean.NewReplayGuard(catalog.ServerInfo{
		Dialect:     platform.MySQL,
		WholeServer: true,
	}, devclean.ReplayRealmServerDatabases))
	tests := []struct {
		name      string
		statement string
		wantErr   string
	}{
		{name: "a user", statement: "CREATE USER 'app'@'%'", wantErr: `mysql migration replay rejects CREATE USER .*`},
		{name: "a role", statement: "CREATE ROLE reader", wantErr: `mysql migration replay rejects CREATE ROLE .*`},
		{name: "a privilege", statement: "GRANT SELECT ON app.* TO reader", wantErr: `mysql migration replay rejects privilege or role mutation .*`},
		{
			name:      "a stored body",
			statement: "CREATE PROCEDURE app.p() BEGIN SELECT 1; END",
			wantErr:   `mysql migration replay rejects CREATE executable stored body .*`,
		},
		{name: "a server setting", statement: "SET GLOBAL max_connections = 10", wantErr: `mysql migration replay rejects global or persistent SET .*`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(guard.ValidateStatement(test.statement), qt.ErrorMatches, test.wantErr)
		})
	}
}

// The refusals the review spellings receive, and the trigger they define.
const (
	reviewTrigger     = " TRIGGER tr AFTER INSERT ON users FOR EACH ROW INSERT INTO other.t VALUES (88)"
	storedBody        = `mysql migration replay rejects CREATE executable stored body .*`
	executableComment = `mysql migration replay rejects executable comment .*`
	clientCharset     = `mysql migration replay rejects client character set change .*`
	globalSet         = `mysql migration replay rejects global or persistent SET .*`
)

func TestReplayGuardMySQLFamily_FailurePath(t *testing.T) {
	guard := forSession(qt.New(t), devclean.NewReplayGuard(catalog.ServerInfo{
		Dialect: platform.MySQL,
		Schema:  "ptah_dev",
	}, devclean.ReplayRealmDatabase))
	tests := []struct {
		name      string
		statement string
		wantErr   string
	}{
		{
			name:      "switch database",
			statement: "USE production",
			wantErr:   `mysql migration replay rejects USE .*`,
		},
		{
			name:      "database",
			statement: "CREATE DATABASE production",
			wantErr:   `mysql migration replay rejects CREATE DATABASE .*`,
		},
		{
			name:      "temporary table",
			statement: "CREATE TEMPORARY TABLE users (id bigint)",
			wantErr:   `mysql migration replay rejects TEMP object .*`,
		},
		{
			name:      "cross database table",
			statement: "CREATE TABLE production.users (id bigint)",
			wantErr:   `mysql migration replay rejects cross-database target "production.users" .*`,
		},
		{
			name:      "cross database index target",
			statement: "CREATE INDEX users_email ON production.users (email)",
			wantErr:   `mysql migration replay rejects cross-database target "production.users" .*`,
		},
		{
			name:      "cross database update",
			statement: "UPDATE production.users SET active = 1",
			wantErr:   `mysql migration replay rejects cross-database target "production.users" .*`,
		},
		{
			name:      "global set",
			statement: "SET GLOBAL sql_mode = 'STRICT_ALL_TABLES'",
			wantErr:   `mysql migration replay rejects global or persistent SET .*`,
		},
		{
			name:      "role grant",
			statement: "GRANT app_role TO app_user",
			wantErr:   `mysql migration replay rejects privilege or role mutation .*`,
		},
		{
			name:      "object grant",
			statement: "GRANT SELECT ON `ptah_dev`.`users` TO `reader`@`%`",
			wantErr:   `mysql migration replay rejects privilege or role mutation .*`,
		},
		{
			name:      "object revoke",
			statement: "REVOKE SELECT ON `ptah_dev`.`users` FROM `reader`@`%`",
			wantErr:   `mysql migration replay rejects privilege or role mutation .*`,
		},
		{
			name:      "prepared statement",
			statement: "PREPARE replay_stmt FROM 'DROP DATABASE production'",
			wantErr:   `mysql migration replay rejects prepared statement .*`,
		},
		{
			name:      "stored procedure call",
			statement: "CALL production.rotate_users()",
			wantErr:   `mysql migration replay rejects CALL sublanguage .*`,
		},
		{
			name:      "load data",
			statement: "LOAD DATA INFILE '/tmp/users.csv' INTO TABLE production.users",
			wantErr:   `mysql migration replay rejects LOAD external data operation .*`,
		},
		{
			name:      "load XML",
			statement: "LOAD XML INFILE '/tmp/users.xml' INTO TABLE production.users",
			wantErr:   `mysql migration replay rejects LOAD external data operation .*`,
		},
		{
			name:      "lock tables in another database",
			statement: "LOCK TABLES `ptah_dev`.`users` WRITE, `production`.`users` WRITE",
			wantErr:   `mysql migration replay rejects cross-database target "production.users" .*`,
		},
		{
			name:      "lock table in another database",
			statement: "LOCK TABLE production.users READ",
			wantErr:   `mysql migration replay rejects cross-database target "production.users" .*`,
		},
		{
			name:      "alter instance",
			statement: "ALTER INSTANCE ROTATE INNODB MASTER KEY",
			wantErr:   `mysql migration replay rejects ALTER INSTANCE .*`,
		},
		{
			name:      "flush",
			statement: "FLUSH PRIVILEGES",
			wantErr:   `mysql migration replay rejects FLUSH .*`,
		},
		{
			name:      "rename destination",
			statement: "RENAME TABLE ptah_dev.users TO production.users",
			wantErr:   `mysql migration replay rejects cross-database target "production.users" .*`,
		},
		{
			name:      "alter table rename destination",
			statement: "ALTER TABLE ptah_dev.users RENAME TO production.users",
			wantErr:   `mysql migration replay rejects cross-database target "production.users" .*`,
		},
		{
			name:      "insert table modifier into another database",
			statement: "INSERT INTO TABLE production.users VALUES (1)",
			wantErr:   `mysql migration replay rejects cross-database target "production.users" .*`,
		},
		{
			name:      "outfile",
			statement: "SELECT * FROM users INTO OUTFILE '/tmp/users'",
			wantErr:   `mysql migration replay rejects external file operation .*`,
		},
		{
			name:      "native function",
			statement: "CREATE FUNCTION sys_exec RETURNS integer SONAME 'lib_mysqludf_sys.so'",
			wantErr:   `mysql migration replay rejects CREATE executable stored body .*`,
		},
		{
			name:      "event body",
			statement: "CREATE EVENT `ptah_dev`.`prune_users` ON SCHEDULE EVERY 1 DAY DO DELETE FROM users",
			wantErr:   `mysql migration replay rejects CREATE executable stored body .*`,
		},
		{
			name:      "trigger body that writes another database",
			statement: "CREATE TRIGGER users_audit AFTER INSERT ON users FOR EACH ROW INSERT INTO other.audit VALUES (NEW.id)",
			wantErr:   `mysql migration replay rejects CREATE executable stored body with cross-database target "other.audit" .*`,
		},
		{
			name:      "procedure body",
			statement: "CREATE PROCEDURE rebuild_users() BEGIN DELETE FROM users; END",
			wantErr:   `mysql migration replay rejects CREATE executable stored body .*`,
		},
		{
			name:      "definer trigger body",
			statement: "CREATE DEFINER = 'migration'@'localhost' TRIGGER users_audit AFTER INSERT ON users FOR EACH ROW INSERT INTO audit VALUES (NEW.id)",
			wantErr:   `mysql migration replay rejects CREATE executable stored body .*`,
		},
		{
			name:      "alter event body",
			statement: "ALTER EVENT prune_users DO DELETE FROM users",
			wantErr:   `mysql migration replay rejects ALTER executable stored body .*`,
		},
		{
			name:      "definer function with a dotted host",
			statement: "CREATE DEFINER=app@localhost.localdomain FUNCTION f() RETURNS INT READS SQL DATA RETURN (SELECT COUNT(*) FROM other.t)",
			wantErr:   `mysql migration replay rejects CREATE executable stored body .*`,
		},
		{
			name:      "definer trigger with an empty host",
			statement: "CREATE DEFINER=app@ TRIGGER users_audit AFTER INSERT ON users FOR EACH ROW DELETE FROM other.t",
			wantErr:   `mysql migration replay rejects CREATE executable stored body .*`,
		},
		{
			name:      "event a definer alters",
			statement: "ALTER DEFINER=app@localhost EVENT prune_users DO DELETE FROM other.t",
			wantErr:   `mysql migration replay rejects ALTER executable stored body .*`,
		},
		{
			// A migration can set NO_BACKSLASH_ESCAPES on the session, which
			// reads 'a\' as a whole string and finds a function. The default
			// rule reads on past the quote and finds no kind of object.
			name:      "definer read without backslash escapes",
			statement: `CREATE DEFINER='a\'@'%' FUNCTION f() RETURNS INT READS SQL DATA RETURN (SELECT COUNT(*) FROM other.t)`,
			wantErr:   `mysql migration replay rejects CREATE statement whose object kind cannot be read .*`,
		},
		// The spellings below were measured on MySQL 8.4.13 and MariaDB
		// 11.8.9: each runs on the server and does what its refusal names.
		{name: "definer host that is a dollar sign", statement: "CREATE DEFINER=root@$" + reviewTrigger, wantErr: storedBody},
		{name: "definer host ending in a dollar sign", statement: "CREATE DEFINER=root@x.$" + reviewTrigger, wantErr: storedBody},
		{name: "definer host of a digit and a dollar sign", statement: "CREATE DEFINER=root@1$" + reviewTrigger, wantErr: storedBody},
		{name: "definer host starting with a dollar sign", statement: "CREATE DEFINER=root@$.x" + reviewTrigger, wantErr: storedBody},
		{name: "definer host of two dollar signs", statement: "CREATE DEFINER=root@$$" + reviewTrigger, wantErr: storedBody},
		{name: "function with a dollar sign host", statement: "CREATE DEFINER=root@$ FUNCTION f() RETURNS INT READS SQL DATA RETURN (SELECT COUNT(*) FROM other.t)", wantErr: storedBody},
		{name: "event with a dollar sign host", statement: "CREATE DEFINER=root@$ EVENT e ON SCHEDULE EVERY 1 DAY DO DELETE FROM other.t", wantErr: storedBody},
		{name: "event with a dollar sign user", statement: "CREATE DEFINER=$@h EVENT e ON SCHEDULE EVERY 1 SECOND DO DELETE FROM other.t", wantErr: storedBody},
		{name: "function behind a carriage return in a hash comment",
			statement: "CREATE #\rX\nFUNCTION f() RETURNS INT MODIFIES SQL DATA BEGIN DELETE FROM other.t; RETURN 1; END", wantErr: storedBody},
		{name: "trigger behind a carriage return in a dash comment", statement: "CREATE -- \rX\n" + reviewTrigger[1:], wantErr: storedBody},
		{name: "procedure behind a carriage return in a hash comment", statement: "CREATE #\rX\nPROCEDURE p() DELETE FROM other.t", wantErr: storedBody},
		{name: "event body behind a carriage return in a hash comment", statement: "ALTER #\rX\nEVENT e DO DELETE FROM other.t",
			wantErr: `mysql migration replay rejects ALTER executable stored body .*`},
		{name: "trigger behind a backslash in a quoted host", statement: "CREATE DEFINER=root@`h\\`" + reviewTrigger + " -- `\n", wantErr: storedBody},
		{name: "kind it does not know", statement: "CREATE LIBRARY lib LANGUAGE JAVASCRIPT AS 'export function f() {}'",
			wantErr: `mysql migration replay rejects CREATE statement whose object kind cannot be read .*`},
		{name: "update target behind a backslash in a quoted alias", statement: "UPDATE users AS `a\\` JOIN other.t ON 1=1 SET other.t.id = other.t.id + 1000 -- `",
			wantErr: `mysql migration replay rejects cross-database target "other.t" .*`},
		{name: "update target behind an alias spelled with a long s", statement: "UPDATE users ſET JOIN other.t ON 1=1 SET other.t.id = other.t.id + 1000",
			wantErr: `mysql migration replay rejects cross-database target "other.t" .*`},
		{name: "update target behind a table spelled with a dotless i", statement: "UPDATE ıgnore JOIN other.t ON 1=1 SET other.t.id = other.t.id + 1000",
			wantErr: `mysql migration replay rejects cross-database target "other.t" .*`},
		{name: "database named with a leading digit", statement: "INSERT INTO 1other.t VALUES (1)",
			wantErr: `mysql migration replay rejects cross-database target "1other.t" .*`},
		{name: "table named with a leading digit", statement: "INSERT INTO other.1t VALUES (1)",
			wantErr: `mysql migration replay rejects cross-database target "other.1t" .*`},
		{name: "database named like a number in upper case", statement: "INSERT INTO 0Xab.t VALUES (1)",
			wantErr: `mysql migration replay rejects cross-database target "0Xab.t" .*`},
		{name: "executable comment behind a backslash in a quoted name", statement: "SELECT 1 AS `a\\`, /*!50000 (SELECT COUNT(*) FROM other.t) AS x, */ 2 AS `b`",
			wantErr: executableComment},
		{name: "executable comment a string hides only with backslash escapes",
			statement: "UPDATE users SET name = 'x\\' /*!50000 , active = (SELECT COUNT(*) FROM other.t) */ , email = '\\'", wantErr: executableComment},
		{name: "executable comment behind a double-quoted name", statement: `SELECT 'p\'q' AS "a\" , /*!50000 1 AS x, */ 'r' AS "z"`,
			wantErr: executableComment},
		{name: "executable comment behind a bracketed name", statement: "SELECT 1 AS [a'], /*!50000 (SELECT COUNT(*) FROM other.t) AS x, */ 'b' AS y",
			wantErr: executableComment},
		// MariaDB under MSSQL,NO_BACKSLASH_ESCAPES returns hidden = 2: only
		// the two modes together end both quotes before the comment.
		{name: "executable comment behind a bracketed name and a backslash", statement: "SELECT 1 AS [a'], 'x\\' AS c2, /*!50000 2 AS hidden, */ 'y' AS c3 -- '",
			wantErr: executableComment},
		{name: "executable comment behind a dash and a no-break space", statement: "SELECT 1 -- a, /*!50000 (SELECT COUNT(*) FROM other.t) AS x, */ 2 AS y FROM t2",
			wantErr: executableComment},
		{name: "executable comment behind a dash and a next line", statement: "SELECT 1 --\u0085a, /*!50000 (SELECT COUNT(*) FROM other.t) AS x, */ 2 AS y FROM t2",
			wantErr: executableComment},
		{name: "client character set by SET NAMES", statement: "SET NAMES latin1", wantErr: clientCharset},
		{name: "client character set in a list", statement: "SET @a = 1, NAMES latin1", wantErr: clientCharset},
		{name: "client character set by SET CHARSET", statement: "SET CHARSET latin1", wantErr: clientCharset},
		{name: "client character set by SET CHARACTER SET", statement: "SET CHARACTER SET gbk", wantErr: clientCharset},
		{name: "client character set the server defaults to", statement: "SET NAMES DEFAULT", wantErr: clientCharset},
		{name: "client character set by variable", statement: "SET character_set_client = gbk", wantErr: clientCharset},
		{name: "client character set by session variable", statement: "SET @@session.character_set_client = 'latin1'", wantErr: clientCharset},
		{name: "client character set by variable and :=", statement: "SET character_set_client := latin1", wantErr: clientCharset},
		{name: "client character set by session variable and :=", statement: "SET @@session.character_set_client := latin1", wantErr: clientCharset},
		{name: "global variable by prefix", statement: "SET @@global.max_connections = 152", wantErr: globalSet},
		{name: "global variable by prefix in upper case", statement: "SET @@GLOBAL.sql_mode = @@GLOBAL.sql_mode", wantErr: globalSet},
		{name: "global variable in a list", statement: "SET @a = 1, GLOBAL max_connections = 154", wantErr: globalSet},
		{name: "persisted variable by prefix", statement: "SET @@persist.max_connections = 155", wantErr: globalSet},
		{name: "persisted-only variable by prefix", statement: "SET @@persist_only.max_connections = 155", wantErr: globalSet},
		{name: "trigger a SET STATEMENT runs", statement: "SET STATEMENT max_statement_time=0 FOR CREATE" + reviewTrigger, wantErr: storedBody},
		{name: "trigger a SET STATEMENT runs after a FOR in its value",
			statement: "SET STATEMENT lc_time_names=SUBSTRING('en_USx' FROM 1 FOR 5) FOR CREATE" + reviewTrigger, wantErr: storedBody},
		{name: "write a SET STATEMENT runs", statement: "SET STATEMENT max_statement_time=0 FOR INSERT INTO other.t VALUES (94)",
			wantErr: `mysql migration replay rejects cross-database target "other.t" .*`},
		{name: "global variable a SET STATEMENT sets", statement: "SET STATEMENT max_statement_time=0 FOR SET GLOBAL max_connections = 156", wantErr: globalSet},
		{name: "delete an ANALYZE runs", statement: "ANALYZE DELETE FROM other.t",
			wantErr: `mysql migration replay rejects cross-database target "other.t" .*`},
		{name: "insert an ANALYZE runs", statement: "ANALYZE INSERT INTO other.t SELECT 95",
			wantErr: `mysql migration replay rejects cross-database target "other.t" .*`},
		{name: "delete an ANALYZE with a format runs", statement: "ANALYZE FORMAT=JSON DELETE FROM other.t",
			wantErr: `mysql migration replay rejects cross-database target "other.t" .*`},
		{name: "ANALYZE a SET STATEMENT runs", statement: "SET STATEMENT max_statement_time=0 FOR ANALYZE DELETE FROM other.t",
			wantErr: `mysql migration replay rejects cross-database target "other.t" .*`},
		{
			name:      "version executable comment",
			statement: "/*!50000 CREATE USER escaped */",
			wantErr:   `mysql migration replay rejects executable comment .*`,
		},
		{
			name:      "body in an executable comment without a version",
			statement: "/*! CREATE FUNCTION f() RETURNS INT READS SQL DATA RETURN (SELECT COUNT(*) FROM other.t) */",
			wantErr:   `mysql migration replay rejects executable comment .*`,
		},
		{
			name: "trigger as mysqldump writes it",
			statement: "/*!50003 CREATE*/ /*!50017 DEFINER=`root`@`localhost`*/ /*!50003 TRIGGER users_audit " +
				"AFTER INSERT ON users FOR EACH ROW DELETE FROM other.t */",
			wantErr: `mysql migration replay rejects executable comment .*`,
		},
		{
			name:      "federated engine",
			statement: "CREATE TABLE remote_users (id bigint) ENGINE = FEDERATED CONNECTION = 'mysql://remote/users'",
			wantErr:   `mysql migration replay rejects FEDERATED storage engine .*`,
		},
		{
			name:      "cross database update with leading cte",
			statement: "WITH source AS (SELECT 1 AS id) UPDATE production.users SET active = 1",
			wantErr:   `mysql migration replay rejects cross-database target "production.users" .*`,
		},
		{
			name:      "second multi-table update target",
			statement: "UPDATE ptah_dev.users AS users, production.audit AS audit SET users.active = 1",
			wantErr:   `mysql migration replay rejects cross-database target "production.audit" .*`,
		},
		{
			name: "joined multi-table update target",
			statement: "UPDATE LOW_PRIORITY ptah_dev.users AS users " +
				"JOIN production.audit AS audit ON audit.id = users.id " +
				"SET users.active = 1",
			wantErr: `mysql migration replay rejects cross-database target "production.audit" .*`,
		},
		{
			name:      "second drop target",
			statement: "DROP TABLE ptah_dev.users, production.audit",
			wantErr:   `mysql migration replay rejects cross-database target "production.audit" .*`,
		},
		{
			name: "second rename source",
			statement: "RENAME TABLE ptah_dev.users TO ptah_dev.users_old, " +
				"production.audit TO ptah_dev.audit",
			wantErr: `mysql migration replay rejects cross-database target "production.audit" .*`,
		},
		{
			name: "second rename destination",
			statement: "RENAME TABLE ptah_dev.users TO ptah_dev.users_old, " +
				"ptah_dev.audit TO production.audit",
			wantErr: `mysql migration replay rejects cross-database target "production.audit" .*`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := guard.ValidateStatement(test.statement)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

func TestReplayGuardMariaDB_FailurePath(t *testing.T) {
	guard := devclean.NewReplayGuard(catalog.ServerInfo{
		Dialect: platform.MariaDB,
		Schema:  "ptah_dev",
	}, devclean.ReplayRealmDatabase)
	tests := []struct {
		name      string
		statement string
		wantErr   string
	}{
		{
			name:      "MariaDB executable comment",
			statement: "/*M!100100 CREATE USER escaped */",
			wantErr:   `mariadb migration replay rejects executable comment .*`,
		},
		{
			name:      "MariaDB executable comment without a version",
			statement: "/*M! CREATE PACKAGE BODY pkg PROCEDURE p() BEGIN DELETE FROM other.t; END; END */",
			wantErr:   `mariadb migration replay rejects executable comment .*`,
		},
		{
			name:      "package body",
			statement: "CREATE PACKAGE BODY pkg PROCEDURE p() BEGIN DELETE FROM other.t; END; END",
			wantErr:   `mariadb migration replay rejects CREATE executable stored body .*`,
		},
		{
			name:      "replaced package with a dotted definer host",
			statement: "CREATE OR REPLACE DEFINER=app@localhost.localdomain PACKAGE pkg PROCEDURE p(); END",
			wantErr:   `mariadb migration replay rejects CREATE executable stored body .*`,
		},
		{
			name:      "connect engine",
			statement: "CREATE TABLE remote_users (id bigint) ENGINE CONNECT TABLE_TYPE MYSQL",
			wantErr:   `mariadb migration replay rejects CONNECT storage engine .*`,
		},
		{
			name:      "package body with a dollar sign definer host",
			statement: "CREATE DEFINER=root@$ PACKAGE BODY pkg PROCEDURE p() BEGIN DELETE FROM other.t; END; END",
			wantErr:   `mariadb migration replay rejects CREATE executable stored body .*`,
		},
		{
			name:      "trigger a SET STATEMENT runs",
			statement: "SET STATEMENT max_statement_time=0 FOR CREATE TRIGGER tr AFTER INSERT ON users FOR EACH ROW INSERT INTO other.t VALUES (93)",
			wantErr:   `mariadb migration replay rejects CREATE executable stored body .*`,
		},
		{
			name:      "delete an ANALYZE runs",
			statement: "ANALYZE DELETE FROM other.t",
			wantErr:   `mariadb migration replay rejects cross-database target "other.t" .*`,
		},
		{
			name:      "executable comment behind a bracketed name",
			statement: "SELECT 1 AS [a'], /*!50000 (SELECT COUNT(*) FROM other.t) AS x, */ 'b' AS y",
			wantErr:   `mariadb migration replay rejects executable comment .*`,
		},
		{
			name:      "cross database update with leading cte",
			statement: "WITH source AS (SELECT 1 AS id) UPDATE production.users SET active = 1",
			wantErr:   `mariadb migration replay rejects cross-database target "production.users" .*`,
		},
		{
			name:      "second drop target",
			statement: "DROP TABLE ptah_dev.users, production.audit",
			wantErr:   `mariadb migration replay rejects cross-database target "production.audit" .*`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := guard.ValidateStatement(test.statement)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

func TestReplayGuardSQLServer_HappyPath(t *testing.T) {
	guard := devclean.NewReplayGuard(catalog.ServerInfo{
		Dialect: platform.SQLServer,
		Schema:  "dbo",
	}, devclean.ReplayRealmDatabase)
	tests := []struct {
		name      string
		statement string
	}{
		{
			name:      "schema qualified table",
			statement: "CREATE TABLE [tenant].[users] ([id] bigint PRIMARY KEY)",
		},
		{
			name:      "schema qualified index target",
			statement: "CREATE INDEX [users_email] ON [tenant].[users] ([email])",
		},
		{
			name:      "drop local function",
			statement: "DROP FUNCTION IF EXISTS [tenant].[answer]",
		},
		{
			name:      "drop local synonym",
			statement: "DROP SYNONYM IF EXISTS [tenant].[users]",
		},
		{
			name:      "drop local external table",
			statement: "DROP EXTERNAL TABLE IF EXISTS [tenant].[events]",
		},
		{
			name:      "check identity",
			statement: "DBCC CHECKIDENT ('tenant.users', RESEED, 0)",
		},
		{
			name:      "check table",
			statement: "DBCC CHECKTABLE ('tenant.users')",
		},
		{
			name:      "check constraints",
			statement: "DBCC CHECKCONSTRAINTS ('tenant.users')",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := guard.ValidateStatement(test.statement)
			c.Assert(err, qt.IsNil)
		})
	}
}

func TestReplayGuardSQLServer_FailurePath(t *testing.T) {
	guard := devclean.NewReplayGuard(catalog.ServerInfo{
		Dialect: platform.SQLServer,
		Schema:  "dbo",
	}, devclean.ReplayRealmDatabase)
	tests := []struct {
		name      string
		statement string
		wantErr   string
	}{
		{
			name:      "switch database",
			statement: "USE production",
			wantErr:   `sqlserver migration replay rejects USE .*`,
		},
		{
			name:      "check identity of another database",
			statement: "DBCC CHECKIDENT ('production.tenant.users', RESEED, 0)",
			wantErr:   `sqlserver migration replay rejects DBCC CHECKIDENT of "production.tenant.users" .*`,
		},
		{
			name:      "login",
			statement: "CREATE LOGIN app_user WITH PASSWORD = 'secret'",
			wantErr:   `sqlserver migration replay rejects CREATE LOGIN .*`,
		},
		{
			name:      "server role",
			statement: "CREATE SERVER ROLE operators",
			wantErr:   `sqlserver migration replay rejects CREATE SERVER .*`,
		},
		{
			name:      "temporary table",
			statement: "CREATE TABLE #users (id bigint)",
			wantErr:   `sqlserver migration replay rejects temporary object .*`,
		},
		{
			name:      "cross database table",
			statement: "CREATE TABLE [production].[dbo].[users] ([id] bigint)",
			wantErr:   `sqlserver migration replay rejects cross-database reference "production.dbo.users" .*`,
		},
		{
			name:      "remote execute",
			statement: "EXECUTE ('DROP TABLE users') AT production_server",
			wantErr:   `sqlserver migration replay rejects remote EXECUTE .*`,
		},
		{
			name:      "external table",
			statement: "CREATE EXTERNAL TABLE [tenant].[events] ([id] bigint) WITH (LOCATION = '/events')",
			wantErr:   `sqlserver migration replay rejects CREATE EXTERNAL TABLE .*`,
		},
		{
			name:      "synonym",
			statement: "CREATE SYNONYM [tenant].[users] FOR [production].[dbo].[users]",
			wantErr:   `sqlserver migration replay rejects CREATE SYNONYM .*`,
		},
		{
			name:      "trigger body",
			statement: "CREATE TRIGGER [tenant].[audit] ON [tenant].[users] AFTER INSERT AS SELECT 1",
			wantErr:   `sqlserver migration replay rejects CREATE executable stored body .*`,
		},
		{
			name:      "procedure body",
			statement: "CREATE PROCEDURE [tenant].[rebuild] AS DELETE FROM [tenant].[users]",
			wantErr:   `sqlserver migration replay rejects CREATE executable stored body .*`,
		},
		{
			name:      "function body",
			statement: "CREATE FUNCTION [tenant].[answer]() RETURNS int AS BEGIN RETURN 42 END",
			wantErr:   `sqlserver migration replay rejects CREATE executable stored body .*`,
		},
		{
			name:      "second multi-object drop target",
			statement: "DROP TABLE dbo.local_copy, otherdb.dbo.remote_copy",
			wantErr:   `sqlserver migration replay rejects cross-database reference "otherdb.dbo.remote_copy" .*`,
		},
		{
			name: "second drop index target",
			statement: "DROP INDEX ix_local ON dbo.local_copy, " +
				"ix_remote ON otherdb.dbo.remote_copy",
			wantErr: `sqlserver migration replay rejects cross-database reference "otherdb.dbo.remote_copy" .*`,
		},
		{
			name:      "other DBCC command",
			statement: "DBCC CHECKDB",
			wantErr:   `sqlserver migration replay rejects DBCC server operation .*`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := guard.ValidateStatement(test.statement)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

func TestReplayGuardClickHouse_HappyPath(t *testing.T) {
	guard := devclean.NewReplayGuard(catalog.ServerInfo{
		Dialect: platform.ClickHouse,
		Schema:  "ptah_dev",
	}, devclean.ReplayRealmDatabase)
	tests := []struct {
		name      string
		statement string
	}{
		{
			name:      "qualified table",
			statement: "CREATE TABLE `ptah_dev`.`events` (id UInt64) ENGINE = MergeTree ORDER BY id",
		},
		{
			name:      "qualified dictionary",
			statement: "CREATE DICTIONARY `ptah_dev`.`countries` (id UInt64, name String) PRIMARY KEY id SOURCE(NULL()) LAYOUT(FLAT())",
		},
		{
			name:      "qualified materialized view",
			statement: "CREATE MATERIALIZED VIEW `ptah_dev`.`events_daily` ENGINE = SummingMergeTree ORDER BY day AS SELECT toDate(ts) AS day FROM events",
		},
		{
			name:      "table named temp",
			statement: "CREATE TABLE `ptah_dev`.`temp` (id UInt64) ENGINE = Memory",
		},
		{
			name:      "embedded local engine",
			statement: "CREATE TABLE `ptah_dev`.`kv` (id UInt64, value String) ENGINE = EmbeddedRocksDB PRIMARY KEY id",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := guard.ValidateStatement(test.statement)
			c.Assert(err, qt.IsNil)
		})
	}
}

func TestReplayGuardClickHouse_FailurePath(t *testing.T) {
	guard := devclean.NewReplayGuard(catalog.ServerInfo{
		Dialect: platform.ClickHouse,
		Schema:  "ptah_dev",
	}, devclean.ReplayRealmDatabase)
	tests := []struct {
		name      string
		statement string
		wantErr   string
	}{
		{
			name:      "switch database",
			statement: "USE production",
			wantErr:   `clickhouse migration replay rejects USE .*`,
		},
		{
			name:      "database",
			statement: "CREATE DATABASE production",
			wantErr:   `clickhouse migration replay rejects CREATE DATABASE .*`,
		},
		{
			name:      "function",
			statement: "CREATE FUNCTION normalize AS x -> lower(x)",
			wantErr:   `clickhouse migration replay rejects CREATE FUNCTION .*`,
		},
		{
			name:      "named collection",
			statement: "CREATE NAMED COLLECTION remote AS url = 'https://example.test'",
			wantErr:   `clickhouse migration replay rejects CREATE NAMED .*`,
		},
		{
			name:      "system command",
			statement: "SYSTEM DROP DNS CACHE",
			wantErr:   `clickhouse migration replay rejects SYSTEM .*`,
		},
		{
			name:      "cluster ddl",
			statement: "CREATE TABLE ptah_dev.events ON CLUSTER production (id UInt64) ENGINE = Memory",
			wantErr:   `clickhouse migration replay rejects ON CLUSTER .*`,
		},
		{
			name:      "workload",
			statement: "CREATE WORKLOAD analytics",
			wantErr:   `clickhouse migration replay rejects CREATE WORKLOAD .*`,
		},
		{
			name:      "resource",
			statement: "CREATE RESOURCE io_read (READ DISK disk1 FOR INTERVAL 1 SECOND MAX 10M)",
			wantErr:   `clickhouse migration replay rejects CREATE RESOURCE .*`,
		},
		{
			name:      "temporary table",
			statement: "CREATE TEMPORARY TABLE events (id UInt64)",
			wantErr:   `clickhouse migration replay rejects TEMP object .*`,
		},
		{
			name:      "cross database table",
			statement: "CREATE TABLE production.events (id UInt64) ENGINE = Memory",
			wantErr:   `clickhouse migration replay rejects cross-database target "production.events" .*`,
		},
		{
			name:      "implicit default table engine",
			statement: "CREATE TABLE ptah_dev.events (id UInt64)",
			wantErr:   `clickhouse migration replay rejects implicit/default table engine .*`,
		},
		{
			name:      "table as select with implicit default engine",
			statement: "CREATE TABLE ptah_dev.copied AS SELECT engine FROM ptah_dev.source",
			wantErr:   `clickhouse migration replay rejects implicit/default table engine .*`,
		},
		{
			name:      "external dictionary source",
			statement: "CREATE DICTIONARY ptah_dev.remote (id UInt64) PRIMARY KEY id SOURCE(HTTP(URL 'https://example.test/data')) LAYOUT(FLAT())",
			wantErr:   `clickhouse migration replay rejects HTTP dictionary source .*`,
		},
		{
			name:      "executable dictionary source",
			statement: "CREATE DICTIONARY ptah_dev.remote (id UInt64) PRIMARY KEY id SOURCE(EXECUTABLE(COMMAND 'touch /tmp/escaped')) LAYOUT(FLAT())",
			wantErr:   `clickhouse migration replay rejects EXECUTABLE dictionary source .*`,
		},
		{
			name:      "persistent table snapshot",
			statement: "ALTER TABLE ptah_dev.events FREEZE",
			wantErr:   `clickhouse migration replay rejects persistent table snapshot .*`,
		},
		{
			name:      "distributed engine",
			statement: "CREATE TABLE ptah_dev.events (id UInt64) ENGINE = Distributed(cluster, production, events)",
			wantErr:   `clickhouse migration replay rejects DISTRIBUTED table engine .*`,
		},
		{
			name:      "remote database engine",
			statement: "CREATE TABLE ptah_dev.events (id UInt64) ENGINE = PostgreSQL('host:5432', 'db', 'events', 'user', 'pass')",
			wantErr:   `clickhouse migration replay rejects POSTGRESQL table engine .*`,
		},
		{
			name:      "replicated engine",
			statement: "CREATE TABLE ptah_dev.events (id UInt64) ENGINE = ReplicatedMergeTree('/tables/events', '{replica}') ORDER BY id",
			wantErr:   `clickhouse migration replay rejects REPLICATEDMERGETREE table engine .*`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := guard.ValidateStatement(test.statement)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

func TestReplayGuardUnknownDialect_FailurePath(t *testing.T) {
	c := qt.New(t)
	guard := devclean.NewReplayGuard(catalog.ServerInfo{Dialect: "otherdb"}, devclean.ReplayRealmDatabase)

	err := guard.ValidateStatement("CREATE TABLE users (id integer)")

	c.Assert(err, qt.ErrorMatches, `otherdb migration replay rejects unsupported dialect .*`)
}

func TestReplayGuard_OrdinaryNamesAndValues(t *testing.T) {
	for _, test := range []struct{ dialect, statement string }{
		{platform.SQLite, "INSERT INTO t VALUES (1,'load_extension')"},
		{platform.SQLite, "INSERT INTO t SELECT temp.id FROM (SELECT id FROM s) AS temp"},
		{platform.SQLite, "UPDATE temp SET id=2 WHERE temp.id=1"},
		{platform.MySQL, "CREATE TABLE s(k varchar(20), soname varchar(20))"},
		{platform.MySQL, "INSERT INTO s VALUES ('outfile')"},
		{platform.MariaDB, "INSERT INTO s VALUES ('soname')"},
		{platform.Postgres, "INSERT INTO temp(id) VALUES (1)"},
		{platform.Postgres, "COPY t(program) TO STDOUT"},
		{platform.Postgres, "CREATE VIEW p AS SELECT c.relname, has_table_privilege(c.oid,'DELETE') AS d FROM pg_class c"},
		{platform.Postgres, "CREATE POLICY p ON t FOR DELETE USING (owner IN (SELECT rolname FROM pg_roles))"},
		{platform.ClickHouse, "CREATE VIEW v AS SELECT n.host FROM nodes AS n JOIN cluster ON cluster.id = n.cluster_id"},
		{platform.ClickHouse, "INSERT INTO report SELECT n.host FROM metrics AS m JOIN nodes AS n ON cluster = cluster_name"},
		{platform.ClickHouse, "INSERT INTO file_kinds (name) VALUES ('outfile')"},
		{platform.ClickHouse, "INSERT INTO file_kinds (outfile) VALUES (1)"},
		{platform.ClickHouse, "INSERT INTO outfile (name) VALUES (1)"},
	} {
		t.Run(test.dialect+"/"+test.statement, func(t *testing.T) {
			c := qt.New(t)
			guard := devclean.NewReplayGuard(catalog.ServerInfo{Dialect: test.dialect, Schema: "ptah_dev"}, devclean.ReplayRealmDatabase)
			c.Assert(guard.ValidateStatement(test.statement), qt.IsNil)
		})
	}
}

func TestReplayGuard_ProtectedOperations(t *testing.T) {
	for _, test := range []struct{ dialect, statement string }{
		{platform.Postgres, "WITH gone AS (DELETE FROM pg_catalog.pg_class RETURNING oid) SELECT * FROM gone"},
		{platform.Postgres, "CREATE RULE r AS ON INSERT TO t DO ALSO DELETE FROM pg_catalog.pg_class"},
		{platform.ClickHouse, "ALTER TABLE t ON CLUSTER c ADD COLUMN x Int32"},
		{platform.ClickHouse, "SELECT 1 INTO OUTFILE 'f'"},
		{platform.ClickHouse, "CREATE MATERIALIZED VIEW mv ORDER BY id AS SELECT id, to FROM mails"},
		{platform.SQLite, "UPDATE OR FAIL temp.t SET id=1"},
		{platform.MySQL, "SELECT * FROM t INTO DUMPFILE 'file'"},
	} {
		t.Run(test.dialect+"/"+test.statement, func(t *testing.T) {
			c := qt.New(t)
			guard := devclean.NewReplayGuard(catalog.ServerInfo{Dialect: test.dialect, Schema: "ptah_dev"}, devclean.ReplayRealmDatabase)
			c.Assert(guard.ValidateStatement(test.statement), qt.IsNotNil)
		})
	}
}
