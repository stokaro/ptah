package atlasschema

// White-box testing required: rescopeStatementsForDevDatabase is the step that
// keeps a dev-database rehearsal inside the dev database, and it runs between
// two package-private stages (plan preparation and the rehearsal core) that no
// exported entry point exposes separately. Driving it through `schema apply`
// would need a live MySQL server for every row; the rewrite and the refusal are
// pure string work and are asserted directly here. The end-to-end property —
// a failed apply leaves the target byte-identical — is covered live in
// simulate_mysql_live_test.go.

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/schemacompare"
)

// TestRescopeStatementsForDevDatabaseRewritesTheTargetIntoTheDevDatabase covers
// the plans the rehearsal may run: every schema name the plan carries ends up
// naming the dev database, and nothing else in the statement moves.
func TestRescopeStatementsForDevDatabaseRewritesTheTargetIntoTheDevDatabase(t *testing.T) {
	tests := []struct {
		name       string
		dialect    string
		target     string
		dev        string
		statements []string
		want       []string
	}{
		{
			name:       "mysql qualified create table moves to the dev database",
			dialect:    platform.MySQL,
			target:     "app",
			dev:        "appdev",
			statements: []string{"CREATE TABLE `app`.`users` (\n  `id` int PRIMARY KEY\n)"},
			want:       []string{"CREATE TABLE `appdev`.`users` (\n  `id` int PRIMARY KEY\n)"},
		},
		{
			name:    "mysql rewrites every qualifier in one statement",
			dialect: platform.MySQL,
			target:  "app",
			dev:     "appdev",
			statements: []string{
				"ALTER TABLE `app`.`posts` ADD CONSTRAINT `fk` FOREIGN KEY (`user_id`) REFERENCES `app`.`users` (`id`)",
			},
			want: []string{
				"ALTER TABLE `appdev`.`posts` ADD CONSTRAINT `fk` FOREIGN KEY (`user_id`) REFERENCES `appdev`.`users` (`id`)",
			},
		},
		{
			name:       "mysql quotes a bare qualifier on the way to the dev database",
			dialect:    platform.MySQL,
			target:     "app",
			dev:        "appdev",
			statements: []string{"DROP TABLE IF EXISTS app.users"},
			want:       []string{"DROP TABLE IF EXISTS `appdev`.users"},
		},
		{
			name:       "mysql rewrites a session database switch",
			dialect:    platform.MySQL,
			target:     "app",
			dev:        "appdev",
			statements: []string{"USE app"},
			want:       []string{"USE `appdev`"},
		},
		{
			name:       "mysql rewrites a schema creation naming the target",
			dialect:    platform.MySQL,
			target:     "app",
			dev:        "appdev",
			statements: []string{"CREATE SCHEMA IF NOT EXISTS `app`"},
			want:       []string{"CREATE SCHEMA IF NOT EXISTS `appdev`"},
		},
		{
			name:       "mysql leaves a decimal literal alone",
			dialect:    platform.MySQL,
			target:     "app",
			dev:        "appdev",
			statements: []string{"ALTER TABLE `app`.`t` ADD COLUMN `score` decimal(10,2) NOT NULL DEFAULT 1.5"},
			want: []string{
				"ALTER TABLE `appdev`.`t` ADD COLUMN `score` decimal(10,2) NOT NULL DEFAULT 1.5",
			},
		},
		{
			name:       "mysql leaves an unreserved column named database alone",
			dialect:    platform.MySQL,
			target:     "app",
			dev:        "appdev",
			statements: []string{"CREATE TABLE t (database varchar(10))"},
			want:       []string{"CREATE TABLE t (database varchar(10))"},
		},
		{
			name:       "mysql leaves a string literal spelling the target alone",
			dialect:    platform.MySQL,
			target:     "app",
			dev:        "appdev",
			statements: []string{"INSERT INTO `app`.`audit` (`note`) VALUES ('app.users was migrated')"},
			want: []string{
				"INSERT INTO `appdev`.`audit` (`note`) VALUES ('app.users was migrated')",
			},
		},
		{
			name:       "mariadb is rescoped like mysql",
			dialect:    platform.MariaDB,
			target:     "app",
			dev:        "appdev",
			statements: []string{"CREATE TABLE `app`.`users` (`id` int)"},
			want:       []string{"CREATE TABLE `appdev`.`users` (`id` int)"},
		},
		{
			name:       "clickhouse is rescoped like mysql",
			dialect:    platform.ClickHouse,
			target:     "app",
			dev:        "appdev",
			statements: []string{"CREATE TABLE `app`.`users` (`id` Int32) ENGINE = MergeTree ORDER BY `id`"},
			want: []string{
				"CREATE TABLE `appdev`.`users` (`id` Int32) ENGINE = MergeTree ORDER BY `id`",
			},
		},
		{
			// A PostgreSQL schema is a namespace inside the connected database,
			// so the qualified plan already runs where the dev connection
			// points. Measured 2026-08-07 on live PostgreSQL 17: the rehearsal
			// created public.users in the dev database.
			name:       "postgres statements are left exactly as planned",
			dialect:    platform.Postgres,
			target:     "public",
			dev:        "public",
			statements: []string{`CREATE TABLE "public"."users" ("id" int PRIMARY KEY NOT NULL)`},
			want:       []string{`CREATE TABLE "public"."users" ("id" int PRIMARY KEY NOT NULL)`},
		},
		{
			name:       "sqlite statements are left exactly as planned",
			dialect:    platform.SQLite,
			target:     "",
			dev:        "",
			statements: []string{"CREATE TABLE sim_added (id INTEGER PRIMARY KEY)"},
			want:       []string{"CREATE TABLE sim_added (id INTEGER PRIMARY KEY)"},
		},
		// The statements around a routine or a trigger kept with its
		// sql_mode read a system variable and set a user variable, and
		// neither names a database.
		{
			name:    "mysql leaves a variable reference alone",
			dialect: platform.MySQL,
			target:  "app",
			dev:     "appdev",
			statements: []string{
				"SET @ptah_sql_mode = @@SESSION.sql_mode",
				"SET SESSION sql_mode = @ptah_sql_mode",
				"SELECT @@GLOBAL.sql_mode, @app.x FROM app.t",
			},
			want: []string{
				"SET @ptah_sql_mode = @@SESSION.sql_mode",
				"SET SESSION sql_mode = @ptah_sql_mode",
				"SELECT @@GLOBAL.sql_mode, @app.x FROM `appdev`.t",
			},
		},
		{
			name:       "mysql unqualified statements need no rewrite",
			dialect:    platform.MySQL,
			target:     "app",
			dev:        "appdev",
			statements: []string{"CREATE TABLE `users` (`id` int)"},
			want:       []string{"CREATE TABLE `users` (`id` int)"},
		},
		// A trigger body names its row as NEW.col and OLD.col, which are
		// not databases (stokaro/ptah#4016).
		{
			name:    "mysql leaves the row references of a trigger body alone",
			dialect: platform.MySQL,
			target:  "app",
			dev:     "appdev",
			statements: []string{
				"CREATE TRIGGER `audit` AFTER UPDATE ON `app`.`t` FOR EACH ROW " +
					"INSERT INTO `app`.`log` (a, b) VALUES (NEW.a, OLD.b)",
			},
			want: []string{
				"CREATE TRIGGER `audit` AFTER UPDATE ON `appdev`.`t` FOR EACH ROW " +
					"INSERT INTO `appdev`.`log` (a, b) VALUES (NEW.a, OLD.b)",
			},
		},
		{
			name:       "mariadb leaves a quoted and a lowercase row reference alone",
			dialect:    platform.MariaDB,
			target:     "app",
			dev:        "appdev",
			statements: []string{"CREATE OR REPLACE TRIGGER t BEFORE INSERT ON t FOR EACH ROW SET `NEW`.b = new.a * 2"},
			want:       []string{"CREATE OR REPLACE TRIGGER t BEFORE INSERT ON t FOR EACH ROW SET `NEW`.b = new.a * 2"},
		},
		{
			name:    "mysql rewrites a target named new where a table is read and keeps the row",
			dialect: platform.MySQL,
			target:  "new",
			dev:     "appdev",
			statements: []string{
				"CREATE TRIGGER t AFTER INSERT ON t FOR EACH ROW INSERT INTO new.audit (v) VALUES (NEW.a)",
			},
			want: []string{
				"CREATE TRIGGER t AFTER INSERT ON t FOR EACH ROW INSERT INTO `appdev`.audit (v) VALUES (NEW.a)",
			},
		},
		{name: "JSON_TABLE", dialect: platform.MySQL, target: "app", dev: "appdev", statements: []string{"CREATE VIEW v AS SELECT u.id, jt.x FROM users u, JSON_TABLE(u.doc, '$[*]' COLUMNS (x int PATH '$')) AS jt"}, want: []string{"CREATE VIEW v AS SELECT u.id, jt.x FROM users u, JSON_TABLE(u.doc, '$[*]' COLUMNS (x int PATH '$')) AS jt"}},
		{name: "LATERAL", dialect: platform.MySQL, target: "app", dev: "appdev", statements: []string{"CREATE VIEW v AS SELECT u.id,l.n FROM users u CROSS JOIN LATERAL (SELECT count(*) n FROM orders o WHERE o.user_id=u.id) AS l"}, want: []string{"CREATE VIEW v AS SELECT u.id,l.n FROM users u CROSS JOIN LATERAL (SELECT count(*) n FROM orders o WHERE o.user_id=u.id) AS l"}},
		{name: "parenthesized join", dialect: platform.MySQL, target: "app", dev: "appdev", statements: []string{"CREATE VIEW v AS SELECT u.id FROM (users u JOIN orders o ON o.user_id=u.id)"}, want: []string{"CREATE VIEW v AS SELECT u.id FROM (users u JOIN orders o ON o.user_id=u.id)"}},
		{name: "procedure alias", dialect: platform.MySQL, target: "app", dev: "appdev", statements: []string{"CREATE PROCEDURE p() SELECT u.id FROM users u"}, want: []string{"CREATE PROCEDURE p() SELECT u.id FROM users u"}},
		{name: "function alias", dialect: platform.MySQL, target: "app", dev: "appdev", statements: []string{"CREATE FUNCTION f() RETURNS int READS SQL DATA RETURN (SELECT count(u.id) FROM users u)"}, want: []string{"CREATE FUNCTION f() RETURNS int READS SQL DATA RETURN (SELECT count(u.id) FROM users u)"}},
		// A view or trigger body qualifies a column with a table or alias it
		// reads, which is not a database (stokaro/ptah#4027).
		{
			name:    "mysql leaves the alias-qualified columns of a view alone",
			dialect: platform.MySQL,
			target:  "app",
			dev:     "appdev",
			statements: []string{
				"CREATE VIEW `app`.`active_users` AS SELECT u.id, u.* FROM `app`.`users` u WHERE u.active = 1",
			},
			want: []string{
				"CREATE VIEW `appdev`.`active_users` AS SELECT u.id, u.* FROM `appdev`.`users` u WHERE u.active = 1",
			},
		},
		{
			name:    "mysql leaves a column qualified with its table name alone",
			dialect: platform.MySQL,
			target:  "app",
			dev:     "appdev",
			statements: []string{
				"CREATE OR REPLACE ALGORITHM = MERGE SQL SECURITY INVOKER VIEW v AS " +
					"SELECT users.id FROM users JOIN orders AS o ON o.user_id = users.id",
			},
			want: []string{
				"CREATE OR REPLACE ALGORITHM = MERGE SQL SECURITY INVOKER VIEW v AS " +
					"SELECT users.id FROM users JOIN orders AS o ON o.user_id = users.id",
			},
		},
		{
			name:    "mysql leaves a derived table's alias alone and moves the table inside it",
			dialect: platform.MySQL,
			target:  "app",
			dev:     "appdev",
			statements: []string{
				"CREATE VIEW v AS SELECT d.n FROM (SELECT COUNT(*) AS n FROM app.users) d",
			},
			want: []string{
				"CREATE VIEW v AS SELECT d.n FROM (SELECT COUNT(*) AS n FROM `appdev`.users) d",
			},
		},
		{
			name:    "mariadb leaves an alias in a trigger body alone",
			dialect: platform.MariaDB,
			target:  "app",
			dev:     "appdev",
			statements: []string{
				"CREATE TRIGGER t AFTER INSERT ON t FOR EACH ROW " +
					"INSERT INTO log (v) SELECT s.v FROM secondtable s WHERE s.id = NEW.id",
			},
			want: []string{
				"CREATE TRIGGER t AFTER INSERT ON t FOR EACH ROW " +
					"INSERT INTO log (v) SELECT s.v FROM secondtable s WHERE s.id = NEW.id",
			},
		},
		{
			name:    "mysql reads a table list past a derived table in a compound body",
			dialect: platform.MySQL,
			target:  "app",
			dev:     "appdev",
			statements: []string{
				"CREATE DEFINER = CURRENT_USER TRIGGER t AFTER INSERT ON t FOR EACH ROW FOLLOWS other BEGIN " +
					"SET @c = (SELECT COUNT(*) FROM (SELECT 1 AS k FROM app.x) d, app.y WHERE k = NEW.k); END",
			},
			want: []string{
				"CREATE DEFINER = CURRENT_USER TRIGGER t AFTER INSERT ON t FOR EACH ROW FOLLOWS other BEGIN " +
					"SET @c = (SELECT COUNT(*) FROM (SELECT 1 AS k FROM `appdev`.x) d, `appdev`.y WHERE k = NEW.k); END",
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := rescopeStatementsForDevDatabase(test.statements, test.dialect, test.target, test.dev)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestRescopeStatementsForDevDatabaseRefusesAThirdDatabase covers the plans the
// rehearsal must not run: a statement that still names a database the rewrite
// could not claim would modify that database no matter which connection issues
// it.
//
// Every row now pins the offending statement's INDEX and the schema name it
// carries, not only that something was refused. The index is what an operator
// reads to find the statement, and a refusal that named the wrong one would
// still have passed the shape these rows were first written in.
func TestRescopeStatementsForDevDatabaseRefusesAThirdDatabase(t *testing.T) {
	tests := []struct {
		name       string
		dialect    string
		target     string
		dev        string
		statements []string
		wantIndex  int
		wantSchema string
		wantErr    string
	}{
		{
			name:       "mysql refuses a third database the rewrite cannot claim",
			dialect:    platform.MySQL,
			target:     "app",
			dev:        "appdev",
			statements: []string{"CREATE TABLE `elsewhere`.`users` (`id` int)"},
			wantIndex:  1,
			wantSchema: "elsewhere",
			wantErr:    `dev database simulation refused: statement 1 names schema "elsewhere", but the dev database is "appdev"\..*`,
		},
		{
			name:       "mysql refuses a session switch to a third database",
			dialect:    platform.MySQL,
			target:     "app",
			dev:        "appdev",
			statements: []string{"USE elsewhere"},
			wantIndex:  1,
			wantSchema: "elsewhere",
			wantErr:    `dev database simulation refused: statement 1 names schema "elsewhere", but the dev database is "appdev"\..*`,
		},
		{
			name:       "mysql reports the offending statement index",
			dialect:    platform.MySQL,
			target:     "app",
			dev:        "appdev",
			statements: []string{"CREATE TABLE `app`.`a` (`id` int)", "CREATE TABLE `elsewhere`.`b` (`id` int)"},
			wantIndex:  2,
			wantSchema: "elsewhere",
			wantErr:    `dev database simulation refused: statement 2 names schema "elsewhere", but the dev database is "appdev"\..*`,
		},
		// Measured on MySQL 8.4.11 and MariaDB 11.8.9: where a table is read,
		// NEW and OLD name a database, inside a trigger body too
		// (stokaro/ptah#4016).
		{
			name:    "mysql refuses a trigger body that writes to a database named new",
			dialect: platform.MySQL,
			target:  "app",
			dev:     "appdev",
			statements: []string{
				"CREATE TRIGGER t AFTER INSERT ON t FOR EACH ROW INSERT INTO new.audit (v) VALUES (NEW.a)",
			},
			wantIndex:  1,
			wantSchema: "new",
			wantErr:    `dev database simulation refused: statement 1 names schema "new", but the dev database is "appdev"\..*`,
		},
		{
			name:    "mysql refuses new in the comma list of a multi-table update",
			dialect: platform.MySQL,
			target:  "app",
			dev:     "appdev",
			statements: []string{
				"CREATE TRIGGER t AFTER INSERT ON t FOR EACH ROW UPDATE t2, new.audit SET t2.a = NEW.a",
			},
			wantIndex:  1,
			wantSchema: "new",
			wantErr:    `dev database simulation refused: statement 1 names schema "new", but the dev database is "appdev"\..*`,
		},
		{
			name:    "mysql refuses new in a table list that continues past a derived table",
			dialect: platform.MySQL,
			target:  "app",
			dev:     "appdev",
			statements: []string{
				"CREATE TRIGGER t AFTER INSERT ON t FOR EACH ROW " +
					"SET @c = (SELECT COUNT(*) FROM (SELECT 1 FROM t) d, new.audit WHERE v = NEW.a)",
			},
			wantIndex:  1,
			wantSchema: "new",
			wantErr:    `dev database simulation refused: statement 1 names schema "new", but the dev database is "appdev"\..*`,
		},
		// Measured on MySQL 8.4.11 and MariaDB 11.8.9: a routine call, a
		// sequence and a three-part path reach another database whatever
		// the body binds (stokaro/ptah#4027).
		{name: "routine target", dialect: platform.MySQL, target: "app", dev: "appdev", statements: []string{"CREATE PROCEDURE u.p() SELECT u.id FROM users u"}, wantIndex: 1, wantSchema: "u", wantErr: `dev database simulation refused: statement 1 names schema "u", but the dev database is "appdev"\..*`},
		{name: "routine call", dialect: platform.MySQL, target: "app", dev: "appdev", statements: []string{"CREATE PROCEDURE p() SELECT u.f() FROM users u"}, wantIndex: 1, wantSchema: "u", wantErr: `dev database simulation refused: statement 1 names schema "u", but the dev database is "appdev"\..*`},
		{name: "nested database", dialect: platform.MySQL, target: "app", dev: "appdev", statements: []string{"CREATE VIEW v AS SELECT u.id FROM (u.users u JOIN orders o ON o.id=u.id)"}, wantIndex: 1, wantSchema: "u", wantErr: `dev database simulation refused: statement 1 names schema "u", but the dev database is "appdev"\..*`},
		{name: "cross schema update", dialect: platform.MySQL, target: "app", dev: "appdev", statements: []string{"CREATE PROCEDURE p() UPDATE u.users u SET u.id=1"}, wantIndex: 1, wantSchema: "u", wantErr: `dev database simulation refused: statement 1 names schema "u", but the dev database is "appdev"\..*`},
		{name: "cross schema insert", dialect: platform.MySQL, target: "app", dev: "appdev", statements: []string{"CREATE PROCEDURE p() INSERT INTO u.orders SELECT u.id FROM users u"}, wantIndex: 1, wantSchema: "u", wantErr: `dev database simulation refused: statement 1 names schema "u", but the dev database is "appdev"\..*`},
		{
			name:       "mysql refuses a view whose name an alias of its body shadows",
			dialect:    platform.MySQL,
			target:     "app",
			dev:        "appdev",
			statements: []string{"CREATE VIEW u.v AS SELECT u.id FROM users u"},
			wantIndex:  1,
			wantSchema: "u",
			wantErr:    `dev database simulation refused: statement 1 names schema "u", but the dev database is "appdev"\..*`,
		},
		{
			name:       "mysql refuses a routine called through a bound name",
			dialect:    platform.MySQL,
			target:     "app",
			dev:        "appdev",
			statements: []string{"CREATE VIEW v AS SELECT u.f() FROM users u"},
			wantIndex:  1,
			wantSchema: "u",
			wantErr:    `dev database simulation refused: statement 1 names schema "u", but the dev database is "appdev"\..*`,
		},
		{
			name:       "mariadb refuses a sequence read through NEXTVAL",
			dialect:    platform.MariaDB,
			target:     "app",
			dev:        "appdev",
			statements: []string{"CREATE VIEW v AS SELECT NEXTVAL(u.s) FROM users u"},
			wantIndex:  1,
			wantSchema: "u",
			wantErr:    `dev database simulation refused: statement 1 names schema "u", but the dev database is "appdev"\..*`,
		},
		{
			name:       "mariadb refuses a sequence read through NEXT VALUE FOR",
			dialect:    platform.MariaDB,
			target:     "app",
			dev:        "appdev",
			statements: []string{"CREATE VIEW v AS SELECT NEXT VALUE FOR u.s FROM users u"},
			wantIndex:  1,
			wantSchema: "u",
			wantErr:    `dev database simulation refused: statement 1 names schema "u", but the dev database is "appdev"\..*`,
		},
		{
			name:       "mysql refuses a three-part path headed by an alias",
			dialect:    platform.MySQL,
			target:     "app",
			dev:        "appdev",
			statements: []string{"CREATE VIEW v AS SELECT u.t.v FROM users u"},
			wantIndex:  1,
			wantSchema: "u",
			wantErr:    `dev database simulation refused: statement 1 names schema "u", but the dev database is "appdev"\..*`,
		},
		{
			name:       "mysql refuses a qualifier the view does not bind",
			dialect:    platform.MySQL,
			target:     "app",
			dev:        "appdev",
			statements: []string{"CREATE VIEW v AS SELECT x.id FROM users u"},
			wantIndex:  1,
			wantSchema: "x",
			wantErr:    `dev database simulation refused: statement 1 names schema "x", but the dev database is "appdev"\..*`,
		},
		{
			name:       "mysql refuses a routine a trigger body calls through a bound name",
			dialect:    platform.MySQL,
			target:     "app",
			dev:        "appdev",
			statements: []string{"CREATE TRIGGER t AFTER INSERT ON t FOR EACH ROW BEGIN INSERT INTO log SELECT s.v FROM secondtable s; CALL s.p; END"},
			wantIndex:  1,
			wantSchema: "s",
			wantErr:    `dev database simulation refused: statement 1 names schema "s", but the dev database is "appdev"\..*`,
		},
		{
			name:    "mysql refuses a three-part path headed by old",
			dialect: platform.MySQL,
			target:  "app",
			dev:     "appdev",
			statements: []string{
				"CREATE TRIGGER t BEFORE DELETE ON t FOR EACH ROW SET @z = (SELECT 1 FROM t WHERE old.audit.v = OLD.a)",
			},
			wantIndex:  1,
			wantSchema: "old",
			wantErr:    `dev database simulation refused: statement 1 names schema "old", but the dev database is "appdev"\..*`,
		},
		{
			name:       "mysql refuses new outside a trigger body",
			dialect:    platform.MySQL,
			target:     "app",
			dev:        "appdev",
			statements: []string{"INSERT INTO log (v) SELECT NEW.a FROM t"},
			wantIndex:  1,
			wantSchema: "NEW",
			wantErr:    `dev database simulation refused: statement 1 names schema "NEW", but the dev database is "appdev"\..*`,
		},
		{
			name:       "mysql refuses a double-quoted foreign schema rather than missing it",
			dialect:    platform.MySQL,
			target:     "app",
			dev:        "appdev",
			statements: []string{`CREATE TABLE "elsewhere"."users" ("id" int)`},
			wantIndex:  1,
			wantSchema: "elsewhere",
			wantErr:    `dev database simulation refused: statement 1 names schema "elsewhere", but the dev database is "appdev"\..*`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := rescopeStatementsForDevDatabase(test.statements, test.dialect, test.target, test.dev)

			c.Assert(got, qt.IsNil)
			c.Assert(IsDevScopeEscape(err), qt.IsTrue, qt.Commentf("error: %v", err))
			var scopeErr *DevScopeError
			c.Assert(err, qt.ErrorAs, &scopeErr)
			c.Assert(scopeErr.StatementIndex, qt.Equals, test.wantIndex)
			c.Assert(scopeErr.Schema, qt.Equals, test.wantSchema)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}

// TestRescopeStatementsForDevDatabaseRefusesADevUrlNamingNoDatabase is a
// refusal of a different kind, and it is deliberately not a dev-scope escape:
// there is no dev database name to put in the target's place, so the rewrite
// cannot even be attempted.
func TestRescopeStatementsForDevDatabaseRefusesADevUrlNamingNoDatabase(t *testing.T) {
	c := qt.New(t)

	got, err := rescopeStatementsForDevDatabase(
		[]string{"CREATE TABLE `app`.`users` (`id` int)"}, platform.MySQL, "app", "  ")

	c.Assert(got, qt.IsNil)
	c.Assert(err, qt.ErrorMatches, `--dev-url must name a database: .*`)
	c.Assert(IsDevScopeEscape(err), qt.IsFalse)
}

func TestSchemaScopeNamesDatabase(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		want    bool
	}{
		{name: "mysql", dialect: platform.MySQL, want: true},
		{name: "mariadb", dialect: platform.MariaDB, want: true},
		{name: "clickhouse", dialect: platform.ClickHouse, want: true},
		{name: "postgres", dialect: platform.Postgres, want: false},
		{name: "cockroachdb", dialect: platform.CockroachDB, want: false},
		{name: "sqlite", dialect: platform.SQLite, want: false},
		{name: "sqlserver", dialect: platform.SQLServer, want: false},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(schemacompare.SchemaScopeNamesDatabase(test.dialect), qt.Equals, test.want)
		})
	}
}

// A SELECT reads a server's own catalog on the dev connection, so a plan that
// asks system.tables before a destructive step is rehearsed. A statement that
// changes anything, or reads another database, is still refused.
func TestRescopeStatementsForDevDatabaseAllowsReadingTheCatalog(t *testing.T) {
	c := qt.New(t)
	statements := []string{
		"SELECT count() FROM system.tables WHERE database = currentDatabase()",
		"SELECT 1 FROM INFORMATION_SCHEMA.TABLES",
	}

	got, err := rescopeStatementsForDevDatabase(statements, platform.ClickHouse, "app", "appdev")

	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.DeepEquals, statements)
}

func TestRescopeStatementsForDevDatabaseRefusesWhatOnlyLooksLikeAReadOfTheCatalog(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		wantName  string
	}{
		{name: "a write to the catalog", statement: "INSERT INTO system.settings VALUES (1)", wantName: "system"},
		{name: "a read of another database", statement: "SELECT 1 FROM elsewhere.t", wantName: "elsewhere"},
		{name: "a read of the catalog beside another database", statement: "SELECT 1 FROM system.tables, elsewhere.t", wantName: "elsewhere"},
		{name: "a second statement that changes the catalog", statement: "SELECT 1; DROP TABLE system.x", wantName: "system"},
		{name: "a second statement hidden after a comment", statement: "SELECT 1; -- done\nDROP TABLE system.x", wantName: "system"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := rescopeStatementsForDevDatabase([]string{test.statement}, platform.ClickHouse, "app", "appdev")

			var scope *DevScopeError
			c.Assert(err, qt.ErrorAs, &scope)
			c.Assert(scope.Schema, qt.Equals, test.wantName)
			c.Assert(got, qt.IsNil)
		})
	}
}

// Only ClickHouse reads its catalog through a statement the plan hands the dev
// connection. Another dialect that names a database in a schema keeps the
// refusal, whatever the statement is.
func TestRescopeStatementsForDevDatabaseKeepsTheCatalogRefusalOutsideClickHouse(t *testing.T) {
	c := qt.New(t)

	got, err := rescopeStatementsForDevDatabase([]string{"SELECT 1 FROM information_schema.tables"}, platform.MySQL, "app", "appdev")

	var scope *DevScopeError
	c.Assert(err, qt.ErrorAs, &scope)
	c.Assert(scope.Schema, qt.Equals, "information_schema")
	c.Assert(got, qt.IsNil)
}

func TestRescopeStatementsForDevDatabaseAllowsACommentBeforeTheCatalogRead(t *testing.T) {
	c := qt.New(t)
	statement := "-- the table must be read by nothing\nSELECT count() FROM system.tables;"

	got, err := rescopeStatementsForDevDatabase([]string{statement}, platform.ClickHouse, "app", "appdev")

	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.DeepEquals, []string{statement})
}
