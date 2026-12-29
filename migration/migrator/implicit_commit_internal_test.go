package migrator

// White-box testing required: this file verifies unexported MySQL-family safety
// classifiers, catalog-reference scans, and rollback-progress invariants that
// cannot be observed independently through the exported migration API.

import (
	"context"
	"errors"
	"io"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-sql-driver/mysql"

	"ptah.run/dbschema"
)

func TestMySQLStorageEngineSelection_Selected(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		want      string
	}{
		{name: "create table", statement: "CREATE TABLE jobs (id BIGINT) ENGINE=MyISAM", want: "MyISAM"},
		{name: "alter table", statement: "ALTER TABLE jobs ENGINE = InnoDB", want: "InnoDB"},
		{name: "after comment", statement: "ALTER TABLE jobs COMMENT='note' ENGINE = MyISAM", want: "MyISAM"},
		{name: "after charset", statement: "ALTER TABLE jobs DEFAULT CHARSET utf8mb4 ENGINE MyISAM", want: "MyISAM"},
		{name: "alter table without equals", statement: "ALTER TABLE jobs ENGINE MyISAM", want: "MyISAM"},
		{name: "MariaDB alter table storage engine", statement: "ALTER TABLE jobs STORAGE ENGINE=MyISAM", want: "MyISAM"},
		{name: "MariaDB alter table default storage engine", statement: "ALTER TABLE jobs STORAGE ENGINE=DEFAULT", want: "DEFAULT"},
		{name: "qualified create table", statement: "CREATE TABLE archive.jobs (id BIGINT) ENGINE=MyISAM", want: "MyISAM"},
		{name: "ANSI quoted create table", statement: `CREATE TABLE "jobs" (id BIGINT) ENGINE=MyISAM`, want: "MyISAM"},
		{name: "ANSI quoted alter table", statement: `ALTER TABLE "jobs" ENGINE=MyISAM`, want: "MyISAM"},
		{
			name:      "ANSI quoted qualified create table",
			statement: `CREATE TABLE "archive"."jobs" (id BIGINT) ENGINE=MyISAM`,
			want:      "MyISAM",
		},
		{
			name:      "ANSI quoted escaped table name",
			statement: `CREATE TABLE "jobs""audit" (id BIGINT) ENGINE=MyISAM`,
			want:      "MyISAM",
		},
		{name: "MariaDB replace table", statement: "CREATE OR REPLACE TABLE jobs (id BIGINT) ENGINE=MyISAM", want: "MyISAM"},
		{name: "session default", statement: "SET SESSION default_storage_engine = 'MyISAM'", want: "MyISAM"},
		{name: "qualified session default", statement: "SET @@SESSION.default_storage_engine = MyISAM", want: "MyISAM"},
		{name: "legacy default", statement: "SET storage_engine=DEFAULT", want: "DEFAULT"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, selected := mysqlStorageEngineSelection(test.statement, "mysql")
			c.Assert(selected, qt.IsTrue)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

func TestMySQLUnwitnessedStateChange_Present(t *testing.T) {
	statements := []string{
		"CREATE DATABASE archive",
		"CREATE OR REPLACE SCHEMA archive",
		"ALTER DATABASE archive READ ONLY = 1",
		"DROP SCHEMA IF EXISTS archive",
		"RESET PERSIST",
		"RESET CONNECTION",
		"SET GLOBAL sql_mode = 'ANSI_QUOTES'",
		"SET @@GLOBAL.sql_mode = 'ANSI_QUOTES'",
		"SET PERSIST max_connections = 200",
		"SET PASSWORD = 'secret'",
		"SET DEFAULT ROLE ALL TO app",
		"SET RESOURCE GROUP batch",
		"SET STATEMENT max_statement_time=1 FOR SELECT 1",
	}

	for _, statement := range statements {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			got := mysqlUnwitnessedStateChange(significantSQLTokens(statement, "mysql"))
			c.Assert(got, qt.IsTrue)
		})
	}
}

func TestMySQLUnwitnessedStateChange_Absent(t *testing.T) {
	statements := []string{
		"SET SESSION sql_mode = 'ANSI_QUOTES'",
		"SET @@SESSION.sql_mode = 'ANSI_QUOTES'",
		"SET @migration_tenant = 7",
		"SET @password = 1",
		"SET @default = 1",
		"SET NAMES utf8mb4",
		"SET NAMES DEFAULT",
		"SET CHARACTER SET utf8mb4",
		"SET CHARACTER SET DEFAULT",
		"SET SESSION sql_mode = 'GLOBAL'",
		"SET ROLE app_writer",
		"INSERT INTO jobs (id) VALUES (1)",
	}

	for _, statement := range statements {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			got := mysqlUnwitnessedStateChange(significantSQLTokens(statement, "mysql"))
			c.Assert(got, qt.IsFalse)
		})
	}
}

func TestMySQLUnsafeSQLModeChange_Present(t *testing.T) {
	statements := []string{
		"SET SESSION sql_mode = 'NO_BACKSLASH_ESCAPES'",
		"SET SESSION `sql_mode` = 'NO_BACKSLASH_ESCAPES'",
		"SET SESSION sql_mode = 'ANSI_QUOTES'",
		"SET @@SESSION.sql_mode = 'ANSI_QUOTES,NO_BACKSLASH_ESCAPES'",
		"SET @@SESSION.sql_mode = 'STRICT_TRANS_TABLES,ANSI_QUOTES'",
		"SET sql_mode = ''",
		"SET sql_mode = DEFAULT",
		"SET sql_mode = @@GLOBAL.sql_mode",
		"SET sql_mode = CONCAT(@@sql_mode, ',ANSI_QUOTES')",
		`SET sql_mode = "ANSI_QUOTES"`,
		"SET time_zone = '+00:00', sql_mode = DEFAULT",
		"SET time_zone = '+00:00', sql_mode = 'ANSI_QUOTES'",
		`SET sql_mode = 'N\O_BACKSLASH_ESCAPES'`,
	}

	for _, statement := range statements {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			got := mysqlUnsafeSQLModeChange(significantSQLTokens(statement, "mysql"))
			c.Assert(got, qt.IsTrue)
		})
	}
}

func TestMySQLUnsafeSQLModeChange_Absent(t *testing.T) {
	statements := []string{
		"SET SESSION note = 'NO_BACKSLASH_ESCAPES'",
		"SET @sql_mode = 'NO_BACKSLASH_ESCAPES'",
		"SET @`sql_mode` = 'NO_BACKSLASH_ESCAPES'",
		"INSERT INTO jobs (sql_mode) VALUES ('NO_BACKSLASH_ESCAPES')",
	}

	for _, statement := range statements {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			got := mysqlUnsafeSQLModeChange(significantSQLTokens(statement, "mysql"))
			c.Assert(got, qt.IsFalse)
		})
	}
}

func TestMySQLParserChangingSQLMode_Present(t *testing.T) {
	tests := []struct {
		name    string
		sqlMode string
		want    string
	}{
		{name: "ANSI quotes", sqlMode: "STRICT_TRANS_TABLES,ANSI_QUOTES", want: "ANSI_QUOTES"},
		{name: "MSSQL", sqlMode: "MSSQL,PIPES_AS_CONCAT", want: "MSSQL"},
		{name: "no backslash escapes", sqlMode: "NO_BACKSLASH_ESCAPES", want: "NO_BACKSLASH_ESCAPES"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, found := mysqlParserChangingSQLMode(test.sqlMode)
			c.Assert(found, qt.IsTrue)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

func TestMySQLParserChangingSQLMode_Absent(t *testing.T) {
	tests := []struct {
		name    string
		sqlMode string
	}{
		{name: "empty"},
		{name: "strict", sqlMode: "STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION"},
		{name: "query semantics", sqlMode: "ONLY_FULL_GROUP_BY,ERROR_FOR_DIVISION_BY_ZERO"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, found := mysqlParserChangingSQLMode(test.sqlMode)
			c.Assert(found, qt.IsFalse)
			c.Assert(got, qt.Equals, "")
		})
	}
}

func TestMySQLUnwitnessedFilesystemWrite_Present(t *testing.T) {
	statements := []string{
		"SELECT id INTO OUTFILE '/tmp/jobs.csv' FROM jobs",
		"SELECT payload INTO DUMPFILE '/tmp/job.bin' FROM jobs LIMIT 1",
		"TABLE jobs INTO OUTFILE '/tmp/jobs.csv'",
	}

	for _, statement := range statements {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			got := mysqlUnwitnessedFilesystemWrite(significantSQLTokens(statement, "mysql"))
			c.Assert(got, qt.IsTrue)
		})
	}
}

func TestMySQLUnwitnessedFilesystemWrite_Absent(t *testing.T) {
	statements := []string{
		"INSERT INTO outfile VALUES (1)",
		"SELECT 'INTO OUTFILE /tmp/jobs.csv'",
		"SELECT id INTO @job_id FROM jobs",
	}

	for _, statement := range statements {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			got := mysqlUnwitnessedFilesystemWrite(significantSQLTokens(statement, "mysql"))
			c.Assert(got, qt.IsFalse)
		})
	}
}

func TestMySQLExecutableComment_Present(t *testing.T) {
	statements := []string{
		"/*! SET autocommit = 0 */",
		"/*!50699 SET autocommit = 0 */",
		"/*M! SET autocommit = 0 */",
		"SELECT 1 /*! + 1 */",
	}

	for _, statement := range statements {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			got := mysqlExecutableComment(significantSQLTokens(statement, "mariadb"))
			c.Assert(got, qt.IsTrue)
		})
	}
}

func TestMySQLExecutableComment_Absent(t *testing.T) {
	statements := []string{
		"/* ordinary comment */ SELECT 1",
		"SELECT '/*! SET autocommit = 0 */'",
		"SELECT 1 /*+ MAX_EXECUTION_TIME(10) */",
	}

	for _, statement := range statements {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			got := mysqlExecutableComment(significantSQLTokens(statement, "mysql"))
			c.Assert(got, qt.IsFalse)
		})
	}
}

func TestMySQLOpaqueExecution_Present(t *testing.T) {
	statements := []string{
		"CALL apply_changes()",
		"PREPARE stmt FROM @sql",
		"EXECUTE stmt",
		"EXECUTE IMMEDIATE @sql",
		"DEALLOCATE PREPARE stmt",
		"LOCK TABLES jobs WRITE",
		"UNLOCK TABLES",
	}

	for _, statement := range statements {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			got := mysqlOpaqueExecution(significantSQLTokens(statement, "mysql"))
			c.Assert(got, qt.IsTrue)
		})
	}
}

func TestMySQLOpaqueExecution_Absent(t *testing.T) {
	statements := []string{
		"INSERT INTO jobs (id) VALUES (1)",
		"SET SESSION sql_mode = 'ANSI_QUOTES'",
		"CREATE TABLE jobs (id BIGINT) ENGINE=InnoDB",
	}

	for _, statement := range statements {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			got := mysqlOpaqueExecution(significantSQLTokens(statement, "mysql"))
			c.Assert(got, qt.IsFalse)
		})
	}
}

func TestMySQLDefinesIndirectWriter_Present(t *testing.T) {
	statements := []string{
		"CREATE VIEW active_jobs AS SELECT * FROM jobs",
		"CREATE TRIGGER jobs_audit AFTER INSERT ON jobs FOR EACH ROW INSERT INTO audit VALUES (NEW.id)",
		"CREATE DEFINER = app PROCEDURE apply_jobs() INSERT INTO jobs VALUES (1)",
		"CREATE DEFINER = CURRENT_USER() EVENT cleanup_jobs ON SCHEDULE AT CURRENT_TIMESTAMP DO DELETE FROM jobs",
		"ALTER FUNCTION next_job_id COMMENT 'changed'",
		"CREATE EVENT cleanup_jobs DO DELETE FROM jobs",
	}

	for _, statement := range statements {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			got := mysqlDefinesIndirectWriter(significantSQLTokens(statement, "mysql"))
			c.Assert(got, qt.IsTrue)
		})
	}
}

func TestMySQLDefinesIndirectWriter_Absent(t *testing.T) {
	statements := []string{
		"CREATE TABLE jobs (function_name VARCHAR(32)) ENGINE=InnoDB",
		"ALTER TABLE jobs ADD COLUMN event_id BIGINT",
		"DROP VIEW active_jobs",
	}

	for _, statement := range statements {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			got := mysqlDefinesIndirectWriter(significantSQLTokens(statement, "mysql"))
			c.Assert(got, qt.IsFalse)
		})
	}
}

// TestMySQLReferencedExternalSchemas pins which qualified references name a
// database other than the connected one.
//
// The answer decides which databases the tx-mode file preflight inspects, rather
// than which migrations are refused outright: narrowing that to an inspection
// is stokaro/ptah#2975, and the cases are the same either way, because what
// counts as a reference does not change.
//
// The comparison stays byte-exact on purpose. A database named in a different
// case is a different name to this scan, so it is inspected rather than assumed
// to be the connected one.
func TestMySQLReferencedExternalSchemas(t *testing.T) {
	tests := []struct {
		name     string
		sql      string
		selected string
		want     []string
	}{
		{
			name:     "qualified",
			sql:      "INSERT INTO `archive`.jobs VALUES (1)",
			selected: "ptahtest",
			want:     []string{"archive"},
		},
		{
			name:     "routine",
			sql:      "INSERT INTO jobs VALUES (archive.next_job_id())",
			selected: "ptahtest",
			want:     []string{"archive"},
		},
		{
			name:     "create index",
			sql:      "CREATE INDEX jobs_created_at ON archive.jobs (created_at)",
			selected: "ptahtest",
			want:     []string{"archive"},
		},
		{
			name:     "drop index",
			sql:      "DROP INDEX jobs_created_at ON archive.jobs",
			selected: "ptahtest",
			want:     []string{"archive"},
		},
		{
			name:     "rename target",
			sql:      "RENAME TABLE ptahtest.jobs TO archive.jobs",
			selected: "ptahtest",
			want:     []string{"archive"},
		},
		{
			name:     "alter rename target",
			sql:      "ALTER TABLE ptahtest.jobs RENAME TO archive.jobs",
			selected: "ptahtest",
			want:     []string{"archive"},
		},
		{
			name:     "drop view",
			sql:      "DROP VIEW ptahtest.active_jobs, archive.active_jobs",
			selected: "ptahtest",
			want:     []string{"archive"},
		},
		{
			name:     "drop function",
			sql:      "DROP FUNCTION IF EXISTS archive.next_job_id",
			selected: "ptahtest",
			want:     []string{"archive"},
		},
		{
			name:     "grant table",
			sql:      "GRANT SELECT ON archive.jobs TO app",
			selected: "ptahtest",
			want:     []string{"archive"},
		},
		{
			name:     "grant database",
			sql:      "GRANT TRIGGER ON archive.* TO app",
			selected: "ptahtest",
			want:     []string{"archive"},
		},
		{
			name:     "quoted",
			sql:      `INSERT INTO "archive"."jobs" VALUES (1)`,
			selected: "ptahtest",
			want:     []string{"archive"},
		},
		{
			name:     "create if not exists",
			sql:      "CREATE TABLE IF NOT EXISTS archive.jobs (id BIGINT)",
			selected: "ptahtest",
			want:     []string{"archive"},
		},
		{
			name:     "drop if exists",
			sql:      "DROP TABLE IF EXISTS archive.jobs",
			selected: "ptahtest",
			want:     []string{"archive"},
		},
		{
			name:     "truncate",
			sql:      "TRUNCATE archive.jobs",
			selected: "ptahtest",
			want:     []string{"archive"},
		},
		{
			name:     "grant function",
			sql:      "GRANT EXECUTE ON FUNCTION archive.next_job_id TO app",
			selected: "ptahtest",
			want:     []string{"archive"},
		},
		{
			name:     "grant procedure",
			sql:      "GRANT EXECUTE ON PROCEDURE archive.apply_jobs TO app",
			selected: "ptahtest",
			want:     []string{"archive"},
		},
		{
			name:     "selected",
			sql:      "INSERT INTO ptahtest.jobs VALUES (1)",
			selected: "ptahtest",
			want:     make([]string, 0),
		},
		{
			name:     "selected quoted",
			sql:      `INSERT INTO "ptahtest"."jobs" VALUES (1)`,
			selected: "ptahtest",
			want:     make([]string, 0),
		},
		{
			name:     "selected grant",
			sql:      "GRANT TRIGGER ON ptahtest.* TO app",
			selected: "ptahtest",
			want:     make([]string, 0),
		},
		{
			name:     "case variant",
			sql:      "INSERT INTO PTAHTEST.jobs VALUES (1)",
			selected: "ptahtest",
			want:     []string{"PTAHTEST"},
		},
		{
			name:     "unqualified",
			sql:      "SELECT archive FROM jobs",
			selected: "ptahtest",
			want:     make([]string, 0),
		},
		{
			name:     "alias",
			sql:      "SELECT archive.id FROM jobs AS archive",
			selected: "ptahtest",
			want:     make([]string, 0),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got := mysqlReferencedExternalSchemas(significantSQLTokens(test.sql, "mysql"), test.selected)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

func TestMySQLReferencedCatalogName(t *testing.T) {
	names := map[string]struct{}{"active_jobs": {}}

	statements := []string{
		"INSERT INTO active_jobs VALUES (1)",
		`INSERT INTO "active_jobs" VALUES (1)`,
		"INSERT LOW_PRIORITY active_jobs VALUES (1)",
		"UPDATE IGNORE active_jobs SET id = 1",
		"WITH pending AS (SELECT 1) UPDATE IGNORE active_jobs SET id = 1",
		"SELECT * FROM active_jobs",
		"SELECT * FROM jobs JOIN active_jobs ON active_jobs.id = jobs.id",
		"SELECT * FROM jobs, active_jobs",
		"SELECT * FROM ptahtest.active_jobs",
	}
	for _, statement := range statements {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			relation, referenced := mysqlReferencedCatalogName(significantSQLTokens(statement, "mysql"), names)
			c.Assert(referenced, qt.IsTrue)
			c.Assert(relation, qt.Equals, "active_jobs")
		})
	}
}

func TestMySQLReferencedCatalogName_IgnoresNonRelationIdentifiers(t *testing.T) {
	names := map[string]struct{}{"active_jobs": {}}

	statements := []string{
		"SELECT active_jobs FROM jobs",
		"INSERT INTO jobs (active_jobs) VALUES (1)",
		"UPDATE jobs SET active_jobs = 1",
		"CREATE TABLE jobs (active_jobs INT)",
	}
	for _, statement := range statements {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			relation, referenced := mysqlReferencedCatalogName(significantSQLTokens(statement, "mysql"), names)
			c.Assert(referenced, qt.IsFalse)
			c.Assert(relation, qt.Equals, "")
		})
	}
}

func TestMySQLReferencesNamedRelation_Present(t *testing.T) {
	statements := []string{
		"CREATE TEMPORARY TABLE schema_migrations (version BIGINT)",
		"CREATE TEMPORARY TABLE app.schema_migrations (version BIGINT)",
		"ALTER TABLE staging RENAME TO schema_migrations",
		"ALTER TABLE staging RENAME schema_migrations",
		"RENAME TABLE staging TO app.schema_migrations",
		"SELECT * FROM `APP`.`SCHEMA_MIGRATIONS`",
	}

	for _, statement := range statements {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			got := mysqlReferencesNamedRelation(
				significantSQLTokens(statement, "mysql"),
				"app",
				"app",
				"schema_migrations",
			)
			c.Assert(got, qt.IsTrue)
		})
	}
}

func TestMySQLReferencesNamedRelation_Absent(t *testing.T) {
	statements := []string{
		"CREATE TEMPORARY TABLE audit.schema_migrations (version BIGINT)",
		"CREATE TEMPORARY TABLE app.other_table (version BIGINT)",
		"ALTER TABLE users RENAME COLUMN legacy TO schema_migrations",
		"ALTER TABLE users RENAME INDEX legacy TO schema_migrations",
		"SELECT schema_migrations FROM app.users",
		"SELECT * FROM audit.schema_migrations",
	}

	for _, statement := range statements {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			got := mysqlReferencesNamedRelation(
				significantSQLTokens(statement, "mysql"),
				"app",
				"app",
				"schema_migrations",
			)
			c.Assert(got, qt.IsFalse)
		})
	}
}

func TestMySQLInvokedRoutine(t *testing.T) {
	c := qt.New(t)
	routines := map[string]struct{}{"next_job_id": {}}

	invoked, found := mysqlInvokedRoutine(
		significantSQLTokens("INSERT INTO jobs VALUES (next_job_id())", "mysql"),
		routines,
	)
	c.Assert(found, qt.IsTrue)
	c.Assert(invoked, qt.Equals, "next_job_id")

	quoted, found := mysqlInvokedRoutine(
		significantSQLTokens(`INSERT INTO jobs VALUES ("next_job_id"())`, "mysql"),
		routines,
	)
	c.Assert(found, qt.IsTrue)
	c.Assert(quoted, qt.Equals, "next_job_id")

	identifier, found := mysqlInvokedRoutine(
		significantSQLTokens("SELECT next_job_id FROM jobs", "mysql"),
		routines,
	)
	c.Assert(found, qt.IsFalse)
	c.Assert(identifier, qt.Equals, "")
}

func TestMigrationHasSQLExecutor(t *testing.T) {
	c := qt.New(t)
	sqlMigration := CreateMigrationFromSQL(1, "sql", "SELECT 1", "SELECT 1")
	opaqueMigration := &Migration{Up: NoopMigrationFunc, Down: NoopMigrationFunc}

	c.Assert(sqlMigration.hasSQLExecutor(MigrationDirectionUp), qt.IsTrue)
	c.Assert(sqlMigration.hasSQLExecutor(MigrationDirectionDown), qt.IsTrue)
	c.Assert(opaqueMigration.hasSQLExecutor(MigrationDirectionUp), qt.IsFalse)
	c.Assert(opaqueMigration.hasSQLExecutor(MigrationDirectionDown), qt.IsFalse)
}

func TestMigrationInterceptorFor(t *testing.T) {
	c := qt.New(t)
	installed := refusingInterceptor{}
	migration := &Migration{upInterceptor: installed}

	c.Assert(migration.interceptorFor(MigrationDirectionUp), qt.Equals, StatementInterceptor(installed))
	c.Assert(migration.interceptorFor(MigrationDirectionDown), qt.IsNil)
}

// refusingInterceptor is an interceptor that cannot say what it would take
// over. The guard treats it as claiming everything, which is what the direction
// of the unknown demands.
type refusingInterceptor struct{}

func (refusingInterceptor) ValidateDirectives(map[string]string) error { return nil }

func (refusingInterceptor) ExecuteStatement(
	context.Context, *dbschema.DatabaseConnection, string, map[string]string,
) (bool, error) {
	return false, nil
}

func TestMySQLCreateTableLike_Present(t *testing.T) {
	statements := []string{
		"CREATE TABLE jobs_archive LIKE archive.jobs",
		"CREATE TEMPORARY TABLE jobs_copy LIKE jobs",
		"CREATE OR REPLACE TABLE jobs_copy LIKE jobs",
	}

	for _, statement := range statements {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			got := mysqlCreateTableLike(significantSQLTokens(statement, "mysql"))
			c.Assert(got, qt.IsTrue)
		})
	}
}

func TestMySQLCreateTableLike_Absent(t *testing.T) {
	statements := []string{
		"CREATE TABLE jobs (id BIGINT) ENGINE=InnoDB",
		"CREATE TABLE jobs (note VARCHAR(32) CHECK (note LIKE 'ok%'))",
		"CREATE VIEW jobs_like AS SELECT * FROM jobs",
	}

	for _, statement := range statements {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			got := mysqlCreateTableLike(significantSQLTokens(statement, "mysql"))
			c.Assert(got, qt.IsFalse)
		})
	}
}

func TestMySQLCreatesTemporaryTable_Present(t *testing.T) {
	statements := []string{
		"CREATE TEMPORARY TABLE jobs (id BIGINT)",
		"CREATE OR REPLACE TEMPORARY TABLE jobs (id BIGINT)",
	}

	for _, statement := range statements {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			got := mysqlCreatesTemporaryTable(significantSQLTokens(statement, "mysql"))
			c.Assert(got, qt.IsTrue)
		})
	}
}

func TestMySQLCreatesTemporaryTable_Absent(t *testing.T) {
	statements := []string{
		"CREATE TABLE jobs (id BIGINT)",
		"CREATE TEMPORARY VIEW jobs AS SELECT 1",
		"ALTER TABLE jobs ADD COLUMN temporary BIGINT",
	}

	for _, statement := range statements {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			got := mysqlCreatesTemporaryTable(significantSQLTokens(statement, "mysql"))
			c.Assert(got, qt.IsFalse)
		})
	}
}

func TestMySQLStorageEngineSelection_Absent(t *testing.T) {
	tests := []struct {
		name      string
		statement string
	}{
		{name: "column name", statement: "CREATE TABLE jobs (engine VARCHAR(32), id BIGINT)"},
		{name: "alter column name", statement: "ALTER TABLE jobs ADD COLUMN engine VARCHAR(32)"},
		{name: "select alias", statement: "CREATE TABLE jobs AS SELECT engine FROM source_jobs"},
		{name: "setting value", statement: "SET SESSION note = default_storage_engine"},
		{name: "unrelated variable name", statement: "SET SESSION ptah_storage_engine_note = 'MyISAM'"},
		{name: "unrelated setting", statement: "SET SESSION sql_mode = 'ANSI_QUOTES'"},
		{name: "insert", statement: "INSERT INTO jobs (id) VALUES (1)"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, selected := mysqlStorageEngineSelection(test.statement, "mysql")
			c.Assert(selected, qt.IsFalse)
			c.Assert(got, qt.Equals, "")
		})
	}
}

// TestRolledBackApplied pins the error-only fallback. Transactional failures
// report zero without database evidence; the MySQL-family integration path
// replaces that value with the committed revision-row witness.
func TestRolledBackApplied(t *testing.T) {
	tests := []struct {
		name     string
		dialect  string
		txMode   MigrationTxMode
		executed int
		want     int
	}{
		{
			name:     "MySQL file mode drops a rolled-back DML prefix",
			dialect:  "mysql",
			txMode:   MigrationTxModeFile,
			executed: 1,
			want:     0,
		},
		{
			name:     "MariaDB file mode drops a rolled-back DML prefix",
			dialect:  "mariadb",
			txMode:   MigrationTxModeFile,
			executed: 1,
			want:     0,
		},
		{
			name:     "MySQL file mode does not infer a DDL prefix",
			dialect:  "mysql",
			txMode:   MigrationTxModeFile,
			executed: 2,
			want:     0,
		},
		{
			name:     "MySQL all mode drops a rolled-back DML prefix",
			dialect:  "mysql",
			txMode:   MigrationTxModeAll,
			executed: 2,
			want:     0,
		},
		{
			name:     "MySQL no-transaction mode keeps every committed statement",
			dialect:  "mysql",
			txMode:   MigrationTxModeNone,
			executed: 2,
			want:     2,
		},
		{
			name:     "PostgreSQL file mode still drops the whole body",
			dialect:  "postgres",
			txMode:   MigrationTxModeFile,
			executed: 2,
			want:     0,
		},
		{
			name:     "SQLite file mode still drops the whole body",
			dialect:  "sqlite",
			txMode:   MigrationTxModeFile,
			executed: 2,
			want:     0,
		},
		{
			name:     "PostgreSQL no-transaction mode keeps every committed statement",
			dialect:  "postgres",
			txMode:   MigrationTxModeNone,
			executed: 2,
			want:     2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			got := rolledBackApplied(tt.dialect, tt.txMode, tt.executed)
			c.Assert(got, qt.Equals, tt.want)
		})
	}
}

func TestPreservesProgressWitnessUnknownOutcome(t *testing.T) {
	c := qt.New(t)

	c.Assert(
		preservesProgressWitnessUnknownOutcome(
			&MigrationExecutionError{Statement: "CALL apply_changes()"},
			&MigrationRevision{Error: unknownStatementOutcomeError},
			"mysql",
		),
		qt.IsTrue,
	)
	c.Assert(
		preservesProgressWitnessUnknownOutcome(
			&MigrationExecutionError{Statement: "INSERT INTO jobs VALUES (1)"},
			&MigrationRevision{Error: unknownStatementOutcomeError},
			"mysql",
		),
		qt.IsFalse,
	)
	c.Assert(
		preservesProgressWitnessUnknownOutcome(
			&MigrationExecutionError{Statement: "INSERT INTO jobs VALUES (1)"},
			&MigrationRevision{Error: "statement failed"},
			"mysql",
		),
		qt.IsFalse,
	)
}

// TestSchemaFailureUsesTheServerAnswer reads the failure of a schema statement
// whose mark is committed. The server's error settles the outcome where the
// engine undoes what it refused, and nothing else does.
func TestSchemaFailureUsesTheServerAnswer(t *testing.T) {
	for _, test := range []struct {
		name      string
		dialect   string
		statement string
		failure   error
		want      bool
	}{
		{name: "MySQL duplicate unique index", dialect: "mysql", statement: "CREATE UNIQUE INDEX by_value ON jobs (value)", failure: &mysql.MySQLError{Number: 1062, Message: "duplicate entry"}},
		{name: "MySQL socket alias", dialect: "mysql+unix", statement: "CREATE UNIQUE INDEX by_value ON jobs (value)", failure: &mysql.MySQLError{Number: 1062, Message: "duplicate entry"}},
		{name: "MySQL rejected ordinary index", dialect: "mysql", statement: "CREATE INDEX by_value ON jobs (value)", failure: &mysql.MySQLError{Number: 1061, Message: "duplicate key name"}},
		{name: "MySQL unclassified error", dialect: "mysql", statement: "CREATE UNIQUE INDEX by_value ON jobs (value)", failure: errors.New("index outcome not classified"), want: true},
		{name: "MySQL lost its reply", dialect: "mysql", statement: "CREATE UNIQUE INDEX by_value ON jobs (value)", failure: io.ErrUnexpectedEOF, want: true},
		{name: "MariaDB unclassified error", dialect: "mariadb", statement: "CREATE UNIQUE INDEX by_value ON jobs (value)", failure: errors.New("duplicate entry"), want: true},
		{name: "MariaDB duplicate unique index", dialect: "mariadb", statement: "CREATE UNIQUE INDEX by_value ON jobs (value)", failure: &mysql.MySQLError{Number: 1062, Message: "duplicate entry"}},
		{name: "MySQL syntax error", dialect: "mysql", statement: "ALTER TABLE jobs ADD COLUM b INT", failure: &mysql.MySQLError{Number: 1064, Message: "syntax"}},
		{name: "MySQL syntax error in an unknown statement", dialect: "mysql", statement: "OPTIMISE TABLE jobs", failure: &mysql.MySQLError{Number: 1064, Message: "syntax"}},
		{name: "MySQL syntax error inside a procedure", dialect: "mysql", statement: "CALL apply_changes()", failure: &mysql.MySQLError{Number: 1064, Message: "syntax"}, want: true},
		{name: "MySQL existing table", dialect: "mysql", statement: "CREATE TABLE jobs (id INT)", failure: &mysql.MySQLError{Number: 1050, Message: "exists"}},
		{name: "MySQL statement with no rule", dialect: "mysql", statement: "OPTIMIZE TABLE jobs", failure: &mysql.MySQLError{Number: 1146, Message: "missing"}, want: true},
		{name: "MySQL shutdown", dialect: "mysql", statement: "ALTER TABLE jobs ADD COLUMN b INT", failure: &mysql.MySQLError{Number: 1053, Message: "shutdown"}, want: true},
		{name: "MySQL drop of several tables", dialect: "mysql", statement: "DROP TABLE jobs, missing", failure: &mysql.MySQLError{Number: 1051, Message: "unknown table"}},
		{name: "MariaDB drop of several tables", dialect: "mariadb", statement: "DROP TABLE jobs, missing", failure: &mysql.MySQLError{Number: 1051, Message: "unknown table"}, want: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			failure := &MigrationExecutionError{Statement: test.statement, Err: test.failure}
			revision := &MigrationRevision{Error: unknownStatementOutcomeError}

			c.Assert(preservesProgressWitnessUnknownOutcome(failure, revision, test.dialect), qt.Equals, test.want)
		})
	}
}

// TestMigrationExecutionProgress_RolledBackMySQLBody walks the same correction
// through the error the executor actually raises, so the wiring between the
// failure and the recorded counter is covered and not only the helper.
func TestMigrationExecutionProgress_RolledBackMySQLBody(t *testing.T) {
	c := qt.New(t)

	failure := &MigrationExecutionError{
		Statement:      "INSERT INTO ledger (id) SELECT 2 FROM blocker",
		StatementIndex: 2,
		Total:          3,
	}

	progress := migrationExecutionProgress(failure, "mysql", MigrationTxModeFile)

	c.Assert(progress.Applied, qt.Equals, 0)
	c.Assert(progress.Total, qt.Equals, 3)
	c.Assert(progress.FailedIndex, qt.Equals, 2)
}

func TestMySQLIndirectTargets(t *testing.T) {
	for _, statement := range []string{"UPDATE a STRAIGHT_JOIN b SET b.x=1", "UPDATE (b) SET x=1", "UPDATE ((app.b)) SET x=1", "UPDATE (a,b) SET b.x=1"} {
		t.Run(statement, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(mysqlReferencesNamedRelation(significantSQLTokens(statement, "mysql"), "app", "app", "b"), qt.IsTrue)
		})
	}
}
func TestMySQLConversionLockParents(t *testing.T) {
	c := qt.New(t)
	sql := "ALTER TABLE prices MODIFY amount decimal(8,1), ADD CONSTRAINT fk1 FOREIGN KEY (pid) REFERENCES parent(id), ADD FOREIGN KEY (tid) REFERENCES `app`.`tenant`(id)"
	c.Assert(referencedTables(sql, "mysql"), qt.DeepEquals, []string{"parent", "app.tenant"})
}

func TestMySQLQualifiedUpsertAssignment(t *testing.T) {
	c := qt.New(t)
	tokens := significantSQLTokens("INSERT INTO t(id,n) VALUES (1,1) ON DUPLICATE KEY UPDATE t.n=t.n+1", "mysql")
	c.Assert(mysqlReferencesNamedRelation(tokens, "app", "t", "n"), qt.IsFalse)
}

func TestMySQLRoutineNameInTablePosition(t *testing.T) {
	for _, stmt := range []string{"CREATE TABLE audit (id int)", "INSERT INTO audit (id) VALUES (1)", "CREATE TABLE app.audit(id int)", "INSERT INTO app.audit(id) VALUES (1)"} {
		t.Run(stmt, func(t *testing.T) {
			c := qt.New(t)
			tokens := significantSQLTokens(stmt, "mysql")
			_, qualified := mysqlInvokedQualifiedRoutine(tokens, map[string]struct{}{qualifiedCatalogKey("app", "audit"): {}})
			c.Assert(qualified, qt.IsFalse)
			_, called := mysqlInvokedRoutine(tokens, map[string]struct{}{"audit": {}})
			c.Assert(called, qt.IsFalse)
		})
	}
}

func TestMySQLRoutineInValues(t *testing.T) {
	c := qt.New(t)
	name, called := mysqlInvokedRoutine(significantSQLTokens("INSERT INTO audit(id) VALUES (audit(1))", "mysql"), map[string]struct{}{"audit": {}})
	c.Assert(called, qt.IsTrue)
	c.Assert(name, qt.Equals, "audit")
}

func TestMySQLQualifiedRoutineInExpression(t *testing.T) {
	for _, stmt := range []string{"SELECT app.audit(1)", "INSERT INTO app.audit(id) VALUES (app.audit(1))"} {
		t.Run(stmt, func(t *testing.T) {
			c := qt.New(t)
			tokens := significantSQLTokens(stmt, "mysql")
			name, called := mysqlInvokedQualifiedRoutine(tokens, map[string]struct{}{qualifiedCatalogKey("app", "audit"): {}})
			c.Assert(called, qt.IsTrue)
			c.Assert(name, qt.Equals, "app.audit")
		})
	}
}
