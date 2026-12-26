package atlasschema_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlasschema"
	"ptah.run/migration/migrator"
)

func TestPlanApply_HappyPath(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "plan.db")
	schemaPath := filepath.Join(dir, "schema.sql")
	c.Assert(os.WriteFile(schemaPath, []byte(`
CREATE TABLE users (
  id INTEGER PRIMARY KEY,
  email TEXT NOT NULL
);
`), 0o600), qt.IsNil)
	conn := connectSQLite(c, dbPath)
	defer dbschema.CloseAndWarn(conn)

	plan, err := atlasschema.PlanApply(t.Context(), conn, atlasschema.ApplyOptions{
		ToURLs:  []string{"file://" + schemaPath},
		Runtime: must.Must(builtin.New())})

	c.Assert(err, qt.IsNil)
	c.Assert(plan.HasChanges(), qt.IsTrue)
	c.Assert(must.Must(plan.SQL()), qt.Contains, "CREATE TABLE")
	c.Assert(must.Must(plan.SQL()), qt.Contains, "users")
}

func TestPlanApply_ExcludeFilter(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "exclude.db")
	schemaPath := filepath.Join(dir, "schema.sql")
	c.Assert(os.WriteFile(schemaPath, []byte(`
CREATE TABLE apply_keep (
  id INTEGER PRIMARY KEY
);
CREATE TABLE apply_skip (
  id INTEGER PRIMARY KEY
);
`), 0o600), qt.IsNil)
	conn := connectSQLite(c, dbPath)
	defer dbschema.CloseAndWarn(conn)

	plan, err := atlasschema.PlanApply(t.Context(), conn, atlasschema.ApplyOptions{
		ToURLs:  []string{"file://" + schemaPath},
		Exclude: []string{"apply_skip"},
		Runtime: must.Must(builtin.New())})

	c.Assert(err, qt.IsNil)
	c.Assert(plan.HasChanges(), qt.IsTrue)
	c.Assert(must.Must(plan.SQL()), qt.Contains, "apply_keep")
	c.Assert(must.Must(plan.SQL()), qt.Not(qt.Contains), "apply_skip")
}

func TestPlanApply_ExcludeFilterIgnoresCurrentObjects(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "exclude-current.db")
	schemaPath := filepath.Join(dir, "schema.sql")
	c.Assert(os.WriteFile(schemaPath, []byte(`
CREATE TABLE apply_keep (
  id INTEGER PRIMARY KEY
);
`), 0o600), qt.IsNil)
	conn := connectSQLite(c, dbPath)
	c.Assert(atlasschema.ApplySQL(context.Background(), conn, migrator.MigrationTxModeAll, `
CREATE TABLE apply_skip (
  id INTEGER PRIMARY KEY
);
`), qt.IsNil)
	defer dbschema.CloseAndWarn(conn)

	plan, err := atlasschema.PlanApply(t.Context(), conn, atlasschema.ApplyOptions{
		ToURLs:  []string{"file://" + schemaPath},
		Exclude: []string{"apply_skip"},
		Runtime: must.Must(builtin.New())})

	c.Assert(err, qt.IsNil)
	c.Assert(plan.HasChanges(), qt.IsTrue)
	c.Assert(must.Must(plan.SQL()), qt.Contains, "apply_keep")
	c.Assert(must.Must(plan.SQL()), qt.Not(qt.Contains), "apply_skip")
}

func TestPlanApply_Synced(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "synced.db")
	schemaPath := filepath.Join(dir, "schema.sql")
	schemaSQL := `
CREATE TABLE users (
  id INTEGER PRIMARY KEY
);
`
	c.Assert(os.WriteFile(schemaPath, []byte(schemaSQL), 0o600), qt.IsNil)
	conn := connectSQLite(c, dbPath)
	defer dbschema.CloseAndWarn(conn)
	c.Assert(atlasschema.ApplySQL(context.Background(), conn, migrator.MigrationTxModeAll, schemaSQL), qt.IsNil)

	plan, err := atlasschema.PlanApply(t.Context(), conn, atlasschema.ApplyOptions{
		ToURLs:  []string{"file://" + schemaPath},
		Runtime: must.Must(builtin.New())})

	c.Assert(err, qt.IsNil)
	c.Assert(plan.HasChanges(), qt.IsFalse)
	c.Assert(must.Must(plan.SQL()), qt.Equals, "")
}

func TestPlanApply_FailurePath(t *testing.T) {
	t.Run("nil connection", func(t *testing.T) {
		c := qt.New(t)
		plan, err := atlasschema.PlanApply(t.Context(), nil, atlasschema.ApplyOptions{
			ToURLs:  []string{"file:///schema.sql"},
			Runtime: must.Must(builtin.New())})
		c.Assert(err, qt.ErrorMatches, "schema apply planning requires database connection")
		c.Assert(plan.HasChanges(), qt.IsFalse)
		c.Assert(must.Must(plan.SQL()), qt.Equals, "")
	})

	t.Run("empty desired schema URLs", func(t *testing.T) {
		c := qt.New(t)
		conn := connectSQLite(c, filepath.Join(t.TempDir(), "empty-to.db"))
		defer dbschema.CloseAndWarn(conn)

		plan, err := atlasschema.PlanApply(t.Context(), conn, atlasschema.ApplyOptions{Runtime: must.Must(builtin.New())})
		c.Assert(err, qt.ErrorMatches, "schema apply planning requires desired schema URLs")
		c.Assert(plan.HasChanges(), qt.IsFalse)
		c.Assert(must.Must(plan.SQL()), qt.Equals, "")
	})
}

func TestPrepareApply_HappyPath(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "runtime-apply.db")
	schemaPath := filepath.Join(dir, "schema.sql")
	c.Assert(os.WriteFile(schemaPath, []byte(`
CREATE TABLE runtime_users (
  id INTEGER PRIMARY KEY,
  email TEXT NOT NULL
);
`), 0o600), qt.IsNil)
	conn := connectSQLite(c, dbPath)

	plan, err := atlasschema.PrepareApply(t.Context(), conn, atlasschema.ApplyRuntimeOptions{
		DevURL:  "sqlite://dev.db",
		ToURLs:  []string{"file://" + schemaPath},
		TxMode:  migrator.MigrationTxModeAll,
		Runtime: must.Must(builtin.New())})
	c.Assert(err, qt.IsNil)
	c.Assert(plan.HasChanges(), qt.IsTrue)
	c.Assert(must.Must(plan.SQL()), qt.Contains, "runtime_users")

	err = plan.Execute(context.Background())
	dbschema.CloseAndWarn(conn)

	c.Assert(err, qt.IsNil)
	c.Assert(sqliteTableExists(c, dbPath, "runtime_users"), qt.IsTrue)
}

func TestPrepareApply_DryRunDoesNotApply(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "runtime-dry-run.db")
	schemaPath := filepath.Join(dir, "schema.sql")
	c.Assert(os.WriteFile(schemaPath, []byte(`
CREATE TABLE runtime_dry_run (
  id INTEGER PRIMARY KEY
);
`), 0o600), qt.IsNil)
	conn := connectSQLite(c, dbPath)

	plan, err := atlasschema.PrepareApply(t.Context(), conn, atlasschema.ApplyRuntimeOptions{
		DevURL:  "sqlite://dev.db",
		ToURLs:  []string{"file://" + schemaPath},
		TxMode:  migrator.MigrationTxModeAll,
		DryRun:  true,
		Runtime: must.Must(builtin.New())})
	c.Assert(err, qt.IsNil)
	c.Assert(plan.HasChanges(), qt.IsTrue)

	err = plan.Execute(context.Background())
	dbschema.CloseAndWarn(conn)

	c.Assert(err, qt.IsNil)
	c.Assert(sqliteTableExists(c, dbPath, "runtime_dry_run"), qt.IsFalse)
}

func TestPrepareApply_Synced(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "runtime-synced.db")
	schemaPath := filepath.Join(dir, "schema.sql")
	schemaSQL := `
CREATE TABLE runtime_synced (
  id INTEGER PRIMARY KEY
);
`
	c.Assert(os.WriteFile(schemaPath, []byte(schemaSQL), 0o600), qt.IsNil)
	conn := connectSQLite(c, dbPath)
	c.Assert(atlasschema.ApplySQL(context.Background(), conn, migrator.MigrationTxModeAll, schemaSQL), qt.IsNil)

	plan, err := atlasschema.PrepareApply(t.Context(), conn, atlasschema.ApplyRuntimeOptions{
		DevURL:  "sqlite://dev.db",
		ToURLs:  []string{"file://" + schemaPath},
		TxMode:  migrator.MigrationTxModeAll,
		Runtime: must.Must(builtin.New())})
	c.Assert(err, qt.IsNil)
	c.Assert(plan.HasChanges(), qt.IsFalse)
	c.Assert(must.Must(plan.SQL()), qt.Equals, "")

	err = plan.Execute(context.Background())
	dbschema.CloseAndWarn(conn)

	c.Assert(err, qt.IsNil)
}

func TestPrepareApply_FailurePath(t *testing.T) {
	t.Run("nil connection", func(t *testing.T) {
		c := qt.New(t)
		plan, err := atlasschema.PrepareApply(t.Context(), nil, atlasschema.ApplyRuntimeOptions{
			DevURL:  "sqlite://dev.db",
			ToURLs:  []string{"file:///schema.sql"},
			TxMode:  migrator.MigrationTxModeAll,
			Runtime: must.Must(builtin.New())})
		c.Assert(err, qt.ErrorMatches, "schema apply requires database connection")
		c.Assert(plan.HasChanges(), qt.IsFalse)
		c.Assert(must.Must(plan.SQL()), qt.Equals, "")
	})

	t.Run("dev URL dialect mismatch", func(t *testing.T) {
		c := qt.New(t)
		conn := connectSQLite(c, filepath.Join(t.TempDir(), "runtime-dev-url-mismatch.db"))
		defer dbschema.CloseAndWarn(conn)

		plan, err := atlasschema.PrepareApply(t.Context(), conn, atlasschema.ApplyRuntimeOptions{
			DevURL:  "postgres://localhost/dev",
			ToURLs:  []string{"file:///schema.sql"},
			TxMode:  migrator.MigrationTxModeAll,
			Runtime: must.Must(builtin.New())})
		c.Assert(err, qt.ErrorMatches, `--dev-url dialect "postgres" does not match --url dialect "sqlite"`)
		c.Assert(plan.HasChanges(), qt.IsFalse)
		c.Assert(must.Must(plan.SQL()), qt.Equals, "")
	})
}

func TestApplySQL_TxModeAllRollsBackOnFailure(t *testing.T) {
	c := qt.New(t)
	dbPath := filepath.Join(t.TempDir(), "tx-mode-all.db")
	conn := connectSQLite(c, dbPath)
	sqlText := `
CREATE TABLE tx_mode_first (id INTEGER PRIMARY KEY);
CREATE TABLE tx_mode_first (id INTEGER PRIMARY KEY);
`

	err := atlasschema.ApplySQL(context.Background(), conn, migrator.MigrationTxModeAll, sqlText)
	dbschema.CloseAndWarn(conn)

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "failed to execute SQL statement")
	c.Assert(sqliteTableExists(c, dbPath, "tx_mode_first"), qt.IsFalse)
}

func TestApplySQL_TxModeNoneKeepsPriorStatementsOnFailure(t *testing.T) {
	c := qt.New(t)
	dbPath := filepath.Join(t.TempDir(), "tx-mode-none.db")
	conn := connectSQLite(c, dbPath)
	sqlText := `
CREATE TABLE tx_mode_first (id INTEGER PRIMARY KEY);
CREATE TABLE tx_mode_first (id INTEGER PRIMARY KEY);
`

	err := atlasschema.ApplySQL(context.Background(), conn, migrator.MigrationTxModeNone, sqlText)
	dbschema.CloseAndWarn(conn)

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, "failed to execute SQL statement")
	c.Assert(sqliteTableExists(c, dbPath, "tx_mode_first"), qt.IsTrue)
}

func TestApplySQL_FailurePath(t *testing.T) {
	t.Run("nil connection", func(t *testing.T) {
		c := qt.New(t)
		err := atlasschema.ApplySQL(context.Background(), nil, migrator.MigrationTxModeAll, "SELECT 1;")
		c.Assert(err, qt.ErrorMatches, "schema apply execution requires database connection")
	})
}

func TestSplitApplyStatements_UsesDialect(t *testing.T) {
	c := qt.New(t)
	sqlText := `
CREATE TABLE tx_mode_batch_one (id INT);
GO
CREATE TABLE tx_mode_batch_two (id INT);
GO
`

	statements := atlasschema.SplitApplyStatements(sqlText, catalog.ServerInfo{Dialect: "sqlserver"})

	c.Assert(statements, qt.DeepEquals, []string{
		"CREATE TABLE tx_mode_batch_one (id INT)",
		"CREATE TABLE tx_mode_batch_two (id INT)",
	})
}

// Text a session runs is cut as that session reads it. A session whose
// sql_mode names NO_BACKSLASH_ESCAPES ends the string after the backslash, so
// the DROP TABLE behind it is a statement of its own and the comment after it
// is dropped; the default sql_mode reads the whole tail as one string.
func TestSplitApplyStatements_ForTheSession(t *testing.T) {
	const sqlText = "ALTER TABLE t ALTER COLUMN u SET DEFAULT 'a\\'; DROP TABLE t; -- '\n"
	tests := []struct {
		name string
		caps capability.Capabilities
		want []string
	}{
		{
			name: "NO_BACKSLASH_ESCAPES",
			caps: capability.ForDialect("mysql").With(capability.NoBackslashEscapes, true),
			want: []string{"ALTER TABLE t ALTER COLUMN u SET DEFAULT 'a\\'", "DROP TABLE t"},
		},
		{
			name: "the default sql_mode",
			caps: capability.ForDialect("mysql"),
			want: []string{"ALTER TABLE t ALTER COLUMN u SET DEFAULT 'a\\'; DROP TABLE t; -- '"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(atlasschema.SplitApplyStatements(sqlText, catalog.ServerInfo{Dialect: "mysql", Capabilities: test.caps}), qt.DeepEquals, test.want)
		})
	}
}

func TestSplitApplyStatements_SQLServerPreservesBracketCommentMarkers(t *testing.T) {
	c := qt.New(t)
	sqlText := `CREATE TABLE [owner's--/*value]]x] ([id] INT);
GO`

	statements := atlasschema.SplitApplyStatements(sqlText, catalog.ServerInfo{Dialect: "sqlserver"})

	c.Assert(statements, qt.DeepEquals, []string{
		"CREATE TABLE [owner's--/*value]]x] ([id] INT)",
	})
}

func TestApplyStatements_DropsCommentOnlyStatements(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "comment-only-statements.db")
	conn := connectSQLite(c, dbPath)

	err := atlasschema.ApplyStatements(context.Background(), conn, migrator.MigrationTxModeAll, []string{
		"-- SQLITE: role app_user is not supported by this target; skipped.",
		"CREATE TABLE applied_statement (id INTEGER PRIMARY KEY)",
	})
	dbschema.CloseAndWarn(conn)

	c.Assert(err, qt.IsNil)
	c.Assert(sqliteTableExists(c, dbPath, "applied_statement"), qt.IsTrue)
}

func TestFormatMigrationSQL_HappyPath(t *testing.T) {
	c := qt.New(t)

	sqlText := atlasschema.FormatMigrationSQL(platform.SQLite, []string{
		"CREATE TABLE users (id INTEGER PRIMARY KEY);",
		" ",
		"CREATE INDEX users_id_idx ON users (id)",
		"-- NOTE: a planner note with nothing after it",
	})

	// The note is only a comment, so it ends without a semicolon
	// (stokaro/ptah#3903).
	c.Assert(sqlText, qt.Equals, "CREATE TABLE users (id INTEGER PRIMARY KEY);\n"+
		"CREATE INDEX users_id_idx ON users (id);\n"+
		"-- NOTE: a planner note with nothing after it\n")
}

// A SQL Server script ends the batch of each statement with GO, and none after
// a note, which has nothing to run.
func TestFormatMigrationSQL_SQLServer(t *testing.T) {
	c := qt.New(t)

	sqlText := atlasschema.FormatMigrationSQL(platform.SQLServer, []string{
		"CREATE PROCEDURE p AS SET NOCOUNT ON; SELECT 1;",
		"-- NOTE: a planner note",
		"CREATE TABLE t (id int)",
	})

	c.Assert(sqlText, qt.Equals, "CREATE PROCEDURE p AS SET NOCOUNT ON; SELECT 1;\nGO\n"+
		"-- NOTE: a planner note\n"+
		"CREATE TABLE t (id int);\nGO\n")
}
