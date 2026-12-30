package dbtest_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/goschema"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasurl"
	"ptah.run/migration/dbtest"
)

// writeUsersEntity writes a minimal Go entity annotation file describing a
// "users" table into a fresh temporary directory and returns that directory so
// it can be used as a [dbtest.SchemaOptions] RootDir.
func writeUsersEntity(c *qt.C) string {
	c.Helper()
	dir := c.TempDir()
	content := `package models

//ptah:schema:table name="users"
type User struct {
	//ptah:schema:field name="id" type="INTEGER" primary="true"
	ID int64

	//ptah:schema:field name="name" type="TEXT" not_null="true"
	Name string
}
`
	c.Assert(os.WriteFile(filepath.Join(dir, "user.go"), []byte(content), 0o600), qt.IsNil)
	return dir
}

func TestRunSchemaTest_AppliesDesiredSchema(t *testing.T) {
	c := qt.New(t)
	rootDir := writeUsersEntity(c)

	cases := []dbtest.Case{{
		Name: "users schema applies and accepts rows",
		Steps: []dbtest.Step{
			{Name: "schema is provisioned", ApplySchema: true},
			{Name: "table exists and is empty", Assert: &dbtest.Assertion{Query: "SELECT * FROM users", RowCount: new(0)}},
			{Name: "insert a user", Exec: "INSERT INTO users (id, name) VALUES (1, 'ada')"},
			{Name: "user is retrievable", Assert: &dbtest.Assertion{Query: "SELECT name FROM users WHERE id = 1", Scalar: new("ada")}},
		},
	}}

	report, err := dbtest.RunSchemaTest(context.Background(), dbtest.SchemaOptions{Runtime: selectedRuntime(c), Cases: cases, RootDir: rootDir})
	c.Assert(err, qt.IsNil)
	c.Assert(report, qt.IsNotNil)
	c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("%s", report.Text()))
	c.Assert(report.Cases, qt.HasLen, 1)
	c.Assert(report.Cases[0].Steps, qt.HasLen, 4)
	c.Assert(report.Cases[0].Steps[0].Detail, qt.Equals, "desired schema already applied")
	// The report header identifies the schema-test surface, not the migration one.
	c.Assert(report.Text(), qt.Contains, "=== SCHEMA TEST ===")
}

// TestRunSchemaTest_ResolvesASchemaStepForTheCaseConnection hands the
// resolver of a schema step the connection the case runs on, and the step
// establishes what the resolver returned. The connection names the server's
// dialect, which a resolver reads a document as: a URL scheme can name another
// dialect of the same wire protocol.
func TestRunSchemaTest_ResolvesASchemaStepForTheCaseConnection(t *testing.T) {
	c := qt.New(t)
	runtime := selectedRuntime(c)
	rootDir := writeUsersEntity(c)
	var dialects, urls []string
	resolve := func(_ context.Context, conn *dbschema.DatabaseConnection, url string) (*schemamodel.Database, error) {
		dialects = append(dialects, conn.Info().Dialect)
		urls = append(urls, url)
		return goschema.ParseDir(runtime.Annotations(), rootDir)
	}
	cases := []dbtest.Case{{
		Name: "a schema step establishes the resolved state",
		Steps: []dbtest.Step{
			{Name: "establish", EstablishSchema: &dbtest.SchemaSourceStep{URL: "file://users.sql"}},
			{Name: "users exists and is empty", Assert: &dbtest.Assertion{Query: "SELECT id FROM users", RowCount: new(0)}},
		},
	}}

	report, err := dbtest.RunSchemaTest(t.Context(), dbtest.SchemaOptions{
		Runtime:       runtime,
		Cases:         cases,
		DBURL:         atlasurl.SQLiteURLFromPath(filepath.Join(c.TempDir(), "plan.db")),
		ResolveSchema: resolve,
	})

	c.Assert(err, qt.IsNil)
	c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("%s", report.Text()))
	c.Assert(dialects, qt.DeepEquals, []string{"sqlite"})
	c.Assert(urls, qt.DeepEquals, []string{"file://users.sql"})
}

func TestRunSchemaTest_ApplySchemaRepairsDrift(t *testing.T) {
	c := qt.New(t)
	rootDir := writeUsersEntity(c)
	cases := []dbtest.Case{{
		Name: "apply_schema restores a missing desired table",
		Steps: []dbtest.Step{
			{Name: "drop desired table", Exec: "DROP TABLE users"},
			{Name: "restore desired schema", ApplySchema: true},
			{Name: "restored table is empty", Assert: &dbtest.Assertion{Query: "SELECT id FROM users", RowCount: new(0)}},
		},
	}}

	report, err := dbtest.RunSchemaTest(t.Context(), dbtest.SchemaOptions{Runtime: selectedRuntime(c), Cases: cases, RootDir: rootDir})
	c.Assert(err, qt.IsNil)
	c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("%s", report.Text()))
	c.Assert(report.Cases[0].Steps[1].Detail, qt.Equals, "desired schema applied")
}

func TestRunSchemaTest_ExplicitDBURLIsRepeatableForIdempotentCases(t *testing.T) {
	c := qt.New(t)
	rootDir := writeUsersEntity(c)
	databaseURL := "sqlite://" + filepath.Join(c.TempDir(), "repeatable.db")
	opts := dbtest.SchemaOptions{Runtime: selectedRuntime(c),
		Cases: []dbtest.Case{{
			Name:  "desired table exists",
			Steps: []dbtest.Step{{Name: "users table is empty", Assert: &dbtest.Assertion{Query: "SELECT id FROM users", RowCount: new(0)}}},
		}},
		RootDir: rootDir,
		DBURL:   databaseURL,
	}

	first, err := dbtest.RunSchemaTest(t.Context(), opts)
	c.Assert(err, qt.IsNil)
	c.Assert(first.Failed(), qt.IsFalse, qt.Commentf("%s", first.Text()))

	second, err := dbtest.RunSchemaTest(t.Context(), opts)
	c.Assert(err, qt.IsNil)
	c.Assert(second.Failed(), qt.IsFalse, qt.Commentf("%s", second.Text()))
}

func TestRunSchemaTest_RejectsClusterScopedSecurityObjects(t *testing.T) {
	c := qt.New(t)
	rootDir := c.TempDir()
	content := `package models

//ptah:schema:role name="dbtest_role" login="false"
type Security struct{}
`
	c.Assert(os.WriteFile(filepath.Join(rootDir, "security.go"), []byte(content), 0o600), qt.IsNil)

	report, err := dbtest.RunSchemaTest(t.Context(), dbtest.SchemaOptions{Runtime: selectedRuntime(c),
		Cases: []dbtest.Case{{
			Name:  "never executes",
			Steps: []dbtest.Step{{Name: "no-op query", Exec: "SELECT 1"}},
		}},
		RootDir: rootDir,
	})
	c.Assert(err, qt.ErrorMatches, "database tests do not support roles or grants.*")
	c.Assert(report, qt.IsNil)
}

func TestRunSchemaTest_RejectsMigrateToStep(t *testing.T) {
	c := qt.New(t)
	rootDir := writeUsersEntity(c)

	cases := []dbtest.Case{{
		Name:  "migrate_to is not allowed",
		Steps: []dbtest.Step{{Name: "attempt migrate", MigrateTo: "latest"}},
	}}

	report, err := dbtest.RunSchemaTest(context.Background(), dbtest.SchemaOptions{Runtime: selectedRuntime(c), Cases: cases, RootDir: rootDir})
	c.Assert(err, qt.IsNil)
	c.Assert(report.Failed(), qt.IsTrue)
	c.Assert(report.Cases, qt.HasLen, 1)
	c.Assert(report.Cases[0].Passed, qt.IsFalse)
	c.Assert(report.Cases[0].Steps, qt.HasLen, 1)
	c.Assert(report.Cases[0].Steps[0].Passed, qt.IsFalse)
	c.Assert(report.Cases[0].Steps[0].Detail, qt.Contains, `migrate_to is not valid in a schema test; use "ptah migrations test"`)
}

func TestRunSchemaTest_EphemeralCasesAreIsolated(t *testing.T) {
	c := qt.New(t)
	rootDir := writeUsersEntity(c)

	cases := []dbtest.Case{
		{
			Name: "first case inserts a row",
			Steps: []dbtest.Step{
				{Name: "insert", Exec: "INSERT INTO users (id, name) VALUES (1, 'ada')"},
				{Name: "one row present", Assert: &dbtest.Assertion{Query: "SELECT * FROM users", RowCount: new(1)}},
			},
		},
		{
			Name: "second case sees a fresh schema",
			Steps: []dbtest.Step{
				// A fresh ephemeral database per case reapplies the desired schema, so
				// the users table exists but is empty. A shared database would leak the
				// first case's row and fail this assertion.
				{Name: "no rows leaked", Assert: &dbtest.Assertion{Query: "SELECT * FROM users", RowCount: new(0)}},
			},
		},
	}

	report, err := dbtest.RunSchemaTest(context.Background(), dbtest.SchemaOptions{Runtime: selectedRuntime(c), Cases: cases, RootDir: rootDir})
	c.Assert(err, qt.IsNil)
	c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("%s", report.Text()))
	c.Assert(report.Cases, qt.HasLen, 2)
	c.Assert(report.Cases[0].Passed, qt.IsTrue)
	c.Assert(report.Cases[1].Passed, qt.IsTrue)
}

func TestRunSchemaTest_ExplicitDBURLPreservesStateBetweenCases(t *testing.T) {
	c := qt.New(t)
	rootDir := writeUsersEntity(c)
	shared := "sqlite://" + filepath.Join(c.TempDir(), "shared.db")

	// An explicit database is caller-owned and intentionally shared for the run,
	// so cases accumulate state and the second case sees the first case's row.
	cases := []dbtest.Case{
		{
			Name: "first case inserts a row",
			Steps: []dbtest.Step{
				{Name: "insert", Exec: "INSERT INTO users (id, name) VALUES (1, 'ada')"},
				{Name: "one row present", Assert: &dbtest.Assertion{Query: "SELECT * FROM users", RowCount: new(1)}},
			},
		},
		{
			Name: "second case shares the same database",
			Steps: []dbtest.Step{
				{Name: "row still present", Assert: &dbtest.Assertion{Query: "SELECT name FROM users WHERE id = 1", Scalar: new("ada")}},
			},
		},
	}

	report, err := dbtest.RunSchemaTest(context.Background(), dbtest.SchemaOptions{Runtime: selectedRuntime(c), Cases: cases, RootDir: rootDir, DBURL: shared})
	c.Assert(err, qt.IsNil)
	c.Assert(report, qt.IsNotNil)
	c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("%s", report.Text()))
	c.Assert(report.Cases, qt.HasLen, 2)
	c.Assert(report.Cases[0].Passed, qt.IsTrue)
	c.Assert(report.Cases[1].Passed, qt.IsTrue)
}

func TestRunSchemaTest_InvalidCasesError(t *testing.T) {
	c := qt.New(t)
	rootDir := writeUsersEntity(c)

	cases := []dbtest.Case{{
		Name:  "no action",
		Steps: []dbtest.Step{{Name: "empty"}},
	}}

	report, err := dbtest.RunSchemaTest(context.Background(), dbtest.SchemaOptions{Runtime: selectedRuntime(c), Cases: cases, RootDir: rootDir})
	c.Assert(err, qt.IsNotNil)
	c.Assert(report, qt.IsNil)
	c.Assert(err.Error(), qt.Contains, "invalid test cases")
}

func TestIsolateEachCaseWithExplicitURL(t *testing.T) {
	c := qt.New(t)
	url := atlasurl.SQLiteURLFromPath(filepath.Join(c.TempDir(), "cases.db"))
	insert := dbtest.Step{Name: "insert", Exec: "INSERT INTO users (id, name) VALUES (1, 'ada')"}
	cases := []dbtest.Case{
		{Name: "first", Steps: []dbtest.Step{insert}},
		{Name: "second", Steps: []dbtest.Step{insert}},
	}
	report, err := dbtest.RunSchemaTest(t.Context(), dbtest.SchemaOptions{
		Runtime: selectedRuntime(c), Cases: cases, RootDir: writeUsersEntity(c), DBURL: url, IsolateEachCase: true,
	})
	c.Assert(err, qt.IsNil)
	c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("%s", report.Text()))
	for i := range cases {
		cases[i].Steps = []dbtest.Step{{Name: "create", Exec: "CREATE TABLE only_here (id int)"}}
	}
	report, err = dbtest.RunMigrationTest(t.Context(), dbtest.Options{
		Runtime: selectedRuntime(c), Cases: cases, DBURL: url, IsolateEachCase: true,
	})
	c.Assert(err, qt.IsNil)
	c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("%s", report.Text()))
}
