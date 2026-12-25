//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	_ "github.com/go-sql-driver/mysql" // registers the mysql driver for database/sql
	_ "github.com/jackc/pgx/v5/stdlib" // registers the pgx driver for database/sql

	"ptah.run/internal/dbtarget"
)

// runSchemaTenantHCL declares one of each object kind a schema qualifies in
// the schema `public`, which a migration planned on a dev URL limited to it
// must not name (stokaro/ptah#8411).
const runSchemaTenantHCL = `schema "public" {}
enum "mood" {
  schema = schema.public
  values = ["happy", "sad"]
}
table "users" {
  schema = schema.public
  column "id" { type = integer }
  column "mood" { type = enum.mood }
  primary_key { columns = [column.id] }
  index "users_mood" { columns = [column.mood] }
}
table "pets" {
  schema = schema.public
  column "owner" { type = integer }
  foreign_key "pets_owner_fkey" {
    columns     = [column.owner]
    ref_columns = [table.users.column.id]
  }
}
`

// TestAtlasCompatMigrateDiffAppliesToAnotherSchemaE2E plans from HCL on a dev
// URL with search_path, applies the result to two schemas of other names, and
// finds the tables in each.
func TestAtlasCompatMigrateDiffAppliesToAnotherSchemaE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()

	dev := pinnedDevURL(c, postgresScratchDevURL(c, "ptah_run_schema_dev"), "public")
	targetURL := postgresScratchDevURL(c, "ptah_run_schema_target")
	target, err := sql.Open("pgx", targetURL)
	c.Assert(err, qt.IsNil)
	defer target.Close()
	for _, schema := range []string{"tenant_1", "tenant_2"} {
		_, err := target.ExecContext(ctx, "CREATE SCHEMA "+schema)
		c.Assert(err, qt.IsNil)
	}
	work := c.TempDir()
	document := filepath.Join(work, "schema.hcl")
	c.Assert(os.WriteFile(document, []byte(runSchemaTenantHCL), 0o600), qt.IsNil)
	migrations := "file://" + filepath.ToSlash(filepath.Join(work, "migrations"))

	output, err := runCompatVerb("migrate", "diff", "init", "--dir", migrations,
		"--to", "file://"+filepath.ToSlash(document), "--dev-url", dev)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", output))
	sqlText := readFirstMatchingFile(c, filepath.Join(work, "migrations"), "*_init.sql")
	c.Assert(sqlText, qt.Not(qt.Contains), `"public".`)

	for _, schema := range []string{"tenant_1", "tenant_2"} {
		output, err := runCompatVerb("migrate", "apply", "--dir", migrations,
			"--url", pinnedDevURL(c, targetURL, schema))
		c.Assert(err, qt.IsNil, qt.Commentf("%s", output))
	}

	var held, leaked int
	c.Assert(target.QueryRowContext(ctx, `SELECT count(*) FROM information_schema.tables
		WHERE table_schema IN ('tenant_1', 'tenant_2') AND table_name IN ('users', 'pets')`).Scan(&held), qt.IsNil)
	c.Assert(held, qt.Equals, 4)
	c.Assert(target.QueryRowContext(ctx, `SELECT count(*) FROM information_schema.tables
		WHERE table_schema = 'public'`).Scan(&leaked), qt.IsNil)
	c.Assert(leaked, qt.Equals, 0)
}

// TestAtlasCompatMigrateDiffKeepsTheNamesAQualifiedSQLFileWritesE2E plans one
// desired state from an HCL file and a SQL file that names the schema, on a dev
// URL pinned to it. The HCL names are written with the schema too: without it
// the table of the SQL file and the one it references were two schemas apart.
func TestAtlasCompatMigrateDiffKeepsTheNamesAQualifiedSQLFileWritesE2E(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()

	devDatabase := postgresScratchDevURL(c, "ptah_run_schema_mixed_dev")
	targetURL := postgresScratchDevURL(c, "ptah_run_schema_mixed_target")
	for _, databaseURL := range []string{devDatabase, targetURL} {
		db, err := sql.Open("pgx", databaseURL)
		c.Assert(err, qt.IsNil)
		_, err = db.ExecContext(ctx, "CREATE SCHEMA app")
		c.Assert(err, qt.IsNil)
		c.Assert(db.Close(), qt.IsNil)
	}
	work := c.TempDir()
	users := filepath.Join(work, "users.hcl")
	c.Assert(os.WriteFile(users, []byte(`schema "app" {}
table "users" {
  schema = schema.app
  column "id" { type = integer }
  primary_key { columns = [column.id] }
}
`), 0o600), qt.IsNil)
	pets := filepath.Join(work, "pets.sql")
	c.Assert(os.WriteFile(pets, []byte("CREATE TABLE app.pets (owner integer NOT NULL,\n"+
		"  CONSTRAINT pets_owner_fkey FOREIGN KEY (owner) REFERENCES app.users (id));\n"), 0o600), qt.IsNil)
	migrations := "file://" + filepath.ToSlash(filepath.Join(work, "migrations"))

	output, err := runCompatVerb("migrate", "diff", "init", "--dir", migrations,
		"--to", "file://"+filepath.ToSlash(users), "--to", "file://"+filepath.ToSlash(pets),
		"--dev-url", pinnedDevURL(c, devDatabase, "app"))
	c.Assert(err, qt.IsNil, qt.Commentf("%s", output))
	// Applied by a session in public, as a migration naming its schema can be.
	output, err = runCompatVerb("migrate", "apply", "--dir", migrations, "--url", pinnedDevURL(c, targetURL, "public"))
	c.Assert(err, qt.IsNil, qt.Commentf("%s", output))

	target, err := sql.Open("pgx", targetURL)
	c.Assert(err, qt.IsNil)
	defer target.Close()
	var referenced string
	c.Assert(target.QueryRowContext(ctx, `SELECT confrelid::regclass::text FROM pg_constraint
		WHERE conname = 'pets_owner_fkey'`).Scan(&referenced), qt.IsNil)
	c.Assert(referenced, qt.Equals, "app.users")
}

// TestAtlasCompatMigrateDiffAppliesToAnotherDatabaseE2E is the MySQL-family
// half, where a schema is a database: the file's schema is named as neither
// the dev database nor the one the migration is applied to.
func TestAtlasCompatMigrateDiffAppliesToAnotherDatabaseE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
		admin  dbtarget.Engine
	}{
		{name: "mysql", engine: dbtarget.MySQL, admin: dbtarget.MySQLAdmin},
		{name: "mariadb", engine: dbtarget.MariaDB, admin: dbtarget.MariaDBAdmin},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()
			admin, err := sql.Open("mysql", dbtarget.DriverDSN(c, test.admin))
			c.Assert(err, qt.IsNil)
			defer admin.Close()
			suffix := time.Now().UnixNano()
			devName, targetName := fmt.Sprintf("ptah_run_schema_dev_%d", suffix), fmt.Sprintf("ptah_run_schema_target_%d", suffix)
			for _, name := range []string{devName, targetName} {
				createMySQLDatabase(c, ctx, admin, name)
				defer dropMySQLDatabase(c, context.Background(), admin, name)
			}
			work := c.TempDir()
			document := filepath.Join(work, "schema.hcl")
			c.Assert(os.WriteFile(document, []byte(`schema "app" {}
table "users" {
  schema = schema.app
  column "id" { type = int }
}
`), 0o600), qt.IsNil)
			migrations := "file://" + filepath.ToSlash(filepath.Join(work, "migrations"))
			adminURL := dbtarget.URL(c, test.admin)

			output, err := runCompatVerb("migrate", "diff", "init", "--dir", migrations,
				"--to", "file://"+filepath.ToSlash(document), "--dev-url", replaceMySQLDatabaseName(c, adminURL, devName))
			c.Assert(err, qt.IsNil, qt.Commentf("%s", output))
			output, err = runCompatVerb("migrate", "apply", "--dir", migrations,
				"--url", replaceMySQLDatabaseName(c, adminURL, targetName))
			c.Assert(err, qt.IsNil, qt.Commentf("%s", output))

			c.Assert(mySQLTableCount(c, ctx, admin, targetName, "users"), qt.Equals, 1)
			c.Assert(mySQLTableCount(c, ctx, admin, devName, "users"), qt.Equals, 0)
		})
	}
}

// TestAtlasCompatMigrateDiffRefusesDatabaseSettingsE2E: a change to the
// character set of the database the dev URL names cannot be written without
// naming it, and the dev database's replay refuses the statement.
func TestAtlasCompatMigrateDiffRefusesDatabaseSettingsE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "mysql", engine: dbtarget.MySQLAdmin},
		{name: "mariadb", engine: dbtarget.MariaDBAdmin},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()
			admin, err := sql.Open("mysql", dbtarget.DriverDSN(c, test.engine))
			c.Assert(err, qt.IsNil)
			defer admin.Close()
			devName := fmt.Sprintf("ptah_run_schema_charset_%d", time.Now().UnixNano())
			createMySQLDatabase(c, ctx, admin, devName)
			defer dropMySQLDatabase(c, context.Background(), admin, devName)
			work := c.TempDir()
			document := filepath.Join(work, "schema.hcl")
			c.Assert(os.WriteFile(document, []byte(`schema "app" {
  charset = "latin1"
  collate = "latin1_swedish_ci"
}
`), 0o600), qt.IsNil)

			output, err := runCompatVerb("migrate", "diff", "init",
				"--dir", "file://"+filepath.ToSlash(filepath.Join(work, "migrations")),
				"--to", "file://"+filepath.ToSlash(document),
				"--dev-url", replaceMySQLDatabaseName(c, dbtarget.URL(c, test.engine), devName))

			c.Assert(err, qt.ErrorMatches, `the desired schema declares a character set or collation other than the dev database .*`,
				qt.Commentf("%s", output))
		})
	}
}
