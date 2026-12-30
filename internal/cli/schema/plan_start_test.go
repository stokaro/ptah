package schema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemaartifacttest"
)

func TestNativeFilePlanStart(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	const before = "CREATE TABLE users(id INTEGER PRIMARY KEY);"
	writeSchemaSQLFile(c, ".", "old.sql", before)
	writeSchemaSQLFile(c, ".", "new.sql", before+" CREATE TABLE orders(id INTEGER PRIMARY KEY);")
	out, err := runSchema("", "plan", "--from", "file://old.sql", "--schema-file", "new.sql", "--dev-url", "sqlite://dev.db", "--output", "add.plan.json")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(listSQLiteTables(c, "dev.db"), qt.HasLen, 0)
	seedSQLite(c, "target.db", before)
	args := []string{"apply", "--db-url", "sqlite://target.db", "--plan", "add.plan.json", "--auto-approve"}
	out, err = runSchema("", args...)
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(listSQLiteTables(c, "target.db"), qt.DeepEquals, []string{"orders", "ptah_schema_apply_log", "users"})
	_, err = runSchema("", args...)
	c.Assert(err, qt.IsNotNil)
}

func TestNativeRegistryPlanStart(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "User", Name: "users"}},
		Fields: []schemamodel.Field{{StructName: "User", Name: "id", Type: "INTEGER", Primary: true}},
	}
	host := schemaartifacttest.StartSchemaArtifactRegistry(c, "acme/app", "prod", db)
	writeSchemaSQLFile(c, ".", "next.sql", "CREATE TABLE users(id INTEGER PRIMARY KEY); CREATE TABLE extra(id INTEGER PRIMARY KEY);")
	out, err := runSchema("", "plan", "--from", "oci://"+host+"/acme/app:prod", "--plain-http", "--schema-file", "next.sql", "--dev-url", "sqlite://dev.db", "--dry-run")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, "extra")
	c.Assert(listSQLiteTables(c, "dev.db"), qt.HasLen, 0)
}

func TestFilePlanRejectsDirtyDev(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	seedSQLite(c, "dev.db", "CREATE TABLE keep_me(id INTEGER PRIMARY KEY);")
	writeSchemaSQLFile(c, ".", "next.sql", "CREATE TABLE users(id INTEGER PRIMARY KEY);")
	_, err := runSchema("", "plan", "--from", "next.sql", "--schema-file", "next.sql", "--dev-url", "sqlite://dev.db", "--dry-run")
	c.Assert(err, qt.IsNotNil)
	c.Assert(listSQLiteTables(c, "dev.db"), qt.DeepEquals, []string{"keep_me"})
}
