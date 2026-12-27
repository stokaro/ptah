//go:build integration

package atlas_test

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/root"
	"ptah.run/internal/dbtarget"
)

func TestPostgresSelectionKeepsQuotedColumnTypes(t *testing.T) {
	c := qt.New(t)
	url := newCleanGateDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), nil)
	const schema = "CREATE TYPE \"Mood\" AS ENUM ('a','b'); CREATE DOMAIN \"Pos\" AS int CHECK (VALUE > 0); CREATE TABLE users(id int PRIMARY KEY,m \"Mood\",p \"Pos\"); CREATE TABLE other(id int);"
	path := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(path, []byte(schema), 0o600), qt.IsNil)
	args := []string{"schema", "apply", "--db-url", url, "--schema-file", path, "--include", "users"}
	first := runNativeExportCommand(c, append(args, "--auto-approve")...)
	c.Assert(first, qt.Contains, "CREATE TYPE")
	c.Assert(first, qt.Contains, "CREATE DOMAIN")
	c.Assert(first, qt.Not(qt.Contains), "other")
	namedSchemaExec(c, url, "INSERT INTO users VALUES (1,'a',1)")
	c.Assert(runNativeExportCommand(c, append(args, "--dry-run")...), qt.Contains, "Schema is synced")
}

func TestPostgresExcludedColumnRemovesChecksThatReadIt(t *testing.T) {
	for _, tc := range []struct {
		name, schema, exclude string
	}{
		{"table", "CREATE TABLE t(a int,b int,c int,CONSTRAINT t_ck CHECK(b<c))", "public.t.b"},
		{"column", "CREATE TABLE t(a int,b int CHECK(b<c),c int)", "public.t.c"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			url := newCleanGateDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), []string{tc.schema})
			path := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(path, []byte(tc.schema+";"), 0o600), qt.IsNil)
			out := runNativeExportCommand(c, "schema", "apply", "--db-url", url, "--schema-file", path, "--exclude", tc.exclude, "--auto-approve")
			c.Assert(out, qt.Contains, "Schema is synced")
		})
	}
}

func TestPostgresRoutineAttributesInInspectedHCL(t *testing.T) {
	c := qt.New(t)
	url := newCleanGateDatabase(c, dbtarget.URL(c, dbtarget.PostgreSQL), []string{
		"CREATE FUNCTION pa(a int DEFAULT 1) RETURNS int LANGUAGE sql IMMUTABLE STRICT LEAKPROOF PARALLEL SAFE AS 'select 7'",
		"CREATE FUNCTION pb(a int, OUT b int) RETURNS int LANGUAGE sql IMMUTABLE STRICT LEAKPROOF PARALLEL SAFE AS 'select 7'",
		"CREATE FUNCTION pc(VARIADIC c int[]) RETURNS int LANGUAGE sql IMMUTABLE STRICT LEAKPROOF PARALLEL SAFE AS 'select 7'",
	})
	var output, diagnostics bytes.Buffer
	cmd := root.NewRootCommand()
	cmd.SetOut(&output)
	cmd.SetErr(&diagnostics)
	cmd.SetArgs([]string{"schema", "inspect", "--db-url", url, "--format", "hcl"})
	c.Assert(cmd.ExecuteContext(c.Context()), qt.IsNil, qt.Commentf("%s", diagnostics.String()))
	hcl := output.String()
	for _, name := range []string{"strict", "leakproof", "parallel"} {
		c.Assert(strings.Count(hcl, name), qt.Equals, 3, qt.Commentf("%s", hcl))
	}
	path := filepath.Join(c.TempDir(), "schema.hcl")
	c.Assert(os.WriteFile(path, []byte(hcl), 0o600), qt.IsNil)
	out := runNativeExportCommand(c, "schema", "apply", "--db-url", url, "--schema-file", path, "--dry-run")
	c.Assert(out, qt.Contains, "Schema is synced")
}
