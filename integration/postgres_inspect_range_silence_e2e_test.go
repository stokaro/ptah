//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// rangeSilenceTarget is the database the inspected documents are applied to:
// the table the sources declare, and a range type no source can name.
const rangeSilenceTarget = `CREATE TYPE floatrange AS RANGE (subtype = float8);
CREATE TABLE items (id integer NOT NULL);`

// rangeSilenceSources are the source files, one table each, in formats that
// have no syntax for a range type.
var rangeSilenceSources = map[string]string{
	"one.yaml": "tables:\n  items:\n    columns:\n      id:\n        type: integer\n        not_null: true\n",
	"one.dbml": "Table items {\n  id integer [not null]\n}\n",
}

// A document inspected from a YAML or DBML file on the dev database keeps the
// file's silence about range types, natively and on the compatibility surface,
// as HCL and as SQL. Applying the document leaves the range type of the target
// in place. The type owner writes the silence as a `range` header line; without
// it the document claims to describe every range type, and its apply plans
// DROP TYPE "public"."floatrange", while an apply of the source file itself
// plans nothing.
func TestInspectedSourceKeepsItsRangeSilenceE2E(t *testing.T) {
	adminURL := dbtarget.URL(t, dbtarget.PostgreSQL)
	nativeApply := []string{"schema", "apply", "--schema-file", "{out}", "--db-url", "{db}", "--dev-url", "{dev}", "--auto-approve"}
	compatApply := []string{"schema", "apply", "--to", "file://{out}", "--url", "{db}", "--dev-url", "{dev}", "--auto-approve"}
	tests := []struct {
		name, file, output string
		target             clirun.Target
		inspect, apply     []string
	}{
		{name: "native YAML as SQL", target: clirun.Ptah, file: "one.yaml", output: "out.sql", apply: nativeApply,
			inspect: []string{"schema", "inspect", "--schema-file", "{file}", "--dev-url", "{dev}", "--format", "sql"}},
		{name: "native YAML as HCL", target: clirun.Ptah, file: "one.yaml", output: "out.hcl", apply: nativeApply,
			inspect: []string{"schema", "inspect", "--schema-file", "{file}", "--dev-url", "{dev}", "--format", "hcl"}},
		{name: "native DBML as SQL", target: clirun.Ptah, file: "one.dbml", output: "out.sql", apply: nativeApply,
			inspect: []string{"schema", "inspect", "--schema-file", "{file}", "--dev-url", "{dev}", "--format", "sql"}},
		{name: "native DBML as HCL", target: clirun.Ptah, file: "one.dbml", output: "out.hcl", apply: nativeApply,
			inspect: []string{"schema", "inspect", "--schema-file", "{file}", "--dev-url", "{dev}", "--format", "hcl"}},
		{name: "compat YAML as HCL", target: clirun.Compat, file: "one.yaml", output: "out.hcl", apply: compatApply,
			inspect: []string{"schema", "inspect", "--url", "file://{file}", "--dev-url", "{dev}"}},
		{name: "compat YAML as SQL", target: clirun.Compat, file: "one.yaml", output: "out.sql", apply: compatApply,
			inspect: []string{"schema", "inspect", "--url", "file://{file}", "--dev-url", "{dev}", "--format", "{{ sql . }}"}},
		{name: "compat DBML as HCL", target: clirun.Compat, file: "one.dbml", output: "out.hcl", apply: compatApply,
			inspect: []string{"schema", "inspect", "--url", "file://{file}", "--dev-url", "{dev}"}},
		{name: "compat DBML as SQL", target: clirun.Compat, file: "one.dbml", output: "out.sql", apply: compatApply,
			inspect: []string{"schema", "inspect", "--url", "file://{file}", "--dev-url", "{dev}", "--format", "{{ sql . }}"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			admin := postgresAdmin(c, adminURL)
			name := fmt.Sprintf("ptah_range_silence_e2e_%d", time.Now().UnixNano())
			createE2EDatabase(c, c.Context(), admin, name)
			c.Cleanup(func() { dropE2EDatabase(c, context.Background(), admin, name) })
			dbURL := replaceDatabaseName(c, adminURL, name)
			execPostgresFamilySQL(c, c.Context(), dbURL, rangeSilenceTarget)
			dir := c.TempDir()
			c.Assert(os.WriteFile(filepath.Join(dir, test.file), []byte(rangeSilenceSources[test.file]), 0o600), qt.IsNil)
			out := filepath.Join(dir, test.output)
			values := strings.NewReplacer("{file}", filepath.ToSlash(filepath.Join(dir, test.file)),
				"{out}", filepath.ToSlash(out), "{db}", dbURL, "{dev}", postgresDevURL(c, admin, adminURL))
			options := clirun.Options{Dir: dir, Env: clirun.WithoutPtahVariables(os.Environ())}

			inspected := clirun.Run(c, test.target, options, replaceAll(values, test.inspect)...)
			c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", inspected.Stderr))
			c.Assert(os.WriteFile(out, []byte(inspected.Stdout), 0o600), qt.IsNil)
			applied := clirun.Run(c, test.target, options, replaceAll(values, test.apply)...)

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(applied.Stdout+applied.Stderr, qt.Not(qt.Contains), "DROP TYPE",
				qt.Commentf("document:\n%s", inspected.Stdout))
			c.Assert(rangeTypeCount(c, dbURL, "floatrange"), qt.Equals, 1)
		})
	}
}

// replaceAll is args with values' placeholders replaced in each.
func replaceAll(values *strings.Replacer, args []string) []string {
	replaced := make([]string, 0, len(args))
	for _, arg := range args {
		replaced = append(replaced, values.Replace(arg))
	}
	return replaced
}

// rangeTypeCount is the number of range types named name in the database
// dbURL names.
func rangeTypeCount(c *qt.C, dbURL, name string) int {
	c.Helper()
	db, err := sql.Open("pgx", postgresFamilyDriverURL(c, dbURL))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Assert(db.Close(), qt.IsNil) })
	var count int
	c.Assert(db.QueryRowContext(c.Context(), "SELECT count(*) FROM pg_type WHERE typname = $1 AND typtype = 'r'", name).Scan(&count), qt.IsNil)
	return count
}
