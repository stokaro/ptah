//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestSchemaApplyChangesAMariaDBColumnCheckE2E covers the server's column
// CHECK level, which cannot be removed with DROP CONSTRAINT. A second apply
// must see the result as synced.
func TestSchemaApplyChangesAMariaDBColumnCheckE2E(t *testing.T) {
	for _, test := range []struct {
		name, current, desired, wantSQL string
		wantChecks                      int
	}{
		{name: "remove check", current: "CREATE TABLE t(c int CHECK(c > 0));", desired: "CREATE TABLE t(c int);", wantSQL: "MODIFY COLUMN `c`"},
		{name: "change check", current: "CREATE TABLE t(c int CHECK(c > 0));", desired: "CREATE TABLE t(c int CHECK(c > 1));", wantSQL: "MODIFY COLUMN `c`", wantChecks: 1},
		{name: "require a nonempty JSON document", current: "CREATE TABLE t(c longtext);", desired: "CREATE TABLE t(c JSON CHECK (json_length(c) > 0));",
			wantSQL: "ADD CONSTRAINT `c` CHECK (json_valid(`c`) AND (json_length(c) > 0))", wantChecks: 1},
		{name: "change an inline JSON check", current: "CREATE TABLE t(c JSON);", desired: "CREATE TABLE t(c JSON CHECK (json_length(c) > 0));",
			wantSQL: "MODIFY COLUMN `c`", wantChecks: 1},
		{name: "replace json with longtext", current: "CREATE TABLE t(c json);", desired: "CREATE TABLE t(c longtext);", wantSQL: "MODIFY COLUMN `c`"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newCheckScratch(c, mariaDBCheckEngine)
			name, target := scratch.builtFrom(c, "column_check", test.current)
			schema := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(schema, []byte(test.desired), 0o600), qt.IsNil)

			plan := runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--dry-run")
			c.Assert(plan, qt.Contains, test.wantSQL)
			c.Assert(plan, qt.Not(qt.Contains), "DROP CONSTRAINT")
			runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")
			again := runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", schema, "--dry-run")
			c.Assert(again, qt.Contains, "Schema is synced")
			c.Assert(scratch.checks(c, name), qt.HasLen, test.wantChecks)
		})
	}
}
