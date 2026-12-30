//go:build integration

package integration_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
)

// TestSchemaCompareE2E_APrecisionTheColumnHoldsIsNoChange builds one column of each
// spelling and compares the table with the statement that built it. `timestamp` and
// `timestamp(6)` are one type on PostgreSQL and two on MySQL, so the rows differ.
func TestSchemaCompareE2E_APrecisionTheColumnHoldsIsNoChange(t *testing.T) {
	tests := []struct {
		name   string
		engine columnTypeEngine
		types  []string
	}{
		{
			name: "postgres", engine: columnTypePostgres,
			types: []string{
				"timestamp", "timestamp(6)", "timestamp(3)", "timestamp(0)", "timestamptz", "timestamptz(6)", "timestamptz(3)",
				"timestamp(3) with time zone", "timestamp(3) without time zone", "time", "time(6)", "time(3)", "time(0)", "timetz",
				"timetz(3)", "time(3) with time zone", "interval", "interval(6)", "interval(3)", "timestamp(3)[]", "timestamptz[]",
			},
		},
		{
			name:   "cockroachdb",
			engine: columnTypeEngine{dialect: platform.CockroachDB, target: cockroachColumnTypeDatabase},
			types:  []string{"timestamp", "timestamp(6)", "timestamp(3)", "timestamptz", "timestamptz(3)", "time", "time(3)", "interval"},
		},
		{
			name: "mysql", engine: columnTypeMySQL,
			types: []string{"timestamp NULL", "timestamp(0) NULL", "timestamp(3) NULL", "datetime", "datetime(3)", "time", "time(3)"},
		},
		{
			name: "mariadb", engine: columnTypeMariaDB,
			types: []string{"timestamp NULL", "timestamp(0) NULL", "timestamp(3) NULL", "datetime", "datetime(3)", "time", "time(3)"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := test.engine.target(c)
			table := "CREATE TABLE t (id int PRIMARY KEY"
			for i, columnType := range test.types {
				table += fmt.Sprintf(", c%d %s", i, columnType)
			}
			table += ");\n"
			applyEngineFile(c, target, test.engine.dialect, table)
			schema := filepath.Join(t.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(schema, []byte(table), 0o600), qt.IsNil)

			output := runPtahNative(c, "schema", "compare", "--db-url", target, "--schema-file", schema)

			c.Assert(output, qt.Contains, "No schema differences detected.", qt.Commentf("%s", output))
		})
	}
}
