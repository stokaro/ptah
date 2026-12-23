package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/internal/sqlschema"
)

// TestCanParse answers for one document read alone. A statement that changes a
// table another document declares does not rule the dialect out, because the
// load that reads both can succeed.
func TestCanParse(t *testing.T) {
	const ephemeral = "CREATE TABLE t (a String, b String EPHEMERAL) ENGINE = MergeTree ORDER BY a;"
	tests := []struct {
		name    string
		dialect string
		source  string
		want    bool
	}{
		{"the grammar has the clause", "clickhouse", ephemeral, true},
		{"the grammar lacks the clause", "mysql", ephemeral, false},
		{"no grammar has the statement", "postgres", "CREATE TABEL t (id INT);", false},
		{"a policy on another document's table", "postgres", "CREATE POLICY p ON elsewhere USING (true);", true},
		{"a row policy another document declares", "clickhouse", "ALTER ROW POLICY p ON elsewhere USING 0;", true},
		{"a dialect that reads its documents as one load", "ydb", "ALTER TABLE elsewhere ADD COLUMN a Utf8;", true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			opts := sqlschema.Options{Owners: builtintest.Runtime().SQL()}

			c.Assert(sqlschema.CanParse([]byte(test.source), test.dialect, opts), qt.Equals, test.want)
		})
	}
}
