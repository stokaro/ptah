//go:build integration

package integration_test

import (
	"strconv"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// alignmentLintOutput is what the native linter says of up.
func alignmentLintOutput(c *qt.C, up string) string {
	c.Helper()
	out, err := runPtahNativeOutcome("migrations", "lint", "--migrations-dir", writeMigration(c, up), "--dialect", "postgres", "--fail-on", "none")
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	return out
}

// TestColumnAlignmentLint_TheOrderItReportsCostsRowsLive fills a table in the
// declared order and one with the widest alignment first, and compares the size
// of both with what the linter says of the declared order. The rule reports the
// order that takes more pages and no other.
func TestColumnAlignmentLint_TheOrderItReportsCostsRowsLive(t *testing.T) {
	tests := []struct {
		name, declared, ordered string
		larger                  bool
	}{
		{name: "integer and bigint in turn", declared: "a int DEFAULT 1, b bigint DEFAULT 1, c int DEFAULT 1, d bigint DEFAULT 1",
			ordered: "b bigint DEFAULT 1, d bigint DEFAULT 1, a int DEFAULT 1, c int DEFAULT 1", larger: true},
		{name: "text beside boolean and bigint", declared: "a boolean DEFAULT true, b bigint DEFAULT 1, x text DEFAULT 'text', c boolean DEFAULT true, d bigint DEFAULT 1",
			ordered: "b bigint DEFAULT 1, d bigint DEFAULT 1, a boolean DEFAULT true, c boolean DEFAULT true, x text DEFAULT 'text'", larger: true},
		{name: "one boolean ahead of a time, beside text of any length",
			declared: "a boolean DEFAULT true, b timestamptz DEFAULT now(), x text DEFAULT repeat('x', (random() * 40)::int)",
			ordered:  "b timestamptz DEFAULT now(), a boolean DEFAULT true, x text DEFAULT repeat('x', (random() * 40)::int)", larger: true},
		{name: "boolean and uuid", declared: "a boolean DEFAULT true, u uuid DEFAULT '5a0a7c9a-3c0b-4d44-9f5e-1f2a3b4c5d6e'",
			ordered: "u uuid DEFAULT '5a0a7c9a-3c0b-4d44-9f5e-1f2a3b4c5d6e', a boolean DEFAULT true"},
		{name: "boolean and bigint", declared: "a boolean DEFAULT true, b bigint DEFAULT 1", ordered: "b bigint DEFAULT 1, a boolean DEFAULT true"},
	}
	for _, engine := range []dbtarget.Engine{dbtarget.PostgreSQL, dbtarget.PostgreSQL13} {
		for _, test := range tests {
			t.Run(engine.String()+" "+test.name, func(t *testing.T) {
				c := qt.New(t)
				target := scratchBuiltFrom(c, engine, "CREATE TABLE declared ("+test.declared+")", "CREATE TABLE ordered ("+test.ordered+")",
					"INSERT INTO declared SELECT FROM generate_series(1, 20000)", "INSERT INTO ordered SELECT FROM generate_series(1, 20000)")

				out := alignmentLintOutput(c, "CREATE TABLE declared ("+test.declared+");\n")

				c.Assert(strings.Contains(out, "design/column-alignment"), qt.Equals, test.larger, qt.Commentf("%s", out))
				c.Assert(readStrings(c, target, "SELECT (pg_relation_size('declared') > pg_relation_size('ordered'))::text"),
					qt.DeepEquals, []string{strconv.FormatBool(test.larger)})
			})
		}
	}
}

// TestColumnAlignmentLint_CountsARowAsTheServerStoresItLive stores one row with
// three columns of each fixed-size type, a boolean ahead of each, and compares
// the bytes the linter says that order takes with the bytes the server stored.
func TestColumnAlignmentLint_CountsARowAsTheServerStoresItLive(t *testing.T) {
	types := []struct{ name, value string }{
		{"integer", "1"}, {"bigint", "1"}, {"real", "1"}, {"double precision", "1"}, {"money", "1"}, {"oid", "1"}, {"date", "2026-01-02"},
		{"time", "10:00"}, {"timetz", "10:00+02"}, {"interval", "1 day"}, {"timestamp", "2026-01-02"}, {"timestamptz", "2026-01-02"},
		{"macaddr8", "08:00:2b:01:02:03:04:05"}, {"pg_lsn", "0/1"}, {"xid8", "1"}, {"point", "(1,1)"}, {"line", "{1,1,1}"},
		{"lseg", "[(0,0),(1,1)]"}, {"box", "(1,1),(0,0)"}, {"circle", "<(0,0),1>"},
	}
	for _, engine := range []dbtarget.Engine{dbtarget.PostgreSQL, dbtarget.PostgreSQL13} {
		for _, test := range types {
			t.Run(engine.String()+" "+test.name, func(t *testing.T) {
				c := qt.New(t)
				column := test.name + " DEFAULT '" + test.value + "'"
				table := "CREATE TABLE t (a boolean DEFAULT true, x " + column + ", b boolean DEFAULT true, y " + column + ", c boolean DEFAULT true, z " + column + ")"
				target := scratchBuiltFrom(c, engine, table, "INSERT INTO t DEFAULT VALUES")

				out := alignmentLintOutput(c, table+";\n")

				// 24 bytes are the header of the row, and the server rounds a stored row
				// up to 8.
				stored := readInt(c, target, "SELECT (pg_column_size(t.*) - 24 + 7) / 8 * 8 FROM t")
				c.Assert(out, qt.Contains, "the fixed-size columns take "+strconv.Itoa(stored)+" bytes of each row in this order")
			})
		}
	}
}

// TestColumnAlignmentLint_TypesThatFillTheGapAreNotReportedLive is the control:
// a type that starts at any byte or at every second one loses no 8 bytes behind
// a boolean, and the server stores the row in the size of the ordered one.
func TestColumnAlignmentLint_TypesThatFillTheGapAreNotReportedLive(t *testing.T) {
	for _, test := range []struct{ name, value string }{
		{"smallint", "1"}, {"uuid", "5a0a7c9a-3c0b-4d44-9f5e-1f2a3b4c5d6e"}, {"name", "n"}, {"macaddr", "08:00:2b:01:02:03"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			flag, column := "boolean DEFAULT true", test.name+" DEFAULT '"+test.value+"'"
			table := "CREATE TABLE t (a " + flag + ", x " + column + ", b " + flag + ", y " + column + ", c " + flag + ", z " + column + ")"
			target := scratchBuiltFrom(c, dbtarget.PostgreSQL, table, "INSERT INTO t DEFAULT VALUES",
				"CREATE TABLE o (x "+column+", y "+column+", z "+column+", a "+flag+", b "+flag+", c "+flag+")", "INSERT INTO o DEFAULT VALUES")

			out := alignmentLintOutput(c, table+";\n")

			c.Assert(out, qt.Not(qt.Contains), "design/column-alignment")
			c.Assert(readStrings(c, target, "SELECT ((SELECT (pg_column_size(t.*) + 7) / 8 FROM t) = (SELECT (pg_column_size(o.*) + 7) / 8 FROM o))::text"), qt.DeepEquals, []string{"true"})
		})
	}
}
