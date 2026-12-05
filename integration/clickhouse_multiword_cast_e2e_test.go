//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// clickHouseMultiWordCastSchema casts to type names of several words in a
// sorting key, a skipping index and defaults, once in the string of a
// two-argument CAST and once with ::, and to a tuple whose element is named
// by a keyword in double quotes. ClickHouse stores each type name of several
// words in upper case, and 26.11 quotes the keyword element name where 24.10
// writes it bare.
const clickHouseMultiWordCastSchema = "CREATE TABLE casts (\n" +
	"  id Int32,\n" +
	"  e Int32,\n" +
	"  w Float64 DEFAULT CAST(e AS Double Precision),\n" +
	"  v Float64 DEFAULT CAST(e, 'double precision'),\n" +
	"  p Tuple(x Float64, y UInt32) DEFAULT CAST((e, e) AS Tuple(x double precision, y int unsigned)),\n" +
	"  s String DEFAULT toString(CAST(tuple(e) AS Tuple(\"select\" Int32))),\n" +
	"  u Float64 DEFAULT e::double precision + 1,\n" +
	"  INDEX i CAST(e AS int unsigned) TYPE minmax GRANULARITY 1\n" +
	") ENGINE = MergeTree\n" +
	"ORDER BY (id, CAST(e AS Double Precision));\n"

// clickHouseMultiWordCastSchemaChanged casts w's default to another type of
// two words, which the comparison has to see as a change.
const clickHouseMultiWordCastSchemaChanged = "CREATE TABLE casts (\n" +
	"  id Int32,\n" +
	"  e Int32,\n" +
	"  w Float64 DEFAULT CAST(e AS int unsigned),\n" +
	"  v Float64 DEFAULT CAST(e, 'double precision'),\n" +
	"  p Tuple(x Float64, y UInt32) DEFAULT CAST((e, e) AS Tuple(x double precision, y int unsigned)),\n" +
	"  s String DEFAULT toString(CAST(tuple(e) AS Tuple(\"select\" Int32))),\n" +
	"  u Float64 DEFAULT e::double precision + 1,\n" +
	"  INDEX i CAST(e AS int unsigned) TYPE minmax GRANULARITY 1\n" +
	") ENGINE = MergeTree\n" +
	"ORDER BY (id, CAST(e AS Double Precision));\n"

// multiWordCastReads reads the defaults, the skipping index and the sorting key
// of casts as the server stores them.
var multiWordCastReads = []string{
	"SELECT concat(name, ' ', default_expression) FROM system.columns " +
		"WHERE database = currentDatabase() AND table = 'casts' AND default_kind = 'DEFAULT'",
	"SELECT concat(expr, ' | ', sorting_key) FROM system.data_skipping_indices AS i " +
		"JOIN system.tables AS t ON t.database = i.database AND t.name = i.table " +
		"WHERE i.database = currentDatabase() AND i.table = 'casts'",
}

// TestApplyConvergesOnAClickHouseMultiWordCastE2E applies
// clickHouseMultiWordCastSchema twice, and the second apply plans nothing:
// each comparison reads the type name the server stores in upper case, and
// the element name it quotes or not, as the one the file declares. Compared
// with the type as written, the second apply plans the sorting key and the
// index again, and refuses the key as a rewrite of the table. A change of one
// cast type is still planned, and only that column is.
func TestApplyConvergesOnAClickHouseMultiWordCastE2E(t *testing.T) {
	c := qt.New(t)
	tests := []struct {
		server string
		url    string
		wantS  string
	}{
		{server: "current", url: dbtarget.URL(c, dbtarget.ClickHouse), wantS: "s toString(CAST(tuple(e), 'Tuple(`select` Int32)'))"},
		{server: "24.10", url: dbtarget.URL(c, dbtarget.ClickHouse2410), wantS: "s toString(CAST(tuple(e), 'Tuple(select Int32)'))"},
	}
	for _, test := range tests {
		t.Run(test.server, func(t *testing.T) {
			c := qt.New(t)
			database := createdDevDialectDatabase(c, test.url, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			file := filepath.Join(c.TempDir(), "schema.sql")
			args := []string{"schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve"}
			apply := func(schema string) [2]string {
				c.Helper()
				c.Assert(os.WriteFile(file, []byte(schema), 0o600), qt.IsNil)
				applied := runPtahIn(c, args...)
				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				again := runPtahIn(c, args...)
				c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
				return [2]string{applied.Stdout, again.Stdout}
			}

			created := apply(clickHouseMultiWordCastSchema)
			createdRead := catalogReadBack(c, database, multiWordCastReads)
			changed := apply(clickHouseMultiWordCastSchemaChanged)

			synced := "Schema is synced, no changes to be made.\n"
			c.Assert(created[1], qt.Equals, synced)
			c.Assert(createdRead, qt.DeepEquals, [][]string{
				{
					"p CAST((e, e), 'Tuple(x DOUBLE PRECISION, y INT UNSIGNED)')",
					test.wantS,
					"u CAST(e, 'DOUBLE PRECISION') + 1",
					"v CAST(e, 'double precision')",
					"w CAST(e, 'DOUBLE PRECISION')",
				},
				{"CAST(e, 'INT UNSIGNED') | id, CAST(e, 'DOUBLE PRECISION')"},
			})
			c.Assert(changed[0], qt.Contains, "MODIFY COLUMN `w`")
			c.Assert(changed[0], qt.Not(qt.Contains), "`v`")
			c.Assert(changed[0], qt.Not(qt.Contains), "`p`")
			c.Assert(changed[0], qt.Not(qt.Contains), "`s`")
			c.Assert(changed[0], qt.Not(qt.Contains), "`u`")
			c.Assert(changed[1], qt.Equals, synced)
		})
	}
}
