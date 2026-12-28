package mysql_test

import (
	"context"
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/mysql"
	"ptah.run/internal/readscope"
)

// plainTable and versionedTable are rows of the table list a MariaDB server
// answers: the ordinary table plain and the system-versioned table sv.
var (
	plainTable     = []driver.Value{"plain", "BASE TABLE", "", "utf8mb4_uca1400_ai_ci", "Dynamic", "", "", ""}
	versionedTable = []driver.Value{"sv", "SYSTEM VERSIONED", "", "utf8mb4_uca1400_ai_ci", "Dynamic", "", "", ""}
)

// readVersioned reads, under ctx, a fake MariaDB server whose selected
// database app holds the tables given, each with a primary key on id.
func readVersioned(c *qt.C, ctx context.Context, tables ...[]driver.Value) error {
	c.Helper()
	answer := func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		switch {
		case strings.Contains(query, "SELECT DATABASE()"):
			return dbtest.QueryResult{Columns: []string{"DATABASE()"}, Rows: [][]driver.Value{{"app"}}}, nil
		case strings.TrimSpace(query) == "SELECT VERSION()":
			return dbtest.QueryResult{Columns: []string{"VERSION()"}, Rows: [][]driver.Value{{dbtest.MariaDBVersion}}}, nil
		case strings.Contains(query, "TABLE_TYPE IN ('BASE TABLE'"):
			return dbtest.QueryResult{
				Columns: []string{"TABLE_NAME", "TABLE_TYPE", "TABLE_COMMENT", "TABLE_COLLATION", "ROW_FORMAT", "ENGINE", "DEFAULT_ENGINE", "CREATE_OPTIONS"},
				Rows:    tables,
			}, nil
		case strings.Contains(query, "FROM information_schema.STATISTICS s"):
			keys := make([][]driver.Value, 0, len(tables))
			for _, table := range tables {
				keys = append(keys, []driver.Value{"PRIMARY", table[0], "id", int64(0), "BTREE", nil, "A", "", int64(0), nil})
			}
			return dbtest.QueryResult{
				Columns: []string{"INDEX_NAME", "TABLE_NAME", "COLUMN_NAME", "NON_UNIQUE", "INDEX_TYPE", "SUB_PART", "COLLATION", "INDEX_COMMENT", "hidden", "expr"},
				Rows:    keys,
			}, nil
		case strings.HasPrefix(strings.TrimSpace(query), "SHOW CREATE TABLE"):
			return dbtest.QueryResult{
				Columns: []string{"Table", "Create Table"},
				Rows:    [][]driver.Value{{"t", "CREATE TABLE `t` (\n  `id` int(11) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB"}},
			}, nil
		}
		return dbtest.QueryResult{}, nil
	}
	db := dbtest.Open(c, dbtest.MySQLSession(dbtest.MariaDBVersion, dbtest.MySQLAllGrants, answer))
	_, err := mysql.NewMySQLReader(db.SQL, "").ReadSchemaContext(ctx)
	return err
}

// A read that keeps a system-versioned table is refused by name, since Ptah
// does not model system versioning and SQL written from the read would create
// the table without its history.
func TestReader_RefusesASystemVersionedTable_FailurePath(t *testing.T) {
	c := qt.New(t)

	err := readVersioned(c, c.Context(), plainTable, versionedTable)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `(?s).*unsupported feature: table "app.sv" is system-versioned \(WITH SYSTEM VERSIONING\), `+
		`which Ptah does not model`)

	err = readVersioned(c, readscope.LeaveOutWithFlag(c.Context()), plainTable, versionedTable)

	c.Assert(err, qt.ErrorMatches, `(?s).*which Ptah does not model; leave it out of the run with --exclude 'sv'`)
}

// A read refuses nothing where the database holds no system-versioned table,
// where the run's selectors leave the table out, and where the run reads no
// tables at all.
func TestReader_RefusesASystemVersionedTable_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		ctx    context.Context
		tables [][]driver.Value
	}{
		{name: "only ordinary tables", ctx: t.Context(), tables: [][]driver.Value{plainTable}},
		{name: "a selector leaves the table out", ctx: keepingTables(t.Context(), "plain"), tables: [][]driver.Value{plainTable, versionedTable}},
		{name: "nothing is written from the read", ctx: readscope.Report(t.Context()), tables: [][]driver.Value{plainTable, versionedTable}},
		{name: "the run reads no tables", ctx: readscope.Without(t.Context(), readscope.Tables), tables: [][]driver.Value{plainTable, versionedTable}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := readVersioned(c, test.ctx, test.tables...)

			c.Assert(err, qt.IsNil)
		})
	}
}
