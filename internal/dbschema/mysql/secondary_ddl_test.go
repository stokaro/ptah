package mysql_test

import (
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dialect/mysql/mysqlsecondary"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/mysql"
)

// secondaryDDL is the text MySQL 8.0.16 prints for a table whose comments hold
// the words of both clauses and whose column names need quotes.
const secondaryDDL = "CREATE TABLE `orders` (\n" +
	"  `id` bigint(20) NOT NULL,\n" +
	"  `odd``name, x` int(11) NOT SECONDARY DEFAULT NULL COMMENT 'a, b',\n" +
	"  `note` varchar(20) DEFAULT NULL COMMENT 'NOT SECONDARY',\n" +
	"  `sum` int(11) GENERATED ALWAYS AS ((`id` + 1)) VIRTUAL NOT SECONDARY,\n" +
	"  PRIMARY KEY (`id`)\n" +
	") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='SECONDARY_ENGINE=OTHER' SECONDARY_ENGINE=RAPID"

// answerSecondaryTable answers a reader of the database app as a server of
// version whose catalog hides both clauses of the table orders. shown counts the
// SHOW CREATE TABLE statements.
func answerSecondaryTable(version string, shown *int) dbtest.QueryHandler {
	columns := answerTypedColumns([]typedColumn{
		{"orders", "id", "bigint(20)"}, {"orders", "odd`name, x", "int(11)"}, {"orders", "note", "varchar(20)"}, {"orders", "sum", "int(11)"},
	})
	return dbtest.MySQLSession(version, dbtest.MySQLAllGrants, func(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
		if strings.HasPrefix(query, "SHOW CREATE TABLE") {
			*shown++
			return dbtest.QueryResult{Columns: []string{"Table", "Create Table"}, Rows: [][]driver.Value{{"orders", secondaryDDL}}}, nil
		}
		return columns(query, args)
	})
}

// MySQL 8.0.16 takes a secondary engine and a NOT SECONDARY column and shows
// neither in information_schema, so the read asks for the table's definition. A
// later release reports both in the catalog, and an earlier one has no column
// attribute, so neither is asked.
func TestReader_ReadsTheSecondaryClausesMySQL8016HidesInItsCatalog(t *testing.T) {
	hidden := map[string]bool{"id": false, "odd`name, x": true, "note": false, "sum": true}
	reported := map[string]bool{"id": false, "odd`name, x": false, "note": false, "sum": false}
	tests := []struct {
		version, engine string
		excluded        map[string]bool
		shown           int
	}{
		{version: "8.0.16", engine: "RAPID", excluded: hidden, shown: 1},
		{version: "8.0.16-debug", engine: "RAPID", excluded: hidden, shown: 1},
		{version: "8.0.17", excluded: reported},
		{version: "8.0.15", excluded: reported},
	}
	for _, test := range tests {
		t.Run(test.version, func(t *testing.T) {
			c := qt.New(t)
			shown := 0
			db := dbtest.Open(c, answerSecondaryTable(test.version, &shown))

			schema, err := mysql.NewMySQLReader(db.SQL).ReadSchemaContext(c.Context())

			c.Assert(err, qt.IsNil)
			c.Assert(schema.Tables, qt.HasLen, 1)
			engine, _, err := mysqlsecondary.Engine(schema.Tables[0].Facets)
			c.Assert(err, qt.IsNil)
			c.Assert(engine, qt.Equals, test.engine)
			excluded := make(map[string]bool)
			for _, column := range schema.Tables[0].Columns {
				excluded[column.Name], _, err = mysqlsecondary.Column(column.Facets)
				c.Assert(err, qt.IsNil)
			}
			c.Assert(excluded, qt.DeepEquals, test.excluded)
			c.Assert(shown, qt.Equals, test.shown)
		})
	}
}
