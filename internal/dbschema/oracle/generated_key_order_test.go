package oracle_test

import (
	"database/sql/driver"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/oracle"
)

// compositeKeysCatalog answers a read of the account APP that holds three
// tables with the columns A, B and C: GK with the key (B, A) Oracle named, GT
// with the key (A, B) Oracle named, and NK with the key (B, A) the account
// named.
func compositeKeysCatalog(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
	folded := strings.ToLower(query)
	switch {
	case strings.Contains(folded, "from all_tables t"):
		return dbtest.QueryResult{Columns: []string{"TABLE_NAME", "COMMENTS", "TEMPORARY", "KEPT"}, Rows: [][]driver.Value{
			{"GK", " ", "N", "N"}, {"GT", " ", "N", "N"}, {"NK", " ", "N", "N"},
		}}, nil
	case strings.Contains(folded, "from all_tab_cols c") && strings.Contains(folded, "c.data_default"):
		result := dbtest.QueryResult{Columns: []string{
			"TABLE_NAME", "COLUMN_NAME", "DATA_TYPE", "VECTOR_INFO", "CHAR_LENGTH", "CHAR_USED",
			"DATA_PRECISION", "DATA_SCALE", "NULLABLE", "COLUMN_ID",
			"IDENTITY_COLUMN", "VIRTUAL_COLUMN", "DATA_DEFAULT", "COMMENTS", "GENERATION_TYPE",
			"COLLATION", "DEFAULT_COLLATION", "DATA_TYPE_OWNER", "DATA_TYPE_MOD",
		}}
		for _, table := range []string{"GK", "GT", "NK"} {
			for position, column := range []string{"A", "B", "C"} {
				result.Rows = append(result.Rows, []driver.Value{
					table, column, "NUMBER", nil, nil, nil, int64(10), int64(0), map[bool]string{true: "Y", false: "N"}[column == "C"], int64(position + 1),
					"NO", "NO", nil, nil, nil, nil, nil, nil, nil,
				})
			}
		}
		return result, nil
	case strings.Contains(folded, "nvl(c.r_owner"):
		result := dbtest.QueryResult{Columns: []string{
			"CONSTRAINT_NAME", "CONSTRAINT_TYPE", "GENERATED", "TABLE_NAME", "SEARCH_CONDITION", "R_OWNER",
			"R_CONSTRAINT_NAME", "DELETE_RULE", "DEFERRABLE", "DEFERRED", "STATUS", "VALIDATED", "COLUMN_NAME", "POSITION",
		}}
		for _, key := range []struct{ name, generated, table, first, second string }{
			{"SYS_C001", "GENERATED NAME", "GK", "B", "A"}, {"SYS_C002", "GENERATED NAME", "GT", "A", "B"}, {"NK_PK", "USER NAME", "NK", "B", "A"},
		} {
			for position, column := range []string{key.first, key.second} {
				result.Rows = append(result.Rows, []driver.Value{
					key.name, "P", key.generated, key.table, " ", " ", " ", " ", "NOT DEFERRABLE", "IMMEDIATE", "ENABLED", "VALIDATED", column, int64(position + 1),
				})
			}
		}
		return result, nil
	}
	return dbtest.QueryResult{Columns: []string{"unused"}}, nil
}

// readCompositeKeys reads the account APP from compositeKeysCatalog.
func readCompositeKeys(c *qt.C) *catalog.Database {
	c.Helper()
	read, err := oracle.NewOracleReader(dbtest.Open(c, compositeKeysCatalog).SQL, "APP").ReadSchemaContext(c.Context())
	c.Assert(err, qt.IsNil)
	return read
}

// TestReader_KeepsTheOrderOfAKeyOracleNamed_HappyPath reads three composite
// keys. A key Oracle named is left to the flags of its columns, which say
// nothing about an order other than the table's, so the table carries that
// order. A key the account named is a constraint, and has it already.
func TestReader_KeepsTheOrderOfAKeyOracleNamed_HappyPath(t *testing.T) {
	c := qt.New(t)

	read := readCompositeKeys(c)

	orders := make(map[string][]string)
	keys := make(map[string][]string)
	for _, table := range read.Tables {
		orders[table.Name], keys[table.Name] = table.PrimaryKeyOrder, table.FlaggedPrimaryKey()
	}
	c.Assert(orders, qt.DeepEquals, map[string][]string{"GK": {"B", "A"}, "GT": nil, "NK": nil})
	c.Assert(keys["GK"], qt.DeepEquals, []string{"B", "A"})
	c.Assert(keys["GT"], qt.DeepEquals, []string{"A", "B"})
	c.Assert(read.Constraints, qt.HasLen, 1)
	c.Assert(read.Constraints[0].ColumnNames, qt.DeepEquals, []string{"B", "A"})
}

// TestGeneratedMigration_KeepsTheOrderOfAKeyOracleNamed_HappyPath plans from
// that read. The read as its own desired state plans nothing. A migration that
// drops the key of each table, and one that drops the tables, add each key back
// over its columns in key order.
func TestGeneratedMigration_KeepsTheOrderOfAKeyOracleNamed_HappyPath(t *testing.T) {
	c := qt.New(t)
	read := readCompositeKeys(c)
	unchanged := desiredFromRead(c, read)
	withoutKeys := desiredFromRead(c, read)
	for i := range withoutKeys.Tables {
		withoutKeys.Tables[i].PrimaryKey, withoutKeys.Tables[i].PrimaryKeyName = nil, ""
	}
	for i := range withoutKeys.Fields {
		withoutKeys.Fields[i].Primary = false
	}
	withoutKeys.Constraints = nil

	none, noneBack := generatedFromRead(c, read, unchanged)
	_, keysBack := generatedFromRead(c, read, withoutKeys)
	_, tablesBack := generatedFromRead(c, read, &schemamodel.Database{})

	c.Assert(none, qt.HasLen, 0)
	c.Assert(noneBack, qt.HasLen, 0)
	c.Assert(primaryKeyLists(keysBack), qt.DeepEquals, []string{"GK (B, A)", "GT (A, B)", "NK (B, A)"}, qt.Commentf("%s", strings.Join(keysBack, "\n")))
	c.Assert(primaryKeyLists(tablesBack), qt.DeepEquals, []string{"GK (B, A)", "GT (A, B)", "NK (B, A)"}, qt.Commentf("%s", strings.Join(tablesBack, "\n")))
}

// primaryKeyLists is the table and the column list of each PRIMARY KEY
// statements add, sorted.
func primaryKeyLists(statements []string) []string {
	var lists []string
	for _, statement := range statements {
		before, after, found := strings.Cut(statement, "PRIMARY KEY (")
		if !found {
			continue
		}
		columns, _, _ := strings.Cut(after, ")")
		lists = append(lists, strings.Fields(before)[2]+" ("+columns+")")
	}
	slices.Sort(lists)
	return lists
}
