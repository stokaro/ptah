package oracle_test

import (
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/oracle"
	"ptah.run/internal/oraclephysical"
)

// physicalCatalog is globalTemporaryCatalog with the PCTFREE and INITRANS
// each table and index holds: the table T1 and its index T1_A hold the
// values given, and the global temporary table GTT and its index hold the
// defaults, as the catalog lists them.
func physicalCatalog(table, index []driver.Value) dbtest.QueryHandler {
	return func(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
		folded := strings.ToLower(query)
		switch {
		case strings.Contains(folded, "from all_tables pt"):
			return dbtest.QueryResult{Columns: []string{"TABLE_NAME", "PCT_FREE", "INI_TRANS"}, Rows: [][]driver.Value{
				{"GTT", int64(10), int64(1)}, append([]driver.Value{"T1"}, table...),
			}}, nil
		case strings.Contains(folded, "from all_indexes px"):
			return dbtest.QueryResult{Columns: []string{"INDEX_NAME", "PCT_FREE", "INI_TRANS"}, Rows: [][]driver.Value{
				{"GTT_A", int64(10), int64(2)}, append([]driver.Value{"T1_A"}, index...),
			}}, nil
		}
		return globalTemporaryCatalog(query, args)
	}
}

// readPhysical reads the account APP from physicalCatalog.
func readPhysical(c *qt.C, table, index []driver.Value) *catalog.Database {
	c.Helper()
	db := dbtest.Open(c, physicalCatalog(table, index))
	read, err := oracle.NewOracleReader(db.SQL, "APP").ReadSchemaContext(c.Context())
	c.Assert(err, qt.IsNil)
	return read
}

// TestReader_PhysicalAttributes_HappyPath reads the attributes a table and an
// index hold where they differ from the defaults, and nothing where they equal
// them or where the object keeps them elsewhere: the catalog lists NULL for a
// partitioned table, and 0 for an index-organized table and a vector index.
// Read as values, the zeros stop the read of the whole account.
func TestReader_PhysicalAttributes_HappyPath(t *testing.T) {
	tests := []struct {
		name         string
		table, index []driver.Value
		wantTable    oraclephysical.Attributes
		wantIndex    oraclephysical.Attributes
		tableHeld    bool
		indexHeld    bool
	}{
		{
			name:  "values other than the defaults",
			table: []driver.Value{int64(20), int64(4)}, index: []driver.Value{int64(15), int64(3)},
			wantTable: oraclephysical.Attributes{PctFree: 20, IniTrans: 4}, wantIndex: oraclephysical.Attributes{PctFree: 15, IniTrans: 3},
			tableHeld: true, indexHeld: true,
		},
		{
			name:  "the defaults",
			table: []driver.Value{int64(10), int64(1)}, index: []driver.Value{int64(10), int64(2)},
			wantTable: oraclephysical.Attributes{PctFree: 10, IniTrans: 1}, wantIndex: oraclephysical.Attributes{PctFree: 10, IniTrans: 2},
		},
		{
			name:  "NULL",
			table: []driver.Value{nil, nil}, index: []driver.Value{nil, nil},
			wantTable: oraclephysical.Attributes{PctFree: 10, IniTrans: 1}, wantIndex: oraclephysical.Attributes{PctFree: 10, IniTrans: 2},
		},
		{
			name:  "the zeros of an index-organized table and a vector index",
			table: []driver.Value{int64(0), int64(0)}, index: []driver.Value{int64(0), int64(0)},
			wantTable: oraclephysical.Attributes{PctFree: 10, IniTrans: 1}, wantIndex: oraclephysical.Attributes{PctFree: 10, IniTrans: 2},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			read := readPhysical(c, test.table, test.index)
			c.Assert(read.Tables, qt.HasLen, 1)
			table, held, err := oraclephysical.Of(read.Tables[0].Facets, objectidentity.KindTable)
			c.Assert(err, qt.IsNil)
			c.Assert(table, qt.Equals, test.wantTable)
			c.Assert(held, qt.Equals, test.tableHeld)
			c.Assert(read.Indexes, qt.HasLen, 1)
			index, held, err := oraclephysical.Of(read.Indexes[0].Facets, objectidentity.KindIndex)
			c.Assert(err, qt.IsNil)
			c.Assert(index, qt.Equals, test.wantIndex)
			c.Assert(held, qt.Equals, test.indexHeld)
		})
	}
}

// TestReader_PhysicalAttributes_ClaimsTheRead claims that the read describes
// the attributes, which is what makes an object without a value one holding
// the defaults.
func TestReader_PhysicalAttributes_ClaimsTheRead(t *testing.T) {
	c := qt.New(t)
	read := readPhysical(c, []driver.Value{int64(10), int64(1)}, []driver.Value{int64(10), int64(2)})
	table := objectidentity.NewBuilder(identifier.ForDialect(platform.Oracle)).TableParts("", "T1")
	c.Assert(read.FeatureCoverage.Lookup(oraclephysical.Kind, table).State, qt.Equals, schemaext.Complete)
}
