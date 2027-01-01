package mysql

// White-box testing required: the individual catalog column and table readers are package-local.

import (
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/dialect/mysql/mysqlsecondary"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/readscope"
)

func TestTableStorageKeepsEngineAndExplicitRowFormat(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(t, mysqlStorageCatalog(c))

	result, err := NewMySQLReader(db.SQL, "app").readTables(t.Context(), "app", "app", sessionAccount{version: "8.0.46"})

	c.Assert(err, qt.IsNil)
	tables := result.tables
	c.Assert(tables, qt.HasLen, 1)
	c.Assert(tables[0].RowFormat, qt.Equals, "Fixed")
	c.Assert(tables[0].RowFormatExplicit, qt.IsTrue)
	observed, found, err := tables[0].Facets.Get(mysqlschema.TableKind)
	c.Assert(err, qt.IsNil)
	c.Assert(found, qt.IsTrue)
	c.Assert(observed.(*mysqlschema.ObservedTable).Desired().Engine, qt.Equals, "MyISAM")
	c.Assert(result.storageNotes, qt.HasLen, 1)
	c.Assert(result.storageNotes[0].Name, qt.Equals, "events STATS_PERSISTENT")
}

func TestColumnReadRefusesProtectedAttributesOnSelectedTables(t *testing.T) {
	tests := []struct {
		extra string
		srs   driver.Value
		name  string
	}{
		{extra: "on update CURRENT_TIMESTAMP INVISIBLE", name: "INVISIBLE"},
		{srs: int64(4326), name: "SRID"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.Open(t, func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
				c.Check(query, qt.Contains, "SRS_ID")
				return dbtest.QueryResult{Columns: columnsColumns, Rows: [][]driver.Value{
					{"areas", "value", "point", "point", "YES", nil, nil, nil, nil, int64(1), nil, nil, test.extra, nil, "", test.srs},
				}}, nil
			})
			reader := NewMySQLReader(db.SQL, "app")
			account := sessionAccount{version: "8.0.46"}
			_, err := reader.readColumnsByTable(t.Context(), "app", "app", account)
			c.Assert(err, qt.ErrorMatches, ".*value.*areas.*"+test.name+".*")
			excluded := readscope.Selecting(t.Context(), func(readscope.Read) []bool { return []bool{false} })
			_, err = reader.readColumnsByTable(excluded, "app", "app", account)
			c.Assert(err, qt.IsNil)
		})
	}
}

func TestColumnUpdateExpressionStopsBeforeItsVisibility(t *testing.T) {
	c := qt.New(t)
	c.Assert(mysqlUpdateExpression("DEFAULT_GENERATED on update CURRENT_TIMESTAMP(3) INVISIBLE"), qt.Equals, "CURRENT_TIMESTAMP(3)")
	c.Assert(mysqlUpdateExpression("DEFAULT_GENERATED on update CURRENT_TIMESTAMP NOT SECONDARY"), qt.Equals, "CURRENT_TIMESTAMP")
}

// The secondary engine is the owner's observation rather than an option the
// model does not hold, and whether the table is loaded into it is no part of
// the schema.
func TestTableStorageObservesTheSecondaryEngine(t *testing.T) {
	c := qt.New(t)
	table := &catalog.Table{Name: "orders"}

	notes, err := noteTableStorage(table, `row_format=DYNAMIC SECONDARY_ENGINE="RAPID" SECONDARY_LOAD="1" STATS_PERSISTENT=1`)

	c.Assert(err, qt.IsNil)
	c.Assert(notes, qt.HasLen, 1)
	c.Assert(notes[0].Name, qt.Equals, "orders STATS_PERSISTENT")
	engine, stated, err := mysqlsecondary.Engine(table.Facets)
	c.Assert(err, qt.IsNil)
	c.Assert(stated, qt.IsTrue)
	c.Assert(engine, qt.Equals, "RAPID")
}

func TestColumnReadObservesAColumnKeptOutOfTheSecondaryEngine(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(t, func(string, []driver.NamedValue) (dbtest.QueryResult, error) {
		return dbtest.QueryResult{Columns: columnsColumns, Rows: [][]driver.Value{
			{"orders", "id", "bigint", "bigint", "NO", nil, nil, nil, nil, int64(1), nil, nil, "auto_increment", nil, "", nil},
			{"orders", "changed", "timestamp", "timestamp", "YES", nil, nil, nil, nil, int64(2), nil, nil, "on update CURRENT_TIMESTAMP NOT SECONDARY", nil, "", nil},
		}}, nil
	})

	columns, err := NewMySQLReader(db.SQL, "app").readColumnsByTable(t.Context(), "app", "app", sessionAccount{version: "8.0.46"})

	c.Assert(err, qt.IsNil)
	c.Assert(columns["orders"], qt.HasLen, 2)
	_, stated, err := mysqlsecondary.Column(columns["orders"][0].Facets)
	c.Assert(err, qt.IsNil)
	c.Assert(stated, qt.IsFalse)
	excluded, stated, err := mysqlsecondary.Column(columns["orders"][1].Facets)
	c.Assert(err, qt.IsNil)
	c.Assert(stated, qt.IsTrue)
	c.Assert(excluded, qt.IsTrue)
	settings, _, err := mysqlschema.Settings(columns["orders"][1].Facets)
	c.Assert(err, qt.IsNil)
	c.Assert(settings.OnUpdate, qt.Equals, "CURRENT_TIMESTAMP")
}

func mysqlStorageCatalog(c *qt.C) dbtest.QueryHandler {
	return func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		if !strings.Contains(query, "FROM information_schema.TABLES") {
			return dbtest.QueryResult{}, nil
		}
		c.Check(query, qt.Contains, "@@default_storage_engine")
		return dbtest.QueryResult{Columns: []string{"name", "type", "comment", "collation", "format", "engine", "default", "options"},
			Rows: [][]driver.Value{{"events", "BASE TABLE", "", "", "Fixed", "MyISAM", "InnoDB", "row_format=FIXED stats_persistent=0"}}}, nil
	}
}
