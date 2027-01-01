package oraclephysical_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/oraclephysical"
	"ptah.run/internal/planstyle"
	"ptah.run/migration/generator"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// described is the claim an Oracle schema file and a read make: an object
// without a value holds the defaults.
var described = must.Must(oraclephysical.Coverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil))

// physicalSchema declares the table pa_t and its index pa_t_name with the
// attributes given, nil for none, and the coverage given.
func physicalSchema(c *qt.C, table, index *oraclephysical.Attributes, coverage schemaext.Coverage) schemamodel.Database {
	c.Helper()
	facets := func(kind objectidentity.Kind, attributes *oraclephysical.Attributes) schemaext.Facets {
		if attributes == nil {
			return schemaext.Facets{}
		}
		return must.Must(oraclephysical.With(schemaext.Facets{}, kind, *attributes))
	}
	db := schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "pa_t", Facets: facets(objectidentity.KindTable, table)}},
		Fields: []schemamodel.Field{
			{StructName: "T", FieldName: "ID", Name: "id", Type: "NUMBER", Primary: true},
			{StructName: "T", FieldName: "Name", Name: "name", Type: "VARCHAR2(40)", Nullable: true},
		},
		Indexes: []schemamodel.Index{{StructName: "T", Name: "pa_t_name", TableName: "pa_t", Fields: []string{"name"},
			Facets: facets(objectidentity.KindIndex, index)}},
		FeatureCoverage: coverage,
	}
	return db
}

// physicalRead is what a read of a database holding current finds: the
// catalog the bundled conversion makes of it.
func physicalRead(c *qt.C, current schemamodel.Database) *catalog.Database {
	c.Helper()
	schemamodel.Finalize(&current)
	read, err := goschematodb.ToDBSchema(c.Context(), &current, platform.Oracle, builtintest.Runtime())
	c.Assert(err, qt.IsNil)
	return read
}

// physicalMigration plans the migration from read to desired and its
// rollback, the way `ptah migrations generate` plans them, and returns their
// statements.
func physicalMigration(c *qt.C, desired schemamodel.Database, read *catalog.Database) (up, down []string) {
	c.Helper()
	schemamodel.Finalize(&desired)
	runtime := builtintest.Runtime()
	diff, err := schemadiff.CompareWithDialect(c.Context(), &desired, read, platform.Oracle, runtime)
	c.Assert(err, qt.IsNil)
	plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: &desired, CurrentSchema: read, Dialect: platform.Oracle,
		Policy: generator.BidirectionalPlanPolicy{Statements: planstyle.Statements},
	})
	c.Assert(err, qt.IsNil)
	options := planext.Options{Capabilities: capability.ForDialect(platform.Oracle), Statements: planstyle.Statements}
	up, err = planner.GenerateSchemaDiffSQLStatementsWithOptions(c.Context(), runtime, plan.Forward.Diff, platform.Oracle, options)
	c.Assert(err, qt.IsNil)
	down, err = planner.GenerateSchemaDiffSQLStatementsWithOptions(c.Context(), runtime, plan.Reverse.Diff, platform.Oracle, options)
	c.Assert(err, qt.IsNil)
	return up, down
}

// The notes the plan writes before each rewrite.
const (
	moveNote    = "-- MOVE ONLINE rewrites every block of the table with the new PCTFREE and INITRANS; on a large table this takes time and space\n"
	rebuildNote = "-- REBUILD ONLINE rewrites every block of index pa_t_name with the new PCTFREE and INITRANS; on a large index this takes time and space\n"
)

// TestPlan_HappyPath plans a change of a table's or an index's attributes as
// the statement that rewrites the object, with its note, and the rollback as
// the statement that rewrites it with the attributes it held. An object
// without a value holds the defaults where the declaration describes the
// attributes, and keeps what it holds where the source has no syntax for them.
func TestPlan_HappyPath(t *testing.T) {
	tests := []struct {
		name                     string
		desiredTable, desiredIdx *oraclephysical.Attributes
		coverage                 schemaext.Coverage
		currentTable, currentIdx *oraclephysical.Attributes
		up, down                 []string
	}{
		{
			name:         "a changed table",
			desiredTable: &oraclephysical.Attributes{PctFree: 25, IniTrans: 4}, coverage: described,
			currentTable: &oraclephysical.Attributes{PctFree: 20, IniTrans: 4},
			up:           []string{moveNote + "ALTER TABLE pa_t MOVE ONLINE PCTFREE 25 INITRANS 4"},
			down:         []string{moveNote + "ALTER TABLE pa_t MOVE ONLINE PCTFREE 20 INITRANS 4"},
		},
		{
			name:       "a changed index",
			desiredIdx: &oraclephysical.Attributes{PctFree: 15, IniTrans: 5}, coverage: described,
			currentIdx: &oraclephysical.Attributes{PctFree: 15, IniTrans: 3},
			up:         []string{rebuildNote + "ALTER INDEX pa_t_name REBUILD ONLINE PCTFREE 15 INITRANS 5"},
			down:       []string{rebuildNote + "ALTER INDEX pa_t_name REBUILD ONLINE PCTFREE 15 INITRANS 3"},
		},
		{
			name:         "the declaration states the defaults by leaving them out",
			coverage:     described,
			currentTable: &oraclephysical.Attributes{PctFree: 20, IniTrans: 4}, currentIdx: &oraclephysical.Attributes{PctFree: 15, IniTrans: 3},
			up: []string{
				rebuildNote + "ALTER INDEX pa_t_name REBUILD ONLINE PCTFREE 10 INITRANS 2",
				moveNote + "ALTER TABLE pa_t MOVE ONLINE PCTFREE 10 INITRANS 1",
			},
			down: []string{
				rebuildNote + "ALTER INDEX pa_t_name REBUILD ONLINE PCTFREE 15 INITRANS 3",
				moveNote + "ALTER TABLE pa_t MOVE ONLINE PCTFREE 20 INITRANS 4",
			},
		},
		{
			name:         "a source with no syntax for them says nothing",
			currentTable: &oraclephysical.Attributes{PctFree: 20, IniTrans: 4}, currentIdx: &oraclephysical.Attributes{PctFree: 15, IniTrans: 3},
			up: make([]string, 0), down: make([]string, 0),
		},
		{
			name:         "equal attributes",
			desiredTable: &oraclephysical.Attributes{PctFree: 20, IniTrans: 4}, desiredIdx: &oraclephysical.Attributes{PctFree: 15, IniTrans: 3}, coverage: described,
			currentTable: &oraclephysical.Attributes{PctFree: 20, IniTrans: 4}, currentIdx: &oraclephysical.Attributes{PctFree: 15, IniTrans: 3},
			up: make([]string, 0), down: make([]string, 0),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			read := physicalRead(c, physicalSchema(c, test.currentTable, test.currentIdx, described))
			up, down := physicalMigration(c, physicalSchema(c, test.desiredTable, test.desiredIdx, test.coverage), read)
			c.Assert(up, qt.DeepEquals, test.up)
			c.Assert(down, qt.DeepEquals, test.down)
		})
	}
}

// TestPlan_ReplacedIndexIsNotRewritten plans an index whose keys and attributes
// change at once. The plan drops it and creates it with the declared
// attributes, in both directions, and rewrites nothing before.
func TestPlan_ReplacedIndexIsNotRewritten(t *testing.T) {
	c := qt.New(t)
	read := physicalRead(c, physicalSchema(c, nil, &oraclephysical.Attributes{PctFree: 15, IniTrans: 3}, described))
	desired := physicalSchema(c, nil, &oraclephysical.Attributes{PctFree: 12, IniTrans: 5}, described)
	desired.Indexes[0].Fields = []string{"name", "id"}

	up, down := physicalMigration(c, desired, read)

	c.Assert(up, qt.DeepEquals, []string{"DROP INDEX pa_t_name", "CREATE INDEX pa_t_name ON pa_t (name, id) PCTFREE 12 INITRANS 5"})
	c.Assert(down, qt.DeepEquals, []string{"DROP INDEX pa_t_name", "CREATE INDEX pa_t_name ON pa_t (name) PCTFREE 15 INITRANS 3"})
}

// TestPlan_CreatesWithTheAttributes writes the declared attributes on the
// CREATE TABLE and CREATE INDEX of a table the database does not hold.
func TestPlan_CreatesWithTheAttributes(t *testing.T) {
	c := qt.New(t)
	desired := physicalSchema(c, &oraclephysical.Attributes{PctFree: 25, IniTrans: 4}, &oraclephysical.Attributes{PctFree: 0, IniTrans: 3}, described)
	up, _ := physicalMigration(c, desired, physicalRead(c, schemamodel.Database{}))
	c.Assert(up, qt.DeepEquals, []string{
		"CREATE TABLE pa_t (\n  id NUMBER PRIMARY KEY,\n  name VARCHAR2(40)\n) PCTFREE 25 INITRANS 4",
		"CREATE INDEX pa_t_name ON pa_t (name) PCTFREE 0 INITRANS 3",
	})
}

// TestPlan_QualifiesTheIndex writes the schema a declaration qualifies the
// table and its index with.
func TestPlan_QualifiesTheIndex(t *testing.T) {
	c := qt.New(t)
	qualify := func(db schemamodel.Database) schemamodel.Database {
		db.Tables[0].Schema = "app"
		db.Indexes[0].TableName = "app.pa_t"
		return db
	}
	desired := qualify(physicalSchema(c, &oraclephysical.Attributes{PctFree: 30, IniTrans: 1}, &oraclephysical.Attributes{PctFree: 15, IniTrans: 5}, described))
	read := physicalRead(c, qualify(physicalSchema(c, nil, nil, described)))
	up, _ := physicalMigration(c, desired, read)
	c.Assert(up, qt.DeepEquals, []string{
		rebuildNote + "ALTER INDEX app.pa_t_name REBUILD ONLINE PCTFREE 15 INITRANS 5",
		moveNote + "ALTER TABLE app.pa_t MOVE ONLINE PCTFREE 30 INITRANS 1",
	})
}
