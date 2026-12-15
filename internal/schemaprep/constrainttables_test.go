package schemaprep_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemaprep"
)

// constraintTables declares table items in schema app and, where second is
// set, the table of that schema called items too, with one constraint of
// type kind naming table and owned by struct owner.
func constraintTables(second, kind, table, owner string) *schemamodel.Database {
	tables := []schemamodel.Table{{StructName: "Items", Name: "items", Schema: "app"}}
	if second != "" {
		tables = append(tables, schemamodel.Table{StructName: "Others", Name: "items", Schema: second})
	}
	return &schemamodel.Database{
		Tables:      tables,
		Constraints: []schemamodel.Constraint{{Name: "items_c", Type: kind, Table: table, StructName: owner, Columns: []string{"id"}}},
	}
}

// A constraint naming its table as the schema declares it is accepted: by the
// qualified name, by a bare name only one table carries, and by its struct
// alone. A constraint naming no table is its struct's to place, whether or not
// the struct declares a table.
func TestValidateConstraintTables_HappyPath(t *testing.T) {
	tests := []struct {
		name, second, kind, table, owner string
	}{
		{name: "the qualified name", kind: "UNIQUE", table: "app.items"},
		{name: "a bare name one table carries", kind: "UNIQUE", table: "items"},
		{name: "the struct alone", kind: "PRIMARY KEY", owner: "Items"},
		{name: "a struct that declares no table", kind: "UNIQUE", owner: "Helper"},
		{name: "a foreign key", kind: "FOREIGN KEY", table: "app.items"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := constraintTables(test.second, test.kind, test.table, test.owner)

			err := schemaprep.ValidateConstraintTables(database)

			c.Assert(err, qt.IsNil)
			c.Assert(database.Constraints[0].Table, qt.Equals, test.table)
		})
	}
}

// A nil database declares nothing to refuse.
func TestValidateConstraintTables_NilDatabase_HappyPath(t *testing.T) {
	c := qt.New(t)

	c.Assert(schemaprep.ValidateConstraintTables(nil), qt.IsNil)
}

// A constraint naming a table the schema does not declare is refused: another
// name, the name in another letter case or another schema, and a bare name
// two schemas carry, which names neither table.
func TestValidateConstraintTables_FailurePath(t *testing.T) {
	tests := []struct {
		name, second, kind, table, wantErr string
	}{
		{name: "another name", kind: "PRIMARY KEY", table: "nosuch",
			wantErr: `constraint "items_c" names table "nosuch", which the schema does not declare; a table is named as the schema declares it, letter case and schema included`},
		{name: "another letter case", kind: "UNIQUE", table: "app.ITEMS",
			wantErr: `constraint "items_c" names table "app.ITEMS", which the schema does not declare; .*`},
		{name: "another schema", kind: "CHECK", table: "other.items",
			wantErr: `constraint "items_c" names table "other.items", which the schema does not declare; .*`},
		{name: "a bare name two schemas carry", second: "billing", kind: "UNIQUE", table: "items",
			wantErr: `constraint "items_c" names table "items", which the schema does not declare; .*`},
		{name: "a foreign key with no owning table", kind: "FOREIGN KEY", table: "nosuch",
			wantErr: `invalid foreign key: constraint "items_c" has no owning table`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := constraintTables(test.second, test.kind, test.table, "")

			err := schemaprep.ValidateConstraintTables(database)

			c.Assert(err, qt.ErrorIs, schemaprep.ErrUndeclaredConstraintTable)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}
