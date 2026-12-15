package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/schemaprep"
	"ptah.run/migration/schemadiff"
)

// namedPrimaryKey declares table items whose primary key is named items_pk.
func namedPrimaryKey() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "items", Name: "items", PrimaryKeyName: "items_pk", PrimaryKey: []string{"id"}}},
		Fields: []schemamodel.Field{{StructName: "items", Name: "id", Type: "UInt64", Primary: true}},
	}
}

// A comparison against a ClickHouse server refuses a primary key name, which
// the plan's CREATE TABLE would drop, whatever source produced the desired
// state: --schema-cmd and an external schema reach the comparison without the
// schema file loader's check.
func TestCompareWithDatabaseInfo_PrimaryKeyNameOnClickHouse_FailurePath(t *testing.T) {
	c := qt.New(t)

	diff, err := schemadiff.CompareWithDatabaseInfo(t.Context(), namedPrimaryKey(), &catalog.Database{},
		serverOf("clickhouse"), nil, must.Must(builtin.New()))

	c.Assert(err, qt.ErrorIs, schemaprep.ErrPrimaryKeyNameLost)
	c.Assert(diff, qt.IsNil)
}

// The control: a PostgreSQL server names the key, so the same declaration
// compares.
func TestCompareWithDatabaseInfo_PrimaryKeyNameOnPostgreSQL_HappyPath(t *testing.T) {
	c := qt.New(t)

	diff, err := schemadiff.CompareWithDatabaseInfo(t.Context(), namedPrimaryKey(), &catalog.Database{},
		serverOf("postgres"), nil, must.Must(builtin.New()))

	c.Assert(err, qt.IsNil)
	c.Assert(diff, qt.IsNotNil)
}

// undeclaredConstraintTable declares table items and a unique key whose table
// is table.
func undeclaredConstraintTable(table string) *schemamodel.Database {
	return &schemamodel.Database{
		Tables:      []schemamodel.Table{{StructName: "items", Name: "items"}},
		Fields:      []schemamodel.Field{{StructName: "items", Name: "id", Type: "INTEGER"}},
		Constraints: []schemamodel.Constraint{{Name: "items_u", Type: "UNIQUE", Table: table, Columns: []string{"id"}}},
	}
}

// A comparison refuses a constraint naming a table the desired state does not
// declare, before anything is compared: the plan would alter a table it never
// creates, and the server refuses that statement after the ones before it
// have run.
func TestCompareWithDatabaseInfo_UndeclaredConstraintTable_FailurePath(t *testing.T) {
	c := qt.New(t)

	diff, err := schemadiff.CompareWithDatabaseInfo(t.Context(), undeclaredConstraintTable("nosuch"), &catalog.Database{},
		serverOf("postgres"), nil, must.Must(builtin.New()))

	c.Assert(err, qt.ErrorIs, schemaprep.ErrUndeclaredConstraintTable)
	c.Assert(err, qt.ErrorMatches, `constraint "items_u" names table "nosuch", which the schema does not declare; .*`)
	c.Assert(diff, qt.IsNil)
}

// The control: the constraint naming its table as declared compares.
func TestCompareWithDatabaseInfo_DeclaredConstraintTable_HappyPath(t *testing.T) {
	c := qt.New(t)

	diff, err := schemadiff.CompareWithDatabaseInfo(t.Context(), undeclaredConstraintTable("items"), &catalog.Database{},
		serverOf("postgres"), nil, must.Must(builtin.New()))

	c.Assert(err, qt.IsNil)
	c.Assert(diff, qt.IsNotNil)
}
