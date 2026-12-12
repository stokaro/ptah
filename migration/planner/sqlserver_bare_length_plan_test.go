package planner_test

import (
	"context"
	"regexp"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/planner"
)

// narrowedColumn is a diff that changes flags.<desired.Name> from held to the
// type desired declares, a change the comparison reads as narrowing.
func narrowedColumn(desired schemamodel.Field, held string) *difftypes.SchemaDiff {
	diff := oneModifiedColumn(desired, map[string]string{"type": held + " -> " + desired.Type})
	diff.TablesModified[0].ColumnsModified[0].TypeNarrows = true
	return diff
}

// TestGenerateSchemaDiffSQLStatements_SQLServerBareLength_FailurePath changes
// a column to a character or binary type declared with no length. SQL Server
// gives such a column a length of 1, so against a longer column the ALTER
// COLUMN fails with Msg 2628 after the plan has started: measured on SQL
// Server 2025, `ALTER COLUMN [ai] varchar NULL` on an nvarchar(max) column
// holding 'abc'. The plan is refused before any statement, naming the column
// and the length (stokaro/ptah#7458).
func TestGenerateSchemaDiffSQLStatements_SQLServerBareLength_FailurePath(t *testing.T) {
	tests := []struct {
		declared string
		held     string
	}{
		{declared: "varchar", held: "NVARCHAR(MAX)"},
		{declared: "char", held: "CHAR(5)"},
		{declared: "nvarchar", held: "NVARCHAR(40)"},
		{declared: "varbinary", held: "VARBINARY(16)"},
	}
	for _, test := range tests {
		t.Run(test.declared, func(t *testing.T) {
			c := qt.New(t)
			desired := schemamodel.Field{Name: "ai", Type: test.declared, StructName: "Flag", Nullable: true, TypeIsDeclaredText: true}

			got, err := planner.GenerateSchemaDiffSQLStatements(
				context.Background(), must.Must(builtin.New()), narrowedColumn(desired, test.held), platform.SQLServer,
			)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `(?s).*flags\.ai is declared `+test.declared+` with no length, which SQL Server creates as `+
				regexp.QuoteMeta(test.declared+"(1)")+`, and the column holds `+regexp.QuoteMeta(test.held)+`, .*Msg 2628.*`)
			c.Assert(got, qt.IsNil)
		})
	}
}

// TestGenerateSchemaDiffSQLStatements_SQLServerStatedLength_HappyPath is the
// control: a length the declaration states, a bare type that does not
// narrow the column, and a bare type the portable mapping writes as one with
// no limit each plan the ALTER COLUMN.
func TestGenerateSchemaDiffSQLStatements_SQLServerStatedLength_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		desired  schemamodel.Field
		change   string
		narrowed bool
		want     string
	}{
		{
			name:    "a stated length",
			desired: schemamodel.Field{Name: "ai", Type: "varchar(1)", StructName: "Flag", Nullable: true, TypeIsDeclaredText: true},
			change:  "NVARCHAR(MAX) -> varchar(1)", narrowed: true, want: "ALTER TABLE [flags] ALTER COLUMN [ai] varchar(1) NULL",
		},
		{
			name:    "a bare type that widens",
			desired: schemamodel.Field{Name: "ai", Type: "char", StructName: "Flag", Nullable: true, TypeIsDeclaredText: true},
			change:  "VARCHAR(1) -> char", want: "ALTER TABLE [flags] ALTER COLUMN [ai] char NULL",
		},
		{
			name:    "a portable bare varchar",
			desired: schemamodel.Field{Name: "ai", Type: "varchar", StructName: "Flag", Nullable: true},
			change:  "VARCHAR(40) -> NVARCHAR(MAX)", want: "ALTER TABLE [flags] ALTER COLUMN [ai] NVARCHAR(MAX) NULL",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := oneModifiedColumn(test.desired, map[string]string{"type": test.change})
			diff.TablesModified[0].ColumnsModified[0].TypeNarrows = test.narrowed

			got, err := planner.GenerateSchemaDiffSQLStatements(context.Background(), must.Must(builtin.New()), diff, platform.SQLServer)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.HasLen, 1)
			c.Assert(got[0], qt.Contains, test.want)
		})
	}
}
