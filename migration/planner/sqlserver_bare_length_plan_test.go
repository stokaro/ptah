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

// TestGenerateSchemaDiffSQLStatements_SQLServerSilentCut_FailurePath changes
// a column to a type SQL Server fills with each value cut, and reports no
// error: a bare character or binary type, one character or byte long, over a
// number or a time, and a character type shorter than the text of a time.
// Measured on SQL Server 2025, an int holding 1234 under varchar is stored as
// *, a datetime2 holding 2020-01-01 under varchar as 2, an int under
// varbinary as 0xD2, and a date under varchar(4) as 2020. The plan is refused
// before any statement, whether the comparison reads the change as narrowing
// or not (stokaro/ptah#7458, stokaro/ptah#7489).
func TestGenerateSchemaDiffSQLStatements_SQLServerSilentCut_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		declared string
		held     string
		narrowed bool
		want     string
	}{
		{name: "int under a bare varchar", declared: "varchar", held: "INT", narrowed: true,
			want: `flags\.ai is declared varchar with no length, which SQL Server creates as varchar\(1\), and the column holds INT, ` +
				`so the ALTER COLUMN stores each value cut to fit, or \* for a number, and SQL Server reports no error; ` +
				`declare the length the column should hold, or varchar\(1\) to shorten it`},
		{name: "datetime2 under a bare varchar", declared: "varchar", held: "DATETIME2(7)",
			want: `.*the column holds DATETIME2\(7\), so the ALTER COLUMN stores each value cut to fit.*`},
		{name: "date under a bare char", declared: "char", held: "DATE",
			want: `.*declared char with no length.*the column holds DATE, so the ALTER COLUMN stores each value cut.*`},
		{name: "time under a bare nvarchar", declared: "nvarchar", held: "TIME(7)",
			want: `.*the column holds TIME\(7\), so the ALTER COLUMN stores each value cut.*`},
		{name: "int under a bare varbinary", declared: "varbinary", held: "INT",
			want: `.*declared varbinary with no length.*the column holds INT, so the ALTER COLUMN stores each value cut.*`},
		{name: "date under varchar(4)", declared: "varchar(4)", held: "DATE",
			want: `flags\.ai holds DATE, whose values SQL Server writes as 10 characters, and is declared varchar\(4\), ` +
				`so the ALTER COLUMN cuts every value and SQL Server reports no error; declare a length of at least 10`},
		{name: "datetime2 under nvarchar(26)", declared: "nvarchar(26)", held: "DATETIME2(7)",
			want: `.*holds DATETIME2\(7\), whose values SQL Server writes as 27 characters.*`},
		{name: "datetimeoffset(0) under char(25)", declared: "char(25)", held: "DATETIMEOFFSET(0)",
			want: `.*holds DATETIMEOFFSET\(0\), whose values SQL Server writes as 26 characters.*`},
		{name: "datetime under varchar(18)", declared: "varchar(18)", held: "DATETIME",
			want: `.*holds DATETIME, whose values SQL Server writes as 19 characters.*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired := schemamodel.Field{Name: "ai", Type: test.declared, StructName: "Flag", Nullable: true, TypeIsDeclaredText: true}
			diff := oneModifiedColumn(desired, map[string]string{"type": test.held + " -> " + test.declared})
			diff.TablesModified[0].ColumnsModified[0].TypeNarrows = test.narrowed

			got, err := planner.GenerateSchemaDiffSQLStatements(context.Background(), must.Must(builtin.New()), diff, platform.SQLServer)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `(?s).*`+test.want+`.*`)
			c.Assert(got, qt.IsNil)
		})
	}
}

// TestGenerateSchemaDiffSQLStatements_SQLServerLoudOrFittingCut_HappyPath is
// the control: a source whose every value fits one character, one the server
// refuses loudly when it does not fit, and a character type long enough for
// the text of a time each plan the ALTER COLUMN. Measured on SQL Server 2025,
// a decimal under varchar fails with Msg 8115, a bigint with 8115, a date
// under varbinary with 257, and bit fits.
func TestGenerateSchemaDiffSQLStatements_SQLServerLoudOrFittingCut_HappyPath(t *testing.T) {
	tests := []struct {
		declared string
		held     string
	}{
		{declared: "varchar", held: "BIT"},
		{declared: "varchar", held: "DECIMAL(10,2)"},
		{declared: "varchar", held: "BIGINT"},
		{declared: "nvarchar", held: "INT"},
		{declared: "varbinary", held: "DATE"},
		{declared: "varchar(10)", held: "DATE"},
		{declared: "nvarchar(27)", held: "DATETIME2(7)"},
		{declared: "varchar(19)", held: "DATETIME2(0)"},
		{declared: "varchar(max)", held: "DATETIMEOFFSET(7)"},
	}
	for _, test := range tests {
		t.Run(test.held+" under "+test.declared, func(t *testing.T) {
			c := qt.New(t)
			desired := schemamodel.Field{Name: "ai", Type: test.declared, StructName: "Flag", Nullable: true, TypeIsDeclaredText: true}
			diff := oneModifiedColumn(desired, map[string]string{"type": test.held + " -> " + test.declared})

			got, err := planner.GenerateSchemaDiffSQLStatements(context.Background(), must.Must(builtin.New()), diff, platform.SQLServer)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.HasLen, 1)
			c.Assert(got[0], qt.Contains, "ALTER TABLE [flags] ALTER COLUMN [ai] "+test.declared+" NULL")
		})
	}
}

// foldedChange is a diff whose type entry names only the two type families,
// as the comparison writes a change between families: `date -> varchar` for
// a varchar(4) declaration over a date. The type the column holds is in
// PreviousType, and the declared one in the declaration.
func foldedChange(declared, previous, folded string) *difftypes.SchemaDiff {
	desired := schemamodel.Field{Name: "ai", Type: declared, StructName: "Flag", Nullable: true, TypeIsDeclaredText: true}
	diff := oneModifiedColumn(desired, map[string]string{"type": folded})
	diff.TablesModified[0].ColumnsModified[0].PreviousType = previous
	return diff
}

// TestGenerateSchemaDiffSQLStatements_SQLServerFoldedCut_FailurePath reads
// the sizes of a change between two families from the catalog type and the
// declaration, not from the folded type entry, which has none: varchar(4)
// over a date cuts every value. Read from `date -> varchar`, the change was
// refused as a bare varchar.
func TestGenerateSchemaDiffSQLStatements_SQLServerFoldedCut_FailurePath(t *testing.T) {
	c := qt.New(t)

	got, err := planner.GenerateSchemaDiffSQLStatements(context.Background(), must.Must(builtin.New()),
		foldedChange("varchar(4)", "date", "date -> varchar"), platform.SQLServer)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `(?s).*flags\.ai holds date, whose values SQL Server writes as 10 characters, and is declared varchar\(4\).*`)
	c.Assert(got, qt.IsNil)
}

// TestGenerateSchemaDiffSQLStatements_SQLServerFoldedCut_HappyPath plans a
// change between two families whose declaration states a length every value
// fits, though the folded entry reads like a bare type: an int under
// varchar(20), a datetime2 under nvarchar(30). Read from the entry, each was
// refused as a bare one.
func TestGenerateSchemaDiffSQLStatements_SQLServerFoldedCut_HappyPath(t *testing.T) {
	tests := []struct{ declared, previous, folded string }{
		{declared: "varchar(20)", previous: "int", folded: "integer -> varchar"},
		{declared: "nvarchar(30)", previous: "datetime2", folded: "datetime2 -> varchar"},
	}
	for _, test := range tests {
		t.Run(test.previous+" under "+test.declared, func(t *testing.T) {
			c := qt.New(t)
			diff := foldedChange(test.declared, test.previous, test.folded)
			diff.TablesModified[0].ColumnsModified[0].TypeNarrows = true

			got, err := planner.GenerateSchemaDiffSQLStatements(context.Background(), must.Must(builtin.New()), diff, platform.SQLServer)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.HasLen, 1)
			c.Assert(got[0], qt.Contains, "ALTER TABLE [flags] ALTER COLUMN [ai] "+test.declared+" NULL")
		})
	}
}
