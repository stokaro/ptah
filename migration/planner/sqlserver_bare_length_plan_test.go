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
// number or a time, and a character type shorter than the text of a time or
// of an int, smallint or tinyint, and a binary type shorter than an integer's
// bytes. Measured on SQL Server 2025, an int holding 1234 under varchar is
// stored as *, a datetime2 holding 2020-01-01 under varchar as 2, an int under
// varbinary as 0xD2, a date under varchar(4) as 2020, a datetime under
// nvarchar(19) in French as janv  1 2020 12:34P, an int holding 1234 under
// varchar(3) as *, and an int holding 70000 under binary(2) as 0x1170. The
// plan is refused before any statement, whether the comparison reads the
// change as narrowing or not.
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
			want: `flags\.ai holds DATE, whose values SQL Server writes as up to 10 characters, and is declared varchar\(4\), ` +
				`so the ALTER COLUMN cuts values and SQL Server reports no error; declare a length of at least 10`},
		{name: "datetime2 under nvarchar(26)", declared: "nvarchar(26)", held: "DATETIME2(7)",
			want: `.*holds DATETIME2\(7\), whose values SQL Server writes as up to 27 characters.*`},
		{name: "datetimeoffset(0) under char(25)", declared: "char(25)", held: "DATETIMEOFFSET(0)",
			want: `.*holds DATETIMEOFFSET\(0\), whose values SQL Server writes as up to 26 characters.*`},
		{name: "datetime under the English length", declared: "nvarchar(19)", held: "DATETIME",
			want: `.*holds DATETIME, whose values SQL Server writes as up to 25 characters, and is declared nvarchar\(19\).*`},
		{name: "smalldatetime under nchar(24)", declared: "nchar(24)", held: "SMALLDATETIME",
			want: `.*holds SMALLDATETIME, whose values SQL Server writes as up to 25 characters.*declare a length of at least 25`},
		{name: "int under varchar(3)", declared: "varchar(3)", held: "INT",
			want: `flags\.ai holds INT, whose values SQL Server writes as up to 11 characters, and is declared varchar\(3\), ` +
				`so the ALTER COLUMN stores \* for a value that does not fit and SQL Server reports no error; ` +
				`declare a length of at least 11, or nvarchar\(3\), which refuses a value that does not fit`},
		{name: "smallint under char(5)", declared: "char(5)", held: "SMALLINT",
			want: `.*holds SMALLINT, whose values SQL Server writes as up to 6 characters, and is declared char\(5\).*` +
				`declare a length of at least 6, or nchar\(5\), which refuses a value that does not fit`},
		{name: "tinyint under varchar(2)", declared: "varchar(2)", held: "TINYINT",
			want: `.*holds TINYINT, whose values SQL Server writes as up to 3 characters.*`},
		{name: "int under binary(2)", declared: "binary(2)", held: "INT",
			want: `flags\.ai holds INT, which SQL Server stores in 4 bytes, and is declared binary\(2\), ` +
				`so the ALTER COLUMN keeps the low 2 bytes of each value and SQL Server reports no error; declare a length of at least 4`},
		{name: "smallint under varbinary(1)", declared: "varbinary(1)", held: "SMALLINT",
			want: `.*holds SMALLINT, which SQL Server stores in 2 bytes, and is declared varbinary\(1\), ` +
				`so the ALTER COLUMN keeps the low byte of each value.*`},
		{name: "bigint under binary(4)", declared: "binary(4)", held: "BIGINT",
			want: `.*holds BIGINT, which SQL Server stores in 8 bytes.*declare a length of at least 8`},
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
// the text of a time or a number each plan the ALTER COLUMN. Measured on SQL
// Server 2025, a decimal under varchar fails with Msg 8115, a bigint with
// 8115, an int under nvarchar(3) and a bigint under varchar(3) with 8115, a
// date under varbinary with 257, and bit fits. A binary type as long as an
// integer's bytes keeps every value: 70000 under binary(4) is 0x00011170. A
// datetime under char or varchar is left to the read of the rows, which runs
// in the session's language ([sqlservertype.TextInSessionLanguage]).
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
		{declared: "nvarchar(25)", held: "DATETIME"},
		{declared: "nchar(25)", held: "SMALLDATETIME"},
		{declared: "varchar(19)", held: "DATETIME"},
		{declared: "char(10)", held: "SMALLDATETIME"},
		{declared: "binary(1)", held: "TINYINT"},
		{declared: "binary(4)", held: "INT"},
		{declared: "varbinary(8)", held: "INT"},
		{declared: "binary(8)", held: "BIGINT"},
		{declared: "varchar(11)", held: "INT"},
		{declared: "char(6)", held: "SMALLINT"},
		{declared: "varchar(3)", held: "TINYINT"},
		{declared: "nvarchar(3)", held: "INT"},
		{declared: "varchar(3)", held: "BIGINT"},
		{declared: "varchar(3)", held: "DECIMAL(10,2)"},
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
	c.Assert(err, qt.ErrorMatches, `(?s).*flags\.ai holds date, whose values SQL Server writes as up to 10 characters, and is declared varchar\(4\).*`)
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

// TestGenerateSchemaDiffSQLStatements_SQLServerUnalterableType_FailurePath
// changes a column in a way SQL Server refuses after the plan has started.
// Measured on SQL Server 2025, an ALTER COLUMN to a rowversion fails with
// Msg 4927, one of a rowversion column with Msg 4928, and every change between
// text, ntext and image with Msg 4927. The plan is refused before any statement
// and names the remedy, a migration written by hand where no change Ptah plans
// reaches the type.
func TestGenerateSchemaDiffSQLStatements_SQLServerUnalterableType_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		desired  schemamodel.Field
		notNull  bool
		change   string
		previous string
		want     string
	}{
		{name: "int to rowversion", desired: schemamodel.Field{Type: "rowversion", TypeIsDeclaredText: true}, change: "integer -> rowversion",
			previous: "int",
			want: `flags\.ai holds int and is declared rowversion, and SQL Server refuses to change a column to a rowversion ` +
				`with Msg 4927; drop the column and add a rowversion column in its place, which the server fills with new values, ` +
				`in a migration written by hand, each statement in a batch of its own:\n` +
				`ALTER TABLE \[flags\] DROP COLUMN \[ai\];\nGO\nALTER TABLE \[flags\] ADD \[ai\] rowversion NULL;` + replaced},
		{name: "int to the server's timestamp", desired: schemamodel.Field{Type: "timestamp", TypeIsDeclaredText: true},
			change: "INT -> timestamp", want: `.*holds INT and is declared rowversion.*Msg 4927.*`},
		{name: "datetime2(3) to rowversion", desired: schemamodel.Field{Type: "rowversion", TypeIsDeclaredText: true},
			change: "datetime2 -> rowversion", previous: "datetime2(3)", want: `.*holds datetime2\(3\) and is declared rowversion.*`},
		{name: "a portable rowversion", desired: schemamodel.Field{Type: "rowversion"}, change: "binary -> rowversion",
			want: `.*declared rowversion.*Msg 4927.*`},
		{name: "rowversion to datetime2", desired: schemamodel.Field{Type: "datetime2", TypeIsDeclaredText: true},
			change: "TIMESTAMP -> datetime2",
			want: `flags\.ai holds a rowversion, and SQL Server refuses to change the type of a rowversion column with Msg 4928; ` +
				`datetime2 keeps no rowversion whole, so no copy keeps the values: declare bigint or binary\(8\) to keep them, ` +
				`or give them up by dropping the column and adding one of the new type, which holds NULL in every row, ` +
				`in a migration written by hand, each statement in a batch of its own:\n` +
				`ALTER TABLE \[flags\] DROP COLUMN \[ai\];\nGO\nALTER TABLE \[flags\] ADD \[ai\] datetime2 NULL;` + replaced},
		{name: "rowversion to int", desired: schemamodel.Field{Type: "int", TypeIsDeclaredText: true}, change: "TIMESTAMP -> int",
			want: `.*Msg 4928; int keeps no rowversion whole, so no copy keeps the values.*`},
		{name: "rowversion to binary(4)", desired: schemamodel.Field{Type: "binary(4)", TypeIsDeclaredText: true},
			change: "TIMESTAMP -> binary", want: `.*Msg 4928; binary\(4\) keeps no rowversion whole.*`},
		{name: "rowversion to varchar(20)", desired: schemamodel.Field{Type: "varchar(20)", TypeIsDeclaredText: true},
			change: "TIMESTAMP -> varchar", want: `.*Msg 4928; varchar\(20\) keeps no rowversion whole.*`},
		{name: "rowversion to bigint", desired: schemamodel.Field{Type: "bigint", TypeIsDeclaredText: true}, change: "TIMESTAMP -> bigint",
			want: `flags\.ai holds a rowversion, and SQL Server refuses to change the type of a rowversion column with Msg 4928; ` +
				`add a column of bigint, which keeps the 8 bytes of each value, copy the values, drop the rowversion column ` +
				`and rename the new one, in a migration written by hand, each statement in a batch of its own:\n` +
				`ALTER TABLE \[flags\] ADD \[ai_new\] bigint NULL;\nGO\nUPDATE \[flags\] SET \[ai_new\] = \[ai\];\nGO\n` +
				`ALTER TABLE \[flags\] DROP COLUMN \[ai\];\nGO\nEXEC sp_rename N'\[flags\]\.\[ai_new\]', N'ai', N'COLUMN';` + replaced},
		{name: "rowversion to binary(8) NOT NULL", desired: schemamodel.Field{Type: "binary(8)", TypeIsDeclaredText: true}, notNull: true,
			change: "TIMESTAMP -> binary",
			want:   `.*Msg 4928; add a column of binary\(8\).*N'COLUMN';\nGO\nALTER TABLE \[flags\] ALTER COLUMN \[ai\] binary\(8\) NOT NULL;\n.*`},
		{name: "rowversion to varbinary(max)", desired: schemamodel.Field{Type: "varbinary(max)", TypeIsDeclaredText: true},
			change: "TIMESTAMP -> varbinary", want: `.*Msg 4928; add a column of varbinary\(max\), which keeps the 8 bytes.*`},
		{name: "rowversion to image", desired: schemamodel.Field{Type: "image", TypeIsDeclaredText: true},
			change: "TIMESTAMP -> image", want: `.*Msg 4928; add a column of image, which keeps the 8 bytes.*UPDATE \[flags\] SET \[ai_new\] = \[ai\].*`},
		{name: "rowversion to int NOT NULL", desired: schemamodel.Field{Type: "int", TypeIsDeclaredText: true}, notNull: true,
			change: "TIMESTAMP -> int",
			want: `flags\.ai holds a rowversion, and SQL Server refuses to change the type of a rowversion column with Msg 4928; ` +
				`int keeps no rowversion whole, so no copy keeps the values: declare bigint or binary\(8\) to keep them, ` +
				`or give them up by dropping the column and adding one of the new type; the column is declared NOT NULL with ` +
				`no default, so nothing fills the rows it is added to: declare a default for it, and the refusal prints the ` +
				`statements that give it to every row, or declare it NULL$`},
		{name: "rowversion to int NOT NULL with a default", notNull: true,
			desired: schemamodel.Field{Type: "int", TypeIsDeclaredText: true, Default: "0", DefaultSet: true}, change: "TIMESTAMP -> int",
			want: `.*Msg 4928; int keeps no rowversion whole.*adding one of the new type, NOT NULL with its default, which the ` +
				`server gives every row, in a migration written by hand, each statement in a batch of its own:\n` +
				`ALTER TABLE \[flags\] DROP COLUMN \[ai\];\nGO\nALTER TABLE \[flags\] ADD \[ai\] int NOT NULL DEFAULT 0;` + replaced},
		{name: "rowversion to int NOT NULL with a named default", notNull: true,
			desired: schemamodel.Field{Type: "int", TypeIsDeclaredText: true, Default: "0", DefaultSet: true,
				DefaultConstraintName: "df_a]i"},
			change: "TIMESTAMP -> int", want: `.*ADD \[ai\] int NOT NULL CONSTRAINT \[df_a\]\]i\] DEFAULT 0;` + replaced},
		{name: "rowversion to nvarchar(10) NOT NULL with a default", notNull: true,
			desired: schemamodel.Field{Type: "nvarchar(10)", TypeIsDeclaredText: true, Default: "it's", DefaultSet: true},
			change:  "TIMESTAMP -> nvarchar", want: `.*ADD \[ai\] nvarchar\(10\) NOT NULL DEFAULT N'it''s';` + replaced},
		{name: "rowversion to datetime2 NOT NULL with an expression", notNull: true,
			desired: schemamodel.Field{Type: "datetime2", TypeIsDeclaredText: true, DefaultExpr: "SYSUTCDATETIME()"},
			change:  "TIMESTAMP -> datetime2", want: `.*ADD \[ai\] datetime2 NOT NULL DEFAULT SYSUTCDATETIME\(\);` + replaced},
		{name: "rowversion to a portable timestamp", desired: schemamodel.Field{Type: "timestamp"}, change: "timestamp -> datetime2",
			want: `.*holds a rowversion.*Msg 4928.*`},
		{name: "ntext to text", desired: schemamodel.Field{Type: "text", TypeIsDeclaredText: true}, change: "NTEXT -> text",
			want: `flags\.ai holds NTEXT and is declared text, and SQL Server refuses that change with Msg 4927; ` +
				`declare nvarchar\(max\) in a change of its own first, then text`},
		{name: "text to ntext", desired: schemamodel.Field{Type: "ntext", TypeIsDeclaredText: true}, change: "TEXT -> ntext",
			want: `.*holds TEXT and is declared ntext.*Msg 4927; declare varchar\(max\) in a change of its own first, then ntext`},
		{name: "image to text", desired: schemamodel.Field{Type: "text", TypeIsDeclaredText: true}, change: "IMAGE -> text",
			want: `.*holds IMAGE and is declared text.*Msg 4927; declare varbinary\(max\), then varchar\(max\), ` +
				`each in a change of its own, then text`},
		{name: "image to ntext", desired: schemamodel.Field{Type: "ntext", TypeIsDeclaredText: true}, change: "IMAGE -> ntext",
			want: `.*declare varbinary\(max\), then nvarchar\(max\), each in a change of its own, then ntext`},
		{name: "text to image", desired: schemamodel.Field{Type: "image", TypeIsDeclaredText: true}, change: "TEXT -> image",
			want: `flags\.ai holds TEXT and is declared image, and SQL Server refuses that change with Msg 4927; ` +
				`declare varchar\(max\) in a change of its own first, then image`},
		{name: "ntext to image", desired: schemamodel.Field{Type: "image", TypeIsDeclaredText: true}, change: "NTEXT -> image",
			want: `flags\.ai holds NTEXT and is declared image, and SQL Server refuses that change with Msg 4927; ` +
				`SQL Server converts the values to bytes only through CONVERT, in a migration written by hand, each statement ` +
				`in a batch of its own:\nALTER TABLE \[flags\] ADD \[ai_new\] image NULL;\nGO\n` +
				`UPDATE \[flags\] SET \[ai_new\] = CONVERT\(varbinary\(max\), CONVERT\(nvarchar\(max\), \[ai\]\)\);\nGO\n` +
				`ALTER TABLE \[flags\] DROP COLUMN \[ai\];\nGO\nEXEC sp_rename N'\[flags\]\.\[ai_new\]', N'ai', N'COLUMN';` + replaced},
		{name: "nvarchar(max) to image", desired: schemamodel.Field{Type: "image", TypeIsDeclaredText: true}, change: "nvarchar -> image",
			previous: "NVARCHAR(MAX)",
			want: `flags\.ai holds NVARCHAR\(MAX\) and is declared image, and SQL Server refuses that change with Msg 206 ` +
				`\(operand type clash\); SQL Server converts the values to bytes only through CONVERT.*` +
				`CONVERT\(varbinary\(max\), CONVERT\(nvarchar\(max\), \[ai\]\)\).*`},
		{name: "nchar(5) to image", desired: schemamodel.Field{Type: "image", TypeIsDeclaredText: true}, change: "nchar -> image",
			previous: "nchar(5)", want: `.*holds nchar\(5\) and is declared image.*Msg 206.*CONVERT\(nvarchar\(max\), \[ai\]\).*`},
		{name: "int to image", desired: schemamodel.Field{Type: "image", TypeIsDeclaredText: true}, change: "int -> image",
			previous: "int", want: `.*holds int and is declared image.*Msg 206.*CONVERT\(varbinary\(max\), \[ai\]\);.*`},
		{name: "text to image as a server read folds it", desired: schemamodel.Field{Type: "image", TypeIsDeclaredText: true},
			change: "varchar -> image", previous: "text",
			want: `.*holds text and is declared image.*Msg 4927; declare varchar\(max\) in a change of its own first, then image`},
		{name: "ntext to text as a server read folds it", desired: schemamodel.Field{Type: "text", TypeIsDeclaredText: true},
			change: "nvarchar -> text", previous: "ntext", want: `.*holds ntext and is declared text.*Msg 4927.*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired := test.desired
			desired.Name, desired.StructName, desired.Nullable = "ai", "Flag", !test.notNull
			diff := oneModifiedColumn(desired, map[string]string{"type": test.change})
			diff.TablesModified[0].ColumnsModified[0].PreviousType = test.previous

			got, err := planner.GenerateSchemaDiffSQLStatements(context.Background(), must.Must(builtin.New()), diff, platform.SQLServer)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `(?s).*`+test.want+`.*`)
			c.Assert(got, qt.IsNil)
		})
	}
}

// replaced is the note that ends each remedy that replaces a column.
const replaced = `\nThe new column is the table's last, and SQL Server refuses to drop a column a default, a constraint or an ` +
	`index uses, so drop those before the column and declare them again on the new one in the same migration`

// TestGenerateSchemaDiffSQLStatements_SQLServerUnalterableType_HappyPath is
// the control: a portable timestamp read from a file of two, whose catalog
// spelling is the word timestamp and whose change names the DATETIME2 it
// writes, and the two changes that take an ntext column to text, each plan
// the ALTER COLUMN.
func TestGenerateSchemaDiffSQLStatements_SQLServerUnalterableType_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		desired  schemamodel.Field
		change   string
		previous string
		want     string
	}{
		{name: "a portable timestamp to timestamptz", desired: schemamodel.Field{Type: "timestamptz"},
			change: "datetime2 -> datetimeoffset", previous: "DATETIME2", want: "ALTER TABLE [flags] ALTER COLUMN [ai] DATETIMEOFFSET NULL"},
		{name: "varchar(max) to image", desired: schemamodel.Field{Type: "image", TypeIsDeclaredText: true},
			change: "varchar -> image", previous: "VARCHAR(MAX)", want: "ALTER TABLE [flags] ALTER COLUMN [ai] image NULL"},
		{name: "varbinary(10) to image", desired: schemamodel.Field{Type: "image", TypeIsDeclaredText: true},
			change: "varbinary -> image", previous: "VARBINARY(10)", want: "ALTER TABLE [flags] ALTER COLUMN [ai] image NULL"},
		{name: "ntext to nvarchar(max)", desired: schemamodel.Field{Type: "nvarchar(max)", TypeIsDeclaredText: true},
			change: "NTEXT -> nvarchar", previous: "NTEXT", want: "ALTER TABLE [flags] ALTER COLUMN [ai] nvarchar(max) NULL"},
		{name: "nvarchar(max) to text", desired: schemamodel.Field{Type: "text", TypeIsDeclaredText: true},
			change: "NVARCHAR(MAX) -> text", previous: "NVARCHAR(MAX)", want: "ALTER TABLE [flags] ALTER COLUMN [ai] text NULL"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired := test.desired
			desired.Name, desired.StructName, desired.Nullable = "ai", "Flag", true
			diff := oneModifiedColumn(desired, map[string]string{"type": test.change})
			diff.TablesModified[0].ColumnsModified[0].PreviousType = test.previous

			got, err := planner.GenerateSchemaDiffSQLStatements(context.Background(), must.Must(builtin.New()), diff, platform.SQLServer)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.HasLen, 1)
			c.Assert(got[0], qt.Contains, test.want)
		})
	}
}

// TestGenerateSchemaDiffSQLStatements_SQLServerRowversionNullability_FailurePath
// changes only the nullability of a rowversion column. The ALTER COLUMN
// restates the type, and SQL Server 2025 refuses it with Msg 4927, NOT NULL to
// NULL and back, so the plan is refused before any statement with the
// statements of a migration written by hand.
func TestGenerateSchemaDiffSQLStatements_SQLServerRowversionNullability_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		nullable bool
		change   string
		want     string
	}{
		{name: "NOT NULL to NULL", nullable: true, change: "false -> true",
			want: `flags\.ai is a rowversion, and SQL Server refuses to change the nullability of a rowversion column with Msg 4927; ` +
				`drop the column and add it again, which fills it with new values, in a migration written by hand, each statement ` +
				`in a batch of its own:\nALTER TABLE \[flags\] DROP COLUMN \[ai\];\nGO\nALTER TABLE \[flags\] ADD \[ai\] rowversion NULL;` +
				replaced},
		{name: "NULL to NOT NULL", nullable: false, change: "true -> false", want: `.*ADD \[ai\] rowversion NOT NULL;.*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired := schemamodel.Field{Name: "ai", Type: "rowversion", StructName: "Flag", Nullable: test.nullable, TypeIsDeclaredText: true}
			diff := oneModifiedColumn(desired, map[string]string{"nullable": test.change})

			got, err := planner.GenerateSchemaDiffSQLStatements(context.Background(), must.Must(builtin.New()), diff, platform.SQLServer)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `(?s).*`+test.want+`.*`)
			c.Assert(got, qt.IsNil)
		})
	}
}

// TestGenerateSchemaDiffSQLStatements_SQLServerRowversionNullability_HappyPath
// is the control: the nullability of a binary(8) column changes in place.
func TestGenerateSchemaDiffSQLStatements_SQLServerRowversionNullability_HappyPath(t *testing.T) {
	c := qt.New(t)
	desired := schemamodel.Field{Name: "ai", Type: "binary(8)", StructName: "Flag", Nullable: true, TypeIsDeclaredText: true}
	diff := oneModifiedColumn(desired, map[string]string{"nullable": "false -> true"})

	got, err := planner.GenerateSchemaDiffSQLStatements(context.Background(), must.Must(builtin.New()), diff, platform.SQLServer)

	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.HasLen, 1)
	c.Assert(got[0], qt.Contains, "ALTER TABLE [flags] ALTER COLUMN [ai] binary(8) NULL")
}
