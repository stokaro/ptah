package atlasmigrate

// White-box testing required: writeRoundingChecks runs inside the replayed
// plan of `migrate diff`, which only a dev database reaches. Which file a check
// heads, the txmode directive it keeps first, the note an allowed rounding
// writes and the options that leave the file as the community binary writes it
// are decided here, and no caller without a server observes them.

import (
	"strings"
	"testing"

	"ptah.run/internal/migrationwrite"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
	"ptah.run/internal/atlasmigrateimport"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/roundingcheck"
	"ptah.run/internal/roundingscan"
)

// roundingDiff is a diff that puts column n of dbo.t, decimal(8,3), under
// decimal(8,1).
func roundingDiff() *difftypes.SchemaDiff {
	return &difftypes.SchemaDiff{TablesModified: []difftypes.TableDiff{{
		TableName: "dbo.t",
		ColumnsModified: []difftypes.ColumnDiff{{
			ColumnName: "n",
			Changes:    map[string]string{"type": "decimal(8,3) -> decimal(8,1)"},
			Rounding:   &difftypes.Rounding{HeldType: "decimal(8,3)", DeclaredType: "decimal(8,1)"},
		}},
	}}}
}

const (
	roundingAlter = "ALTER TABLE [dbo].[t] ALTER COLUMN [n] decimal(8,1) NULL;\n"
	roundingIndex = "CREATE INDEX [i] ON [dbo].[u] ([a]);\n"
)

// roundingFiles is a file for each statement.
func roundingFiles(statements ...string) []migrationwrite.MigrationFileContent {
	contents := make([]migrationwrite.MigrationFileContent, len(statements))
	for i, statement := range statements {
		contents[i] = migrationwrite.MigrationFileContent{SQL: statement, Statements: []migrationwrite.Statement{{SQL: strings.TrimPrefix(statement, migrationwrite.AtlasTxModeNoneDirective+"\n\n")}}}
	}
	return contents
}

// sqlOf is the SQL of each file.
func sqlOf(contents []migrationwrite.MigrationFileContent) []string {
	sql := make([]string, len(contents))
	for i, content := range contents {
		sql[i] = content.SQL
	}
	return sql
}

// TestWriteRoundingChecks_HeadsTheFileThatConvertsTheColumn writes the check
// at the head of the file whose statement converts the column, after the
// txmode directive of a file that opens with one, and at the head of the
// first file where no statement reads as converting it. {check} in a wanted
// file stands for the block roundingcheck.Checked writes and its blank line.
func TestWriteRoundingChecks_HeadsTheFileThatConvertsTheColumn(t *testing.T) {
	tests := []struct {
		name     string
		contents []migrationwrite.MigrationFileContent
		want     []string
	}{
		{name: "one file", contents: roundingFiles(roundingAlter), want: []string{"{check}" + roundingAlter}},
		{
			name:     "the second of two files",
			contents: roundingFiles(roundingIndex, roundingAlter),
			want:     []string{roundingIndex, "{check}" + roundingAlter},
		},
		{
			name:     "a file that opens with txmode none",
			contents: roundingFiles(migrationwrite.AtlasTxModeNoneDirective + "\n\n" + roundingAlter),
			want:     []string{migrationwrite.AtlasTxModeNoneDirective + "\n\n{check}" + roundingAlter},
		},
		{
			name:     "no statement converts the column",
			contents: roundingFiles(roundingIndex, roundingIndex),
			want:     []string{"{check}" + roundingIndex, roundingIndex},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			block, err := roundingcheck.Checked("sqlserver", roundingscan.Changes(roundingDiff(), "sqlserver"))
			c.Assert(err, qt.IsNil)
			want := make([]string, len(test.want))
			for i, file := range test.want {
				want[i] = strings.ReplaceAll(file, "{check}", block+"\n")
			}

			got, err := writeRoundingChecks("sqlserver", roundingDiff(), DiffOptions{WriteRoundingChecks: true}, test.contents)

			c.Assert(err, qt.IsNil)
			c.Assert(sqlOf(got), qt.DeepEquals, want)
			c.Assert(block, qt.Contains, `-- +ptah check kind=rounded-values name="dbo.t.n"`)
		})
	}
}

// TestWriteRoundingChecks_AnAllowedRoundingWritesTheNote writes the note that
// no check reads the rows, and no check, for a plan that allows the rounding.
func TestWriteRoundingChecks_AnAllowedRoundingWritesTheNote(t *testing.T) {
	c := qt.New(t)
	note := roundingcheck.Allowed("sqlserver", roundingscan.Changes(roundingDiff(), "sqlserver"))

	got, err := writeRoundingChecks("sqlserver", roundingDiff(), DiffOptions{
		WriteRoundingChecks: true,
		Policy:              atlasschema.DiffPolicy{AllowValueRounding: true},
	}, roundingFiles(roundingAlter))

	c.Assert(err, qt.IsNil)
	c.Assert(sqlOf(got), qt.DeepEquals, []string{note + "\n" + roundingAlter})
	c.Assert(note, qt.Not(qt.Contains), "+ptah check")
}

// TestWriteRoundingChecks_LeavesTheFileAsTheCommunityBinaryWritesIt writes no
// check where the caller asks for none, which is what strict compatibility
// asks.
func TestWriteRoundingChecks_LeavesTheFileAsTheCommunityBinaryWritesIt(t *testing.T) {
	c := qt.New(t)

	got, err := writeRoundingChecks("sqlserver", roundingDiff(), DiffOptions{}, roundingFiles(roundingAlter))

	c.Assert(err, qt.IsNil)
	c.Assert(sqlOf(got), qt.DeepEquals, []string{roundingAlter})
	c.Assert(got[0].Checks, qt.Equals, "")
}

// TestWriteRoundingChecks_EveryLayoutCarriesTheCheck writes the check in a
// file of every layout `migrate diff` writes, ahead of its first statement and
// in Checks for the layout that composes its file from the statements.
// `migrate apply` reads the check from each; a layout written without it
// rounds the value with no error (stokaro/ptah#7501).
func TestWriteRoundingChecks_EveryLayoutCarriesTheCheck(t *testing.T) {
	for _, format := range []atlasmigrateimport.Format{
		atlasmigrateimport.FormatAtlas, atlasmigrateimport.FormatGolangMigrate, atlasmigrateimport.FormatGoose,
		atlasmigrateimport.FormatFlyway, atlasmigrateimport.FormatDBMate, atlasmigrateimport.FormatLiquibase,
	} {
		t.Run(string(format), func(t *testing.T) {
			c := qt.New(t)
			block, err := roundingcheck.Checked("sqlserver", roundingscan.Changes(roundingDiff(), "sqlserver"))
			c.Assert(err, qt.IsNil)

			got, err := writeRoundingChecks("sqlserver", roundingDiff(),
				DiffOptions{WriteRoundingChecks: true, DirFormat: format}, roundingFiles(roundingAlter))

			c.Assert(err, qt.IsNil)
			c.Assert(sqlOf(got), qt.DeepEquals, []string{block + "\n" + roundingAlter})
			c.Assert(got[0].Checks, qt.Equals, block)
		})
	}
}

// TestWriteRoundingChecks_FailurePath refuses a change whose check cannot be
// written, and names the request for the note in place of it.
func TestWriteRoundingChecks_FailurePath(t *testing.T) {
	c := qt.New(t)
	diff := roundingDiff()
	diff.TablesModified[0].ColumnsModified[0].ColumnName = "n\nDROP TABLE t;"

	got, err := writeRoundingChecks("sqlserver", diff, DiffOptions{
		WriteRoundingChecks: true,
		Policy:              atlasschema.DiffPolicy{ValueRoundingRequest: "PTAH_ALLOW_VALUE_ROUNDING=1"},
	}, roundingFiles(roundingAlter))

	c.Assert(err, qt.ErrorMatches, `(?s)write the check of column .*; ask for the change with PTAH_ALLOW_VALUE_ROUNDING=1 to write the file with a note that no check reads the rows`)
	c.Assert(got, qt.IsNil)
}
