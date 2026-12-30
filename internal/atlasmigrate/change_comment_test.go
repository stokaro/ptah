package atlasmigrate_test

import (
	"testing"

	"ptah.run/internal/migrationwrite"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/internal/atlasreport"
)

// changeCommentNodes is a plan of a new table and its index, then a planner's
// note in front of a dropped table.
func changeCommentNodes() []ast.Node {
	return []ast.Node{
		ast.NewCreateTable("owners").AddColumn(ast.NewColumn("id", "BIGINT").SetPrimary()),
		ast.NewIndex("owners_id_idx", "owners", "id"),
		ast.NewComment("NOTE: archive is dropped by request"),
		ast.NewDropTable("archive"),
	}
}

// TestBuildMigrationFileContents_WritesEachChangeUnderItsComment_HappyPath
// pins the comment above each statement of a migration file, in the words the
// pinned community binary writes: capitalized by the `sql` helper of a
// native file, as the change names it in a file of a layout another tool
// reads. The comment heads the statement a node renders. A planner's own note
// is a report, not a change: it is a statement of its own with no change
// comment, so it does not land under the change of the statement after it,
// which may be another change altogether.
func TestBuildMigrationFileContents_WritesEachChangeUnderItsComment_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		format migrationwrite.FileFormat
		want   string
	}{
		{
			name:   "a native file",
			format: migrationwrite.FileFormat{Template: atlasreport.NormalizeMigrateDiffFormat("")},
			want: "-- Create \"owners\" table\n" +
				"CREATE TABLE \"owners\" (\"id\" BIGINT PRIMARY KEY NOT NULL);\n" +
				"-- Create index \"owners_id_idx\" to table: \"owners\"\n" +
				"CREATE INDEX \"owners_id_idx\" ON \"owners\" (\"id\");\n" +
				"-- NOTE: archive is dropped by request\n" +
				"-- Drop \"archive\" table\n" +
				"DROP TABLE \"archive\";\n",
		},
		{
			name:   "a file another tool reads",
			format: migrationwrite.FileFormat{Template: atlasreport.NormalizeMigrateDiffFormat(""), Foreign: true},
			want: "-- create \"owners\" table\n" +
				"CREATE TABLE \"owners\" (\"id\" BIGINT PRIMARY KEY NOT NULL);\n" +
				"-- create index \"owners_id_idx\" to table: \"owners\"\n" +
				"CREATE INDEX \"owners_id_idx\" ON \"owners\" (\"id\");\n" +
				"-- NOTE: archive is dropped by request\n" +
				"-- drop \"archive\" table\n" +
				"DROP TABLE \"archive\";\n",
		},
		{
			// The note ends its line, so the statement after it is not part
			// of its line comment.
			name:   "a template that writes every statement on one line",
			format: migrationwrite.FileFormat{Template: atlasreport.NormalizeMigrateDiffFormat(`{{ range .Changes }}{{ .Cmd }}; {{ end }}`)},
			want: "CREATE TABLE \"owners\" (\"id\" BIGINT PRIMARY KEY NOT NULL); " +
				"CREATE INDEX \"owners_id_idx\" ON \"owners\" (\"id\"); " +
				"-- NOTE: archive is dropped by request\n; " +
				"DROP TABLE \"archive\"; ",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			contents, err := migrationwrite.BuildMigrationFileContents(
				t.Context(), selectedRuntime(c),
				platform.Postgres, capability.ForDialect(platform.Postgres), tt.format, changeCommentNodes())

			c.Assert(err, qt.IsNil)
			c.Assert(contents, qt.HasLen, 1)
			c.Assert(contents[0].SQL, qt.Equals, tt.want)
		})
	}
}

// explainedCheckNodes is the ClickHouse plan that adds the CHECK t_held to
// table t: a scan of the rows t holds, note in front of the ADD CONSTRAINT,
// and the scan after it.
func explainedCheckNodes(note ast.Node) []ast.Node {
	const scan = "SELECT throwIf(count() > 0, 't_held is broken by rows t holds') FROM `t` WHERE NOT ifNull((v > 0), 0);"
	return []ast.Node{
		ast.NewRawSQL(scan),
		note,
		&ast.AlterTableNode{Name: "t", Operations: []ast.AlterOperation{&ast.AddConstraintOperation{Constraint: &ast.ConstraintNode{
			Type: ast.CheckConstraint, Name: "t_held", Expression: "v > 0",
		}}}},
		ast.NewRawSQL(scan),
	}
}

// TestBuildMigrationFileContents_WritesAnExplainingNoteUnderItsChange_HappyPath
// pins where a note that explains the statement after it goes in a migration
// file: under the comment naming that statement's change, next to the
// statement, in every layout. The note stays on the statement rather than
// becoming a statement of its own. An ordinary note in the same place is a
// statement of its own above the change comment.
func TestBuildMigrationFileContents_WritesAnExplainingNoteUnderItsChange_HappyPath(t *testing.T) {
	const note = "CLICKHOUSE: ADD CONSTRAINT t_held checks only the rows written after it; " +
		"a SELECT ahead of it and one after it scan t for held rows the CHECK refuses"
	const scan = "SELECT throwIf(count() > 0, 't_held is broken by rows t holds') FROM `t` WHERE NOT ifNull((v > 0), 0)"
	const add = "ALTER TABLE `t` ADD CONSTRAINT `t_held` CHECK (v > 0)"
	explaining := &ast.CommentNode{Text: note, ExplainsNext: true}
	tests := []struct {
		name           string
		note           ast.Node
		format         migrationwrite.FileFormat
		want           string
		wantStatements []migrationwrite.Statement
	}{
		{
			name:   "a native file",
			note:   explaining,
			format: migrationwrite.FileFormat{Template: atlasreport.NormalizeMigrateDiffFormat("")},
			want:   scan + ";\n-- Modify \"t\" table\n-- " + note + "\n" + add + ";\n" + scan + ";\n",
			wantStatements: []migrationwrite.Statement{
				{SQL: scan},
				{SQL: "-- " + note + "\n" + add, Change: `modify "t" table`, ExplainingLines: 1},
				{SQL: scan},
			},
		},
		{
			name:   "a file another tool reads",
			note:   explaining,
			format: migrationwrite.FileFormat{Template: atlasreport.NormalizeMigrateDiffFormat(""), Foreign: true},
			want:   scan + ";\n-- modify \"t\" table\n-- " + note + "\n" + add + ";\n" + scan + ";\n",
			wantStatements: []migrationwrite.Statement{
				{SQL: scan},
				{SQL: "-- " + note + "\n" + add, Change: `modify "t" table`, ExplainingLines: 1},
				{SQL: scan},
			},
		},
		{
			name:   "a template that writes every statement on one line",
			note:   explaining,
			format: migrationwrite.FileFormat{Template: atlasreport.NormalizeMigrateDiffFormat(`{{ range .Changes }}{{ .Cmd }}; {{ end }}`)},
			want:   scan + "; -- " + note + "\n" + add + "; " + scan + "; ",
			wantStatements: []migrationwrite.Statement{
				{SQL: scan},
				{SQL: "-- " + note + "\n" + add, Change: `modify "t" table`, ExplainingLines: 1},
				{SQL: scan},
			},
		},
		{
			name:   "an ordinary note",
			note:   ast.NewComment(note),
			format: migrationwrite.FileFormat{Template: atlasreport.NormalizeMigrateDiffFormat("")},
			want:   scan + ";\n-- " + note + "\n-- Modify \"t\" table\n" + add + ";\n" + scan + ";\n",
			wantStatements: []migrationwrite.Statement{
				{SQL: scan},
				{SQL: "-- " + note},
				{SQL: add, Change: `modify "t" table`},
				{SQL: scan},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			contents, err := migrationwrite.BuildMigrationFileContents(
				t.Context(), selectedRuntime(c),
				platform.ClickHouse, capability.ForDialect(platform.ClickHouse), tt.format, explainedCheckNodes(tt.note))

			c.Assert(err, qt.IsNil)
			c.Assert(contents, qt.HasLen, 1)
			c.Assert(contents[0].SQL, qt.Equals, tt.want)
			c.Assert(contents[0].Statements, qt.DeepEquals, tt.wantStatements)
		})
	}
}
