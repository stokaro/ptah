package atlasreport_test

import (
	"bytes"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasreport"
)

// changeCommentPlan is two statements under the comments that name their
// changes, as `migrate diff` hands them to the report.
func changeCommentPlan() []atlasreport.SchemaChange {
	return []atlasreport.SchemaChange{
		{Cmd: "CREATE TABLE \"owners\" (\n  \"id\" bigint NOT NULL\n);", Comment: `create "owners" table`},
		{Cmd: `CREATE INDEX "owners_id_idx" ON "owners" ("id")`, Comment: `create index "owners_id_idx" to table: "owners"`},
	}
}

// TestWriteMigrateDiff_ChangeComments_HappyPath pins how a change's comment is
// written. Measured on the pinned community binary v1.3.0 against PostgreSQL
// 15.19, the `sql` helper of a native migration file writes the comment's
// first letter in upper case, `-- Create "owners" table`, while a
// golang-migrate file, written through that binary's own template, keeps it
// as the change names it. A template can also read the comment apart from the
// statement, as `.Comment`.
func TestWriteMigrateDiff_ChangeComments_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		format  string
		foreign bool
		want    string
	}{
		{
			name:   "the sql helper of a native file",
			format: `{{ sql . "  " }}`,
			want: "-- Create \"owners\" table\nCREATE TABLE \"owners\" (\n  \"id\" bigint NOT NULL\n);\n" +
				"-- Create index \"owners_id_idx\" to table: \"owners\"\nCREATE INDEX \"owners_id_idx\" ON \"owners\" (\"id\");\n",
		},
		{
			name:    "a file of a layout another tool reads",
			format:  `{{ sql . "\t" }}`,
			foreign: true,
			want: "-- create \"owners\" table\nCREATE TABLE \"owners\" (\n\t\"id\" bigint NOT NULL\n);\n" +
				"-- create index \"owners_id_idx\" to table: \"owners\"\nCREATE INDEX \"owners_id_idx\" ON \"owners\" (\"id\");\n",
		},
		{
			name:   "the template fields",
			format: `{{ range .Changes }}[{{ .Comment }}]{{ end }}`,
			want:   `[create "owners" table][create index "owners_id_idx" to table: "owners"]`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			report := atlasreport.NewSchemaDiff(atlasreport.SchemaDiffOptions{
				Dialect:           "postgres",
				Changes:           changeCommentPlan(),
				CommentsAsWritten: tt.foreign,
			})
			var out bytes.Buffer

			err := atlasreport.WriteMigrateDiff(&out, tt.format, report)

			c.Assert(err, qt.IsNil)
			c.Assert(out.String(), qt.Equals, tt.want)
		})
	}
}

// TestNameStatement_HappyPath pins where the comment that names a change goes:
// directly above the SQL it names, below any note the plan wrote at the head
// of the statement, such as a change a diff policy left out, and above the
// lines that explain the statement itself, such as the caveat of a ClickHouse
// ADD CONSTRAINT.
func TestNameStatement_HappyPath(t *testing.T) {
	const skip = "-- SKIP: DROP COLUMN of t.b omitted by diff policy (skip: drop_column)\n"
	const explained = "-- CLICKHOUSE: ADD CONSTRAINT t_held checks only the rows written after it\n"
	const add = "ALTER TABLE `t` ADD CONSTRAINT `t_held` CHECK (v > 0)"
	tests := []struct {
		name       string
		comment    string
		statement  string
		explaining int
		want       string
	}{
		{
			name:      "a statement",
			comment:   `add column "c" to table: "t"`,
			statement: `ALTER TABLE "t" ADD COLUMN "c" TEXT`,
			want:      "-- Add column \"c\" to table: \"t\"\nALTER TABLE \"t\" ADD COLUMN \"c\" TEXT",
		},
		{
			name:      "a statement under notes",
			comment:   `add column "c" to table: "t"`,
			statement: "-- SKIP: DROP COLUMN of t.b omitted by diff policy (skip: drop_column)\nALTER TABLE \"t\" ADD COLUMN \"c\" TEXT",
			want: "-- SKIP: DROP COLUMN of t.b omitted by diff policy (skip: drop_column)\n" +
				"-- Add column \"c\" to table: \"t\"\nALTER TABLE \"t\" ADD COLUMN \"c\" TEXT",
		},
		{
			name:      "a change nothing names",
			statement: "-- SKIP: DROP INDEX of t.t_a omitted by diff policy (skip: drop_index)\nALTER TABLE \"t\" ADD COLUMN \"c\" TEXT",
			want:      "-- SKIP: DROP INDEX of t.t_a omitted by diff policy (skip: drop_index)\nALTER TABLE \"t\" ADD COLUMN \"c\" TEXT",
		},
		{
			name:       "a statement under a line that explains it",
			comment:    `modify "t" table`,
			statement:  explained + add,
			explaining: 1,
			want:       "-- Modify \"t\" table\n" + explained + add,
		},
		{
			name:       "an explained statement under a note",
			comment:    `modify "t" table`,
			statement:  skip + explained + add,
			explaining: 1,
			want:       skip + "-- Modify \"t\" table\n" + explained + add,
		},
		{
			name:       "a count past the comment lines",
			comment:    `modify "t" table`,
			statement:  explained + add,
			explaining: 3,
			want:       "-- Modify \"t\" table\n" + explained + add,
		},
		{
			name:       "a count on a statement with no comment",
			comment:    `modify "t" table`,
			statement:  add,
			explaining: 1,
			want:       "-- Modify \"t\" table\n" + add,
		},
		{
			name:       "an explained change nothing names",
			statement:  explained + add,
			explaining: 1,
			want:       explained + add,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(atlasreport.NameStatement(tt.comment, tt.statement, tt.explaining), qt.Equals, tt.want)
		})
	}
}

// TestWriteSchemaDiff_ChangeCommentBelowANote_HappyPath pins the `sql` helper
// on a statement that opens with a note: the note stays first, and the name is
// written directly above the statement it names.
func TestWriteSchemaDiff_ChangeCommentBelowANote_HappyPath(t *testing.T) {
	c := qt.New(t)
	report := atlasreport.NewSchemaDiff(atlasreport.SchemaDiffOptions{
		Dialect: "postgres",
		Changes: []atlasreport.SchemaChange{{
			Cmd:     "-- SKIP: DROP COLUMN of t.b omitted by diff policy (skip: drop_column)\nALTER TABLE \"t\" ADD COLUMN \"c\" text",
			Comment: `add column "c" to table: "t"`,
		}},
	})
	var out bytes.Buffer

	err := atlasreport.WriteMigrateDiff(&out, `{{ sql . "  " }}`, report)

	c.Assert(err, qt.IsNil)
	c.Assert(out.String(), qt.Equals, "-- SKIP: DROP COLUMN of t.b omitted by diff policy (skip: drop_column)\n"+
		"-- Add column \"c\" to table: \"t\"\nALTER TABLE \"t\" ADD COLUMN \"c\" text;\n")
}

// TestWriteSchemaDiff_ExplainingLinesUnderTheChangeComment_HappyPath pins the
// `sql` helper on a statement that opens with a note and a line explaining
// it: the note stays first, the name follows it, and the explaining line is
// below the name, next to the statement. Without the count the explaining
// line is a note like any other and stays above the name. Each layout of the
// helper writes the same order.
func TestWriteSchemaDiff_ExplainingLinesUnderTheChangeComment_HappyPath(t *testing.T) {
	const skip = "-- SKIP: DROP COLUMN of t.w omitted by diff policy (skip: drop_column)\n"
	const explained = "-- CLICKHOUSE: ADD CONSTRAINT t_held checks only the rows written after it\n"
	const scan = "SELECT throwIf(count() > 0, 't_held is broken by rows t holds') FROM `t` WHERE NOT ifNull((v > 0), 0)"
	const add = "ALTER TABLE `t` ADD CONSTRAINT `t_held` CHECK (v > 0)"
	tests := []struct {
		name       string
		format     string
		explaining []int
		want       string
	}{
		{
			name:       "one statement a line",
			format:     `{{ sql . }}`,
			explaining: []int{0, 1},
			want:       scan + ";\n" + skip + "-- Modify \"t\" table\n" + explained + add + ";\n",
		},
		{
			name:       "an indented layout",
			format:     `{{ sql . "  " }}`,
			explaining: []int{0, 1},
			want:       scan + ";\n" + skip + "-- Modify \"t\" table\n" + explained + add + ";\n",
		},
		{
			name:   "no count",
			format: `{{ sql . }}`,
			want:   scan + ";\n" + skip + explained + "-- Modify \"t\" table\n" + add + ";\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			report := atlasreport.NewSchemaDiff(atlasreport.SchemaDiffOptions{
				Dialect: "clickhouse",
				Changes: []atlasreport.SchemaChange{
					{Cmd: scan},
					{Cmd: skip + explained + add, Comment: `modify "t" table`},
				},
				ExplainingLines: tt.explaining,
			})
			var out bytes.Buffer

			err := atlasreport.WriteMigrateDiff(&out, tt.format, report)

			c.Assert(err, qt.IsNil)
			c.Assert(out.String(), qt.Equals, tt.want)
		})
	}
}
