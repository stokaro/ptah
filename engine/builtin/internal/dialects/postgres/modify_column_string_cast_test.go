package postgres_test

import (
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
)

// TestPostgres_ModifyColumn_StringSourceGetsAUsingCast renders a change from a
// string type to a type outside PostgreSQL's string category with the USING
// cast PostgreSQL requires. A conversion from a string type is an explicit
// cast, so `ALTER COLUMN a TYPE real` on a text column fails with SQLSTATE
// 42804 even when every value is NULL, measured on PostgreSQL 19: the down
// file of a change from real to text failed so (stokaro/ptah#7490). A default
// the column keeps is dropped before the cast and set after it, since no
// assignment cast converts it either.
func TestPostgres_ModifyColumn_StringSourceGetsAUsingCast(t *testing.T) {
	withDefault := ast.NewColumn("a", "real")
	withDefault.Default = &ast.DefaultValue{Value: "0"}
	tests := []struct {
		name     string
		previous string
		column   *ast.ColumnNode
		want     []string
	}{
		{
			name: "text to real", previous: "text", column: ast.NewColumn("a", "real"),
			want: []string{`ALTER TABLE "t" ALTER COLUMN "a" TYPE real USING "a"::real;`},
		},
		{
			name: "character varying to integer", previous: "character varying(20)", column: ast.NewColumn("a", "INTEGER"),
			want: []string{`ALTER TABLE "t" ALTER COLUMN "a" TYPE INTEGER USING "a"::INTEGER;`},
		},
		{
			name: "an array of text to an array of real", previous: "text[]", column: ast.NewColumn("a", "real[]"),
			want: []string{`ALTER TABLE "t" ALTER COLUMN "a" TYPE real[] USING "a"::real[];`},
		},
		{
			name: "text with a default to real", previous: "text", column: withDefault,
			want: []string{
				`ALTER TABLE "t" ALTER COLUMN "a" DROP DEFAULT;`,
				`ALTER TABLE "t" ALTER COLUMN "a" TYPE real USING "a"::real;`,
				`ALTER TABLE "t" ALTER COLUMN "a" SET DEFAULT 0;`,
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			alter := &ast.AlterTableNode{
				Name: "t",
				Operations: []ast.AlterOperation{&ast.ModifyColumnOperation{
					Column: test.column, PreviousType: test.previous,
					HasChanged: true, Changed: ast.ColumnProperties{Type: true},
				}},
			}

			c.Assert(nonEmptyLines(renderPG(t, alter)), qt.DeepEquals, test.want)
		})
	}
}

// TestPostgres_ModifyColumn_AssignmentCastGetsNoUsingCast renders the changes
// an assignment cast makes, and a change from a type the plan does not know,
// with no USING. Between two string types the assignment cast refuses a value
// too long for varchar(5), where an explicit cast would cut it.
func TestPostgres_ModifyColumn_AssignmentCastGetsNoUsingCast(t *testing.T) {
	tests := []struct {
		name     string
		previous string
		column   *ast.ColumnNode
		want     string
	}{
		{name: "text to varchar", previous: "text", column: ast.NewColumn("a", "varchar(5)"),
			want: `ALTER TABLE "t" ALTER COLUMN "a" TYPE varchar(5);`},
		{name: "real to text", previous: "real", column: ast.NewColumn("a", "text"),
			want: `ALTER TABLE "t" ALTER COLUMN "a" TYPE text;`},
		{name: "an unknown previous type", column: ast.NewColumn("a", "real"),
			want: `ALTER TABLE "t" ALTER COLUMN "a" TYPE real;`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			alter := &ast.AlterTableNode{
				Name: "t",
				Operations: []ast.AlterOperation{&ast.ModifyColumnOperation{
					Column: test.column, PreviousType: test.previous,
					HasChanged: true, Changed: ast.ColumnProperties{Type: true},
				}},
			}

			c.Assert(nonEmptyLines(renderPG(t, alter)), qt.DeepEquals, []string{test.want})
		})
	}
}

// nonEmptyLines is the rendered output as its lines, each trimmed, without
// the blank ones.
func nonEmptyLines(output string) []string {
	lines := strings.Split(output, "\n")
	for i := range lines {
		lines[i] = strings.TrimSpace(lines[i])
	}
	return slices.DeleteFunc(lines, func(line string) bool { return line == "" })
}
