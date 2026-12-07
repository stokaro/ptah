package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/internal/parser"
)

// addedElements names what the operations of the one ALTER TABLE sql holds
// add, in order: "column <name> <type>" or "constraint <name>".
func addedElements(c *qt.C, dialect, sql string) []string {
	c.Helper()
	statements, err := parser.NewParser(sql, parser.WithDialect(dialect)).Parse()
	c.Assert(err, qt.IsNil)
	c.Assert(statements.Statements, qt.HasLen, 1)
	alter, ok := statements.Statements[0].(*ast.AlterTableNode)
	c.Assert(ok, qt.IsTrue)
	added := make([]string, 0, len(alter.Operations))
	for _, operation := range alter.Operations {
		switch operation := operation.(type) {
		case *ast.AddColumnOperation:
			added = append(added, "column "+operation.Column.Name+" "+operation.Column.Type)
		case *ast.AddConstraintOperation:
			added = append(added, "constraint "+operation.Constraint.Name)
		default:
			added = append(added, "other")
		}
	}
	return added
}

// TestParseAddList_HappyPath reads Oracle's ADD (element, ...), each element a
// column or a table constraint, in the order the list states them. Every row
// runs on Oracle Free 23.26.4. A document of no dialect reads the list too,
// as it takes what any dialect does.
func TestParseAddList_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		want    []string
	}{
		{
			name:    "one column",
			dialect: platform.Oracle,
			sql:     "ALTER TABLE t ADD (c NUMBER);",
			want:    []string{"column c NUMBER"},
		},
		{
			name:    "two columns",
			dialect: platform.Oracle,
			sql:     "ALTER TABLE t ADD (d NUMBER, e VARCHAR2(10) NOT NULL);",
			want:    []string{"column d NUMBER", "column e VARCHAR2(10)"},
		},
		{
			name:    "a constraint alone",
			dialect: platform.Oracle,
			sql:     "ALTER TABLE t ADD (CONSTRAINT t_uq UNIQUE (c));",
			want:    []string{"constraint t_uq"},
		},
		{
			name:    "a column, then a constraint",
			dialect: platform.Oracle,
			sql:     "ALTER TABLE t ADD (f NUMBER, CONSTRAINT t_ck CHECK (f > 0));",
			want:    []string{"column f NUMBER", "constraint t_ck"},
		},
		{
			name:    "a constraint, then a column",
			dialect: platform.Oracle,
			sql:     "ALTER TABLE t ADD (CONSTRAINT t_ck2 CHECK (d > 0), g NUMBER);",
			want:    []string{"constraint t_ck2", "column g NUMBER"},
		},
		{
			name:    "a column with a default beside a primary key",
			dialect: platform.Oracle,
			sql:     "ALTER TABLE t ADD (n NUMBER DEFAULT 1, CONSTRAINT t_pk PRIMARY KEY (x));",
			want:    []string{"column n NUMBER", "constraint t_pk"},
		},
		{
			name:    "an unnamed check",
			dialect: platform.Oracle,
			sql:     "ALTER TABLE t ADD (CHECK (c > 0));",
			want:    []string{"constraint "},
		},
		{
			name:    "a column without parentheses",
			dialect: platform.Oracle,
			sql:     "ALTER TABLE t ADD c NUMBER;",
			want:    []string{"column c NUMBER"},
		},
		{
			name:    "a document of no dialect",
			dialect: "",
			sql:     "ALTER TABLE t ADD (p NUMBER, q NUMBER);",
			want:    []string{"column p NUMBER", "column q NUMBER"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(addedElements(c, test.dialect, test.sql), qt.DeepEquals, test.want)
		})
	}
}

// TestParseAddList_FailurePath refuses the lists Oracle Free 23.26.4 refuses:
// an empty list and a comma after the last element (ORA-00931), and a list
// after ADD COLUMN (ORA-03050). PostgreSQL has no list after ADD, and its
// server answers a syntax error, so a PostgreSQL document refuses it too.
func TestParseAddList_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		wantErr string
	}{
		{
			name:    "an empty list",
			dialect: platform.Oracle,
			sql:     "ALTER TABLE t ADD ();",
			wantErr: `(?s).*expected column name.*`,
		},
		{
			name:    "a comma after the last element",
			dialect: platform.Oracle,
			sql:     "ALTER TABLE t ADD (m NUMBER,);",
			wantErr: `(?s).*expected column name.*`,
		},
		{
			name:    "a list after ADD COLUMN",
			dialect: platform.Oracle,
			sql:     "ALTER TABLE t ADD COLUMN (o NUMBER);",
			wantErr: `(?s).*expected column name.*`,
		},
		{
			name:    "a word after a column",
			dialect: platform.Oracle,
			sql:     "ALTER TABLE t ADD (r NUMBER s);",
			wantErr: `(?s).*unsupported column attribute: S.*`,
		},
		{
			name:    "a column after a constraint without a comma",
			dialect: platform.Oracle,
			sql:     "ALTER TABLE t ADD (CONSTRAINT t_ck CHECK (x > 0) y NUMBER);",
			wantErr: `(?s).*expected ',' or '\)' after an element of the ADD list, got "y".*`,
		},
		{
			name:    "a list on PostgreSQL",
			dialect: platform.Postgres,
			sql:     "ALTER TABLE t ADD (c integer);",
			wantErr: `(?s).*expected column name.*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parser.NewParser(test.sql, parser.WithDialect(test.dialect)).Parse()

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(statements, qt.IsNil)
		})
	}
}
