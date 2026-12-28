package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/internal/parser"
)

// deferralOf answers the deferral the one foreign key sql declares carries,
// at table level, on a column, or in ALTER TABLE ... ADD CONSTRAINT.
func deferralOf(c *qt.C, dialect, sql string) ast.ForeignKeyRef {
	c.Helper()
	statements, err := parser.NewParser(sql, parser.WithDialect(dialect)).Parse()
	c.Assert(err, qt.IsNil)
	var references []*ast.ForeignKeyRef
	for _, statement := range statements.Statements {
		switch node := statement.(type) {
		case *ast.CreateTableNode:
			for _, column := range node.Columns {
				if column.ForeignKey != nil {
					references = append(references, column.ForeignKey)
				}
			}
			for _, constraint := range node.Constraints {
				if constraint.Reference != nil {
					references = append(references, constraint.Reference)
				}
			}
		case *ast.AlterTableNode:
			for _, operation := range node.Operations {
				if add, ok := operation.(*ast.AddConstraintOperation); ok && add.Constraint.Reference != nil {
					references = append(references, add.Constraint.Reference)
				}
			}
		}
	}
	c.Assert(references, qt.HasLen, 1)
	return ast.ForeignKeyRef{Deferrable: references[0].Deferrable, Initially: references[0].Initially}
}

// TestParse_ForeignKeyDeferral_HappyPath reads the deferral clauses after a
// foreign key onto its reference. Each PostgreSQL row was run on PostgreSQL
// 18.6, and pg_constraint's condeferrable and condeferred say what the row
// wants; the SQLite rows were accepted by SQLite 3.51.
func TestParse_ForeignKeyDeferral_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		want    ast.ForeignKeyRef
	}{
		{
			name: "column enforcement between deferral and timing", dialect: platform.Postgres,
			sql:  "CREATE TABLE c (a int REFERENCES p(id) DEFERRABLE ENFORCED INITIALLY IMMEDIATE);",
			want: ast.ForeignKeyRef{Deferrable: true, Initially: "immediate"},
		},
		{
			name: "table enforcement between deferral and timing", dialect: platform.Postgres,
			sql:  "CREATE TABLE c (a int, FOREIGN KEY (a) REFERENCES p(id) DEFERRABLE ENFORCED INITIALLY DEFERRED);",
			want: ast.ForeignKeyRef{Deferrable: true, Initially: "deferred"},
		},
		{
			name: "NOT VALID between deferral and timing", dialect: platform.Postgres,
			sql:  "CREATE TABLE c (a int, FOREIGN KEY (a) REFERENCES p(id) DEFERRABLE NOT VALID INITIALLY DEFERRED);",
			want: ast.ForeignKeyRef{Deferrable: true, Initially: "deferred"},
		},
		{
			name: "NOT VALID in an added key", dialect: platform.Postgres,
			sql:  "ALTER TABLE c ADD CONSTRAINT f FOREIGN KEY (a) REFERENCES p(id) DEFERRABLE NOT VALID INITIALLY DEFERRED;",
			want: ast.ForeignKeyRef{Deferrable: true, Initially: "deferred"},
		},
		{
			name:    "a table-level key, deferred",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE c (a int, FOREIGN KEY (a) REFERENCES p (id) DEFERRABLE INITIALLY DEFERRED);",
			want:    ast.ForeignKeyRef{Deferrable: true, Initially: "deferred"},
		},
		{
			name:    "INITIALLY DEFERRED alone",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE c (a int, FOREIGN KEY (a) REFERENCES p (id) INITIALLY DEFERRED);",
			want:    ast.ForeignKeyRef{Deferrable: true, Initially: "deferred"},
		},
		{
			name:    "the timing first",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE c (a int REFERENCES p (id) INITIALLY IMMEDIATE DEFERRABLE);",
			want:    ast.ForeignKeyRef{Deferrable: true, Initially: "immediate"},
		},
		{
			name:    "a column's key after its actions, before another column",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE c (a int REFERENCES p (id) ON DELETE CASCADE DEFERRABLE, b int);",
			want:    ast.ForeignKeyRef{Deferrable: true},
		},
		{
			name:    "NOT DEFERRABLE",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE c (a int, CONSTRAINT c_fk FOREIGN KEY (a) REFERENCES p (id) NOT DEFERRABLE);",
			want:    ast.ForeignKeyRef{},
		},
		{
			name:    "DEFERRABLE twice",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE c (a int, FOREIGN KEY (a) REFERENCES p (id) DEFERRABLE DEFERRABLE);",
			want:    ast.ForeignKeyRef{Deferrable: true},
		},
		{
			name:    "ALTER TABLE adds a deferred key",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE c (a int);\nALTER TABLE c ADD CONSTRAINT c_fk FOREIGN KEY (a) REFERENCES p (id) DEFERRABLE INITIALLY DEFERRED;",
			want:    ast.ForeignKeyRef{Deferrable: true, Initially: "deferred"},
		},
		{
			name:    "a column's key on SQLite",
			dialect: platform.SQLite,
			sql:     "CREATE TABLE c (a int REFERENCES p (id) DEFERRABLE INITIALLY DEFERRED);",
			want:    ast.ForeignKeyRef{Deferrable: true, Initially: "deferred"},
		},
		{
			name:    "a table-level key on SQLite",
			dialect: platform.SQLite,
			sql:     "CREATE TABLE c (a int, FOREIGN KEY (a) REFERENCES p (id) NOT DEFERRABLE INITIALLY IMMEDIATE);",
			want:    ast.ForeignKeyRef{},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(deferralOf(c, test.dialect, test.sql), qt.DeepEquals, test.want)
		})
	}
}

// TestParse_KeyDeferralThatChangesNothing_HappyPath reads the clauses that
// say what a key or a CHECK is without them. PostgreSQL 18.6 accepts each
// row and records the constraint as not deferrable.
func TestParse_KeyDeferralThatChangesNothing_HappyPath(t *testing.T) {
	tests := []struct {
		name        string
		sql         string
		columns     []string
		constraints int
	}{
		{
			name:        "a table-level UNIQUE",
			sql:         "CREATE TABLE c (a int, UNIQUE (a) NOT DEFERRABLE INITIALLY IMMEDIATE);",
			columns:     []string{"a"},
			constraints: 1,
		},
		{name: "a column's UNIQUE", sql: "CREATE TABLE c (a int UNIQUE NOT DEFERRABLE, b int);", columns: []string{"a", "b"}},
		{
			name:        "a named column UNIQUE",
			sql:         "CREATE TABLE c (a int CONSTRAINT u UNIQUE NOT DEFERRABLE);",
			columns:     []string{"a"},
			constraints: 1,
		},
		{name: "a column's PRIMARY KEY", sql: "CREATE TABLE c (a int PRIMARY KEY INITIALLY IMMEDIATE);", columns: []string{"a"}},
		{
			name:        "an EXCLUDE",
			sql:         "CREATE TABLE c (r int, EXCLUDE USING btree (r WITH =) NOT DEFERRABLE);",
			columns:     []string{"r"},
			constraints: 1,
		},
		{name: "a CHECK", sql: "CREATE TABLE c (a int, CHECK (a > 0) NOT DEFERRABLE);", columns: []string{"a"}, constraints: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parser.NewParser(test.sql, parser.WithDialect(platform.Postgres), parser.WithSQL(exclusionParserRuntime(c).SQL())).Parse()

			c.Assert(err, qt.IsNil)
			c.Assert(statements.Statements, qt.HasLen, 1)
			table := statements.Statements[0].(*ast.CreateTableNode)
			c.Assert(columnNames(table), qt.DeepEquals, test.columns)
			c.Assert(len(table.Constraints)+len(table.OwnedConstraints), qt.Equals, test.constraints)
		})
	}
}

// TestParse_Deferral_FailurePath refuses a clause the model cannot carry, one
// the server refuses, and one in a place the server does not take it. The
// PostgreSQL messages quote PostgreSQL 18.6; MySQL 8.4 and MariaDB 11.8 answer
// ERROR 1064 to every clause, and SQLite 3.51 to the SQLite rows.
func TestParse_Deferral_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		wantErr string
	}{
		{
			name: "split contradictory column clauses", dialect: platform.Postgres,
			sql:     "CREATE TABLE c (a int REFERENCES p(id) DEFERRABLE ENFORCED NOT DEFERRABLE);",
			wantErr: `line 1, column \d+: deferral clause: conflicting constraint properties`,
		},
		{
			name: "split contradictory table timings", dialect: platform.Postgres,
			sql:     "CREATE TABLE c (a int, FOREIGN KEY (a) REFERENCES p(id) INITIALLY DEFERRED NOT VALID INITIALLY IMMEDIATE);",
			wantErr: `line 1, column \d+: INITIALLY: conflicting constraint properties`,
		},
		{
			name:    "a column's deferrable UNIQUE, added by ALTER TABLE",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE c (a int);\nALTER TABLE c ADD COLUMN b int UNIQUE DEFERRABLE;",
			wantErr: `line 2, column 39: DEFERRABLE UNIQUE: a column's deferrable key is read as the table's key .*`,
		},
		{
			name:    "CockroachDB",
			dialect: platform.CockroachDB,
			sql:     "CREATE TABLE c (a int, UNIQUE (a) NOT DEFERRABLE);",
			wantErr: `line 1, column 35: deferral clause: CockroachDB has no deferrable constraints, .*`,
		},
		{
			name:    "a foreign key on CockroachDB",
			dialect: platform.CockroachDB,
			sql:     "CREATE TABLE c (a int REFERENCES p (id) DEFERRABLE);",
			wantErr: `line 1, column 41: deferral clause: CockroachDB has no deferrable constraints, .*`,
		},
		{
			name:    "a deferrable CHECK",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE c (a int, CHECK (a > 0) DEFERRABLE);",
			wantErr: `line 1, column 38: deferral clause: CHECK constraints cannot be marked DEFERRABLE`,
		},
		{
			name:    "after NOT NULL",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE c (a int NOT NULL DEFERRABLE);",
			wantErr: `line 1, column 32: misplaced deferral clause: .*`,
		},
		{
			name:    "after a column's second CHECK",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE c (a int CHECK (a > 0) CHECK (a < 9) NOT DEFERRABLE);",
			wantErr: `line 1, column 51: misplaced deferral clause: .*`,
		},
		{
			name:    "on a column with no constraint",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE c (a int DEFERRABLE);",
			wantErr: `line 1, column 23: misplaced deferral clause: .*`,
		},
		{
			name:    "DEFERRABLE beside NOT DEFERRABLE",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE c (a int, FOREIGN KEY (a) REFERENCES p (id) DEFERRABLE NOT DEFERRABLE);",
			wantErr: `line 1, column 58: deferral clause: conflicting constraint properties`,
		},
		{
			name:    "INITIALLY DEFERRED beside NOT DEFERRABLE",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE c (a int, UNIQUE (a) INITIALLY DEFERRED NOT DEFERRABLE);",
			wantErr: `line 1, column 35: deferral clause: constraint declared INITIALLY DEFERRED must be DEFERRABLE`,
		},
		{
			name:    "two timings",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE c (a int, FOREIGN KEY (a) REFERENCES p (id) INITIALLY DEFERRED INITIALLY IMMEDIATE);",
			wantErr: `line 1, column 77: INITIALLY: conflicting constraint properties`,
		},
		{
			name:    "INITIALLY with no timing",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE c (a int, FOREIGN KEY (a) REFERENCES p (id) INITIALLY LATER);",
			wantErr: `line 1, column 68: expected DEFERRED or IMMEDIATE after INITIALLY`,
		},
		{
			name:    "MySQL",
			dialect: platform.MySQL,
			sql:     "CREATE TABLE c (a int, UNIQUE (a) NOT DEFERRABLE);",
			wantErr: `line 1, column 35: deferral clause: MySQL and MariaDB have no deferrable constraints.*`,
		},
		{
			name:    "MariaDB",
			dialect: platform.MariaDB,
			sql:     "CREATE TABLE c (a int, FOREIGN KEY (a) REFERENCES p (id) DEFERRABLE);",
			wantErr: `line 1, column 58: deferral clause: MySQL and MariaDB have no deferrable constraints.*`,
		},
		{
			name:    "an index, read with no dialect",
			dialect: "",
			sql:     "CREATE TABLE c (a int, KEY k (a) NOT DEFERRABLE);",
			wantErr: `line 1, column 34: deferral clause: an index takes none`,
		},
		{
			name:    "SQLite INITIALLY with no DEFERRABLE",
			dialect: platform.SQLite,
			sql:     "CREATE TABLE c (a int, FOREIGN KEY (a) REFERENCES p (id) INITIALLY DEFERRED);",
			wantErr: `line 1, column 58: INITIALLY: SQLite takes it only after \[NOT\] DEFERRABLE`,
		},
		{
			name:    "SQLite after a UNIQUE",
			dialect: platform.SQLite,
			sql:     "CREATE TABLE c (a int, UNIQUE (a) NOT DEFERRABLE);",
			wantErr: `line 1, column 35: deferral clause: SQLite takes one only after a foreign key, not after UNIQUE`,
		},
		{
			name:    "SQLite after a CHECK",
			dialect: platform.SQLite,
			sql:     "CREATE TABLE c (a int, CHECK (a > 0) NOT DEFERRABLE);",
			wantErr: `line 1, column 38: deferral clause: SQLite takes one only after a foreign key, not after CHECK`,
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

// TestParse_UnreadClauseAfterATableElement_FailurePath refuses a word after a
// table element instead of reading it as the start of a column. Read that way,
// each row gains a column named after its first word, with no type, and loses
// the clause: `UNIQUE (a) DEFERRABLE` is a column `deferrable`
// (stokaro/ptah#3818).
func TestParse_UnreadClauseAfterATableElement_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		wantErr string
	}{
		{
			name:    "NOT NULL after a CHECK",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE c (a int, CHECK (a > 0) NOT NULL);",
			wantErr: `line 1, column 38: unexpected NOT after a table element: expected ',' or '\)'`,
		},
		{
			name:    "MATCH after a foreign key's actions",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE c (a int, FOREIGN KEY (a) REFERENCES p (id) ON DELETE CASCADE MATCH SIMPLE);",
			wantErr: `line 1, column 76: unexpected MATCH after a table element: expected ',' or '\)'`,
		},
		{
			name:    "NO INHERIT after a CHECK",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE c (a int, CHECK (a > 0) NO INHERIT);",
			wantErr: `line 1, column 38: unexpected NO after a table element: expected ',' or '\)'`,
		},
		{
			name:    "a tablespace after an index, read with no dialect",
			dialect: "",
			sql:     "CREATE TABLE c (a int, KEY k (a) USING INDEX TABLESPACE x);",
			wantErr: `line 1, column 34: unexpected USING after a table element: expected ',' or '\)'`,
		},
		{
			name:    "a MariaDB index option for another engine",
			dialect: platform.MariaDB,
			sql:     "CREATE TABLE c (a int, KEY k (a) CLUSTERING = YES);",
			wantErr: `line 1, column 34: unexpected CLUSTERING after a table element: expected ',' or '\)'`,
		},
		{
			name:    "an index option on PostgreSQL",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE c (a int, UNIQUE (a) VISIBLE);",
			wantErr: `line 1, column 35: unexpected VISIBLE after a table element: expected ',' or '\)'`,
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

// columnNames lists the columns table declares, in order.
func columnNames(table *ast.CreateTableNode) []string {
	names := make([]string, 0, len(table.Columns))
	for _, column := range table.Columns {
		names = append(names, column.Name)
	}
	return names
}

// TestParse_CheckDeferral_HappyPath reads a deferral clause after a table's
// CHECK on Oracle, whose descriptor keeps it: Oracle Free 23.26 creates
// `CHECK (n > 0) DEFERRABLE INITIALLY DEFERRED` deferrable. PostgreSQL
// refuses the same clause; TestParse_Deferral_FailurePath holds that row.
func TestParse_CheckDeferral_HappyPath(t *testing.T) {
	tests := []struct {
		name       string
		sql        string
		deferrable bool
		initially  string
	}{
		{name: "deferred", sql: "CREATE TABLE c (n NUMBER, CONSTRAINT ck CHECK (n > 0) DEFERRABLE INITIALLY DEFERRED);", deferrable: true, initially: "deferred"},
		{name: "INITIALLY DEFERRED alone", sql: "CREATE TABLE c (n NUMBER, CHECK (n > 0) INITIALLY DEFERRED);", deferrable: true, initially: "deferred"},
		{name: "deferrable", sql: "CREATE TABLE c (n NUMBER, CHECK (n > 0) DEFERRABLE);", deferrable: true},
		{name: "not deferrable", sql: "CREATE TABLE c (n NUMBER, CHECK (n > 0) NOT DEFERRABLE);"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parser.NewParser(test.sql, parser.WithDialect(platform.Oracle), parser.WithSQL(exclusionParserRuntime(c).SQL())).Parse()

			c.Assert(err, qt.IsNil)
			table := statements.Statements[0].(*ast.CreateTableNode)
			c.Assert(table.Constraints, qt.HasLen, 1)
			c.Assert(table.Constraints[0].Type, qt.Equals, ast.CheckConstraint)
			c.Assert(table.Constraints[0].Deferrable, qt.Equals, test.deferrable)
			c.Assert(table.Constraints[0].Initially, qt.Equals, test.initially)
		})
	}
}

// TestParse_ColumnCheckDeferral_HappyPath reads a deferral clause after a
// column's CHECK on Oracle, which keeps it as it keeps one after a table's:
// Oracle Free 23.26 creates `n NUMBER CHECK (n > 0) DEFERRABLE INITIALLY
// DEFERRED` deferred. A CHECK that defers becomes the table's CHECK under the
// name the column gave it, which is where the model keeps the clause; one
// that does not stays on the column. PostgreSQL refuses the clause after a
// column's CHECK; TestParse_Deferral_FailurePath holds that row.
func TestParse_ColumnCheckDeferral_HappyPath(t *testing.T) {
	tests := []struct {
		name        string
		sql         string
		constraints []*ast.ConstraintNode
		columnCheck string
	}{
		{
			name: "deferred",
			sql:  "CREATE TABLE c (n NUMBER CHECK (n > 0) DEFERRABLE INITIALLY DEFERRED);",
			constraints: []*ast.ConstraintNode{{
				Type: ast.CheckConstraint, Expression: "n > 0", Deferrable: true, Initially: "deferred",
			}},
		},
		{
			name: "named and deferrable",
			sql:  "CREATE TABLE c (n NUMBER CONSTRAINT ck CHECK (n > 0) DEFERRABLE);",
			constraints: []*ast.ConstraintNode{{
				Type: ast.CheckConstraint, Name: "ck", Expression: "n > 0", Deferrable: true,
			}},
		},
		{
			name:        "not deferrable",
			sql:         "CREATE TABLE c (n NUMBER CHECK (n > 0) NOT DEFERRABLE);",
			constraints: make([]*ast.ConstraintNode, 0),
			columnCheck: "n > 0",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parser.NewParser(test.sql, parser.WithDialect(platform.Oracle), parser.WithSQL(exclusionParserRuntime(c).SQL())).Parse()

			c.Assert(err, qt.IsNil)
			table := statements.Statements[0].(*ast.CreateTableNode)
			c.Assert(table.Constraints, qt.DeepEquals, test.constraints)
			c.Assert(table.Columns[0].Check, qt.Equals, test.columnCheck)
		})
	}
}
