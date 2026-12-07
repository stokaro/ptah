package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlschema"
)

// Oracle runs the ADD clauses of one ALTER TABLE one after another, with no
// comma between them. Measured on Oracle Free 23.26: each statement below
// runs, and the table ends with the columns and constraints it lists, in the
// order the clauses state them.
func TestRead_OracleAddSequence_HappyPath(t *testing.T) {
	tests := []struct {
		name        string
		sql         string
		columns     map[string][]string
		constraints []string
	}{
		{
			name:    "two lists",
			sql:     "CREATE TABLE t (x NUMBER);\nALTER TABLE t ADD (i NUMBER) ADD (j NUMBER);\n",
			columns: map[string][]string{"t": {"x", "i", "j"}},
		},
		{
			name:    "two bare columns",
			sql:     "CREATE TABLE t (x NUMBER);\nALTER TABLE t ADD m NUMBER ADD n NUMBER NOT NULL;\n",
			columns: map[string][]string{"t": {"x", "m", "n"}},
		},
		{
			name:    "a bare column and a list",
			sql:     "CREATE TABLE t (x NUMBER);\nALTER TABLE t ADD s NUMBER DEFAULT 1 ADD (u NUMBER);\n",
			columns: map[string][]string{"t": {"x", "s", "u"}},
		},
		{
			name: "two constraints, then a column",
			sql: "CREATE TABLE t (x NUMBER);\n" +
				"ALTER TABLE t ADD CONSTRAINT c1 CHECK (x > 0) ADD CONSTRAINT c2 CHECK (x < 100) ADD (r NUMBER);\n",
			columns:     map[string][]string{"t": {"x", "r"}},
			constraints: []string{"c1", "c2"},
		},
		{
			name:        "a column, then a constraint on it",
			sql:         "CREATE TABLE t (x NUMBER);\nALTER TABLE t ADD (q NUMBER) ADD CONSTRAINT c3 CHECK (q > 0);\n",
			columns:     map[string][]string{"t": {"x", "q"}},
			constraints: []string{"c3"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(test.sql), "oracle")

			c.Assert(err, qt.IsNil)
			c.Assert(columnsByName(database), qt.DeepEquals, test.columns)
			constraints := make([]string, 0, len(database.Constraints))
			for _, constraint := range database.Constraints {
				constraints = append(constraints, constraint.Name)
			}
			c.Assert(constraints, qt.DeepEquals, append(make([]string, 0), test.constraints...))
		})
	}
}

// Oracle refuses a comma between two clauses of an ALTER TABLE, and any clause
// but ADD beside another clause. Measured on Oracle Free 23.26: the comma
// answers ORA-01735, ADD then DROP COLUMN ORA-12987, DROP COLUMN then ADD
// ORA-03048, and ADD then RENAME COLUMN ORA-23290.
func TestRead_OracleAddSequence_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		sql     string
		wantErr string
	}{
		{
			name:    "a comma between two clauses",
			sql:     "CREATE TABLE t (x NUMBER);\nALTER TABLE t ADD (k NUMBER), ADD (l NUMBER);\n",
			wantErr: `line 2, column 29: ALTER TABLE: oracle writes its clauses one after another, and refuses a comma between them`,
		},
		{
			name:    "ADD, then DROP COLUMN",
			sql:     "CREATE TABLE t (x NUMBER, i NUMBER);\nALTER TABLE t ADD (p NUMBER) DROP COLUMN i;\n",
			wantErr: `line 2, column 30: ALTER TABLE: oracle takes a clause after another only when both are ADD clauses, got DROP after ADD`,
		},
		{
			name:    "DROP COLUMN, then ADD",
			sql:     "CREATE TABLE t (x NUMBER, w NUMBER);\nALTER TABLE t DROP COLUMN w ADD (a NUMBER);\n",
			wantErr: `line 2, column 29: ALTER TABLE: oracle takes a clause after another only when both are ADD clauses, got ADD after DROP`,
		},
		{
			name:    "ADD, then RENAME COLUMN",
			sql:     "CREATE TABLE t (x NUMBER, y NUMBER);\nALTER TABLE t ADD (b NUMBER) RENAME COLUMN y TO y2;\n",
			wantErr: `line 2, column 30: ALTER TABLE: oracle takes a clause after another only when both are ADD clauses, got RENAME after ADD`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, statements, err := sqlschema.Read([]byte(test.sql), "oracle")

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(database.Tables, qt.HasLen, 0)
			c.Assert(statements, qt.IsNil)
		})
	}
}

// Every other engine separates the clauses of an ALTER TABLE with commas, and
// the comma stays read there.
func TestRead_AlterClausesWithCommas_HappyPath(t *testing.T) {
	c := qt.New(t)

	database, _, err := sqlschema.Read([]byte("CREATE TABLE t (x int);\nALTER TABLE t ADD COLUMN i int, ADD COLUMN j int;\n"), "postgres")

	c.Assert(err, qt.IsNil)
	c.Assert(columnsByName(database), qt.DeepEquals, map[string][]string{"t": {"x", "i", "j"}})
}
