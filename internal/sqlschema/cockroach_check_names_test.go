package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlschema"
)

// TestRead_CockroachUnnamedCheckNames_HappyPath gives an unnamed CHECK the
// name CockroachDB gives it, so a schema file compares equal to the database
// its own SQL built (stokaro/ptah#6897). Each expected name was read back from
// pg_constraint on CockroachDB v26.4.1 and v25.4.21 after running the row's
// SQL.
func TestRead_CockroachUnnamedCheckNames_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want []string
	}{
		{
			name: "a call over a column",
			sql:  "CREATE TABLE orders (id int8 PRIMARY KEY, qty int8 CHECK (is_pos(qty)));",
			want: []string{"orders check_qty: is_pos(qty)"},
		},
		{
			name: "two columns on the table",
			sql:  "CREATE TABLE o2 (c int8, d int8, CHECK (c > d));",
			want: []string{"o2 check_c_d: c > d"},
		},
		{
			name: "the table's CHECK is named before the column's",
			sql:  "CREATE TABLE t4 (a int8 CHECK (a > 0), CHECK (a > 1));",
			want: []string{"t4 check_a1: a > 0", "t4 check_a: a > 1"},
		},
		{
			name: "two on one column",
			sql:  "CREATE TABLE t5 (b int8 CHECK (b > 0) CHECK (b > 1));",
			want: []string{"t5 check_b1: b > 1", "t5 check_b: b > 0"},
		},
		{
			name: "a column's second CHECK is named with the column's",
			sql:  "CREATE TABLE t8 (a int8 CHECK (a > 0) CHECK (a > 2), CHECK (a > 1));",
			want: []string{"t8 check_a1: a > 0", "t8 check_a2: a > 2", "t8 check_a: a > 1"},
		},
		{
			name: "the table's CHECKs in the order written, then the columns'",
			sql:  "CREATE TABLE t9 (a int8 CHECK (a > 0), b int8 CHECK (b > 0), CHECK (a > b), CHECK (a > 5));",
			want: []string{"t9 check_a1: a > 0", "t9 check_a: a > 5", "t9 check_a_b: a > b", "t9 check_b: b > 0"},
		},
		{
			name: "a table's CHECK written before the column",
			sql:  "CREATE TABLE t10 (CHECK (a > 1), a int8 CHECK (a > 0));",
			want: []string{"t10 check_a1: a > 0", "t10 check_a: a > 1"},
		},
		{
			name: "a named CHECK keeps its name",
			sql:  "CREATE TABLE t6 (a int8 CONSTRAINT positive CHECK (a > 0), CHECK (a < 10));",
			want: []string{"t6 check_a: a < 10", "t6 positive: a > 0"},
		},
		{
			name: "no column",
			sql:  "CREATE TABLE t7 (a int8, CHECK (1 = 1));",
			want: []string{"t7 check: 1 = 1"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(test.sql), "cockroachdb")

			c.Assert(err, qt.IsNil)
			c.Assert(checkNames(database), qt.DeepEquals, test.want)
		})
	}
}

// TestReadOnto_CockroachAddedCheckNames_HappyPath names a CHECK an ALTER TABLE
// adds past the names the table holds: measured on CockroachDB v26.4.1, `ALTER
// TABLE t3 ADD CHECK (a > 0)` on a table holding check_a names it check_a1.
func TestReadOnto_CockroachAddedCheckNames_HappyPath(t *testing.T) {
	tests := []struct {
		name  string
		alter string
		want  []string
	}{
		{
			name:  "a CHECK on the table",
			alter: "ALTER TABLE t3 ADD CHECK (a > 0);",
			want:  []string{"t3 check_a1: a > 0"},
		},
		{
			name:  "a CHECK on an added column",
			alter: "ALTER TABLE t3 ADD COLUMN b int8 CHECK (b > a);",
			// The added column reaches the model without its table, which
			// the earlier document holds.
			want: []string{" check_b_a: b > a"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			earlier, _, err := sqlschema.Read([]byte("CREATE TABLE t3 (a int8, CONSTRAINT check_a CHECK (a < 100));"), "cockroachdb")
			c.Assert(err, qt.IsNil)

			later, _, err := sqlschema.ReadOnto([]byte(test.alter), "cockroachdb", sqlschema.NewDocument(&earlier))

			c.Assert(err, qt.IsNil)
			c.Assert(checkNames(later), qt.DeepEquals, test.want)
		})
	}
}
