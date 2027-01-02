//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// MySQL keeps the names of foreign keys, of CHECKs and of keys apart, so a table
// holds one of each under the name c1. One apply takes away or changes the ones
// the declaration leaves out or states in another way, and the next plan finds
// nothing to change. MySQL answers `DROP CONSTRAINT c1` with Error 3939 while
// two of them stand.
func TestSchemaApplyMySQLConstraintsOfOneNameE2E(t *testing.T) {
	const held = `CREATE TABLE p (id INT PRIMARY KEY);
CREATE TABLE t (id INT PRIMARY KEY, x INT,
  CONSTRAINT c1 CHECK (x > 0), CONSTRAINT c1 UNIQUE (x), CONSTRAINT c1 FOREIGN KEY (x) REFERENCES p (id));
`
	const parent = "CREATE TABLE p (id INT PRIMARY KEY);\nCREATE TABLE t (id INT PRIMARY KEY, x INT"
	tests := []struct {
		name, constraints string
		want              []string
	}{
		{name: "all leave"},
		{name: "the check and the foreign key leave", constraints: ", CONSTRAINT c1 UNIQUE (x)", want: []string{"UNIQUE"}},
		{name: "the check leaves beside the others", constraints: ", CONSTRAINT c1 UNIQUE (x), CONSTRAINT c1 FOREIGN KEY (x) REFERENCES p (id)",
			want: []string{"FOREIGN KEY", "UNIQUE"}},
		{name: "the check changes and the foreign key leaves", constraints: ", CONSTRAINT c1 CHECK (x > 1), CONSTRAINT c1 UNIQUE (x)",
			want: []string{"CHECK", "UNIQUE"}},
		{name: "the foreign key changes and the check leaves", constraints: ", CONSTRAINT c1 UNIQUE (x), " +
			"CONSTRAINT c1 FOREIGN KEY (x) REFERENCES p (id) ON DELETE CASCADE", want: []string{"FOREIGN KEY", "UNIQUE"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, dbtarget.MySQLAdmin)
			database, url := scratch.builtAs(c, "namesakes", held)
			desired := parent + test.constraints + ");\n"

			applied := applySchemaFile(c, url, desired, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(scratch.kindsNamed(c, database, "c1"), qt.DeepEquals, test.want)
			again := applySchemaFile(c, url, desired, "--dry-run")
			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
			c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
		})
	}
}

// kindsNamed is the type of each constraint of database called name, sorted.
func (s mysqlScratch) kindsNamed(c *qt.C, database, name string) []string {
	c.Helper()
	rows, err := s.admin.QueryContext(c.Context(), "SELECT CONSTRAINT_TYPE FROM information_schema.TABLE_CONSTRAINTS"+
		" WHERE CONSTRAINT_SCHEMA = ? AND CONSTRAINT_NAME = ? ORDER BY 1", database, name)
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	var kinds []string
	for rows.Next() {
		var kind string
		c.Assert(rows.Scan(&kind), qt.IsNil)
		kinds = append(kinds, kind)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return kinds
}
