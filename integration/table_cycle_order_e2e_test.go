//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// A plan that creates tables referencing each other, with one before the cycle
// in the declaration and one that references it, applies on every server. The
// test reads the foreign keys back, one of each name, and the next plan finds
// nothing to change.
func TestSchemaApplyTablesOfACycleE2E(t *testing.T) {
	const desired = `CREATE TABLE z_free (id INT NOT NULL PRIMARY KEY);
CREATE TABLE c_item (id INT NOT NULL PRIMARY KEY, left_id INT, parent_id INT);
CREATE TABLE a_left (id INT NOT NULL PRIMARY KEY, right_id INT);
CREATE TABLE b_right (id INT NOT NULL PRIMARY KEY, left_id INT);
ALTER TABLE a_left ADD CONSTRAINT fk_left FOREIGN KEY (right_id) REFERENCES b_right (id);
ALTER TABLE b_right ADD CONSTRAINT fk_right FOREIGN KEY (left_id) REFERENCES a_left (id);
ALTER TABLE c_item ADD CONSTRAINT fk_item FOREIGN KEY (left_id) REFERENCES a_left (id);
ALTER TABLE c_item ADD CONSTRAINT fk_parent FOREIGN KEY (parent_id) REFERENCES c_item (id);
`
	for _, engine := range []dbtarget.Engine{dbtarget.PostgreSQL, dbtarget.MySQL, dbtarget.MariaDB, dbtarget.SQLServer} {
		t.Run(engine.String(), func(t *testing.T) {
			c := qt.New(t)
			url := dbtarget.Scratch(c, engine)

			applied := applySchemaFile(c, url, desired, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(heldForeignKeys(c, url), qt.DeepEquals, []string{"fk_item", "fk_left", "fk_parent", "fk_right"})
			again := applySchemaFile(c, url, desired, "--dry-run")
			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
			c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
		})
	}
}

// A table whose default draws from the sequence of a SERIAL column is created
// after the table that owns the sequence, also where a cycle stands between the
// two. PostgreSQL answers `relation "d_owner_id_seq" does not exist` otherwise.
func TestSchemaApplyASequenceOwnerBehindACycleE2E(t *testing.T) {
	const desired = `CREATE TABLE b_left (id INT PRIMARY KEY, right_id INT);
CREATE TABLE c_right (id INT PRIMARY KEY, left_id INT);
CREATE TABLE d_owner (id SERIAL PRIMARY KEY, left_id INT);
CREATE TABLE a_borrow (id BIGINT PRIMARY KEY DEFAULT nextval('d_owner_id_seq'));
ALTER TABLE b_left ADD CONSTRAINT fk_left FOREIGN KEY (right_id) REFERENCES c_right (id);
ALTER TABLE c_right ADD CONSTRAINT fk_right FOREIGN KEY (left_id) REFERENCES b_left (id);
ALTER TABLE d_owner ADD CONSTRAINT fk_owner FOREIGN KEY (left_id) REFERENCES b_left (id);
`
	c := qt.New(t)
	url := dbtarget.Scratch(c, dbtarget.PostgreSQL)

	applied := applySchemaFile(c, url, desired, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(heldForeignKeys(c, url), qt.DeepEquals, []string{"fk_left", "fk_owner", "fk_right"})
	again := applySchemaFile(c, url, desired, "--dry-run")
	c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
	c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
}

// heldForeignKeys is the name of every foreign key the database at url holds,
// sorted.
func heldForeignKeys(c *qt.C, url string) []string {
	c.Helper()
	conn := connectDevDialect(c, url)
	rows, err := conn.QueryContext(c.Context(), "SELECT CONSTRAINT_NAME FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS"+
		" WHERE CONSTRAINT_TYPE = 'FOREIGN KEY' AND TABLE_NAME IN ('a_left', 'b_left', 'b_right', 'c_item', 'c_right', 'd_owner')"+
		" ORDER BY CONSTRAINT_NAME")
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		c.Assert(rows.Scan(&name), qt.IsNil)
		names = append(names, name)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return names
}
