//go:build integration

package dbschema_test

import (
	"fmt"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/dbschema"
	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/internal/dbtarget"
)

// These tests read a SQL schema document whose composite foreign key limits
// ON DELETE SET NULL to one column, the PostgreSQL 15 form stokaro/ptah#3562
// found refused. They apply what the document plans, plan again, and read the
// key back from the server.

const (
	notNullTenant  = "tenant integer NOT NULL"
	nullableTenant = "tenant integer"
)

// deleteListDocument is a parent and a child whose key covers (tenant,
// parent_id). tenant declares the child's tenant column, and action is the
// ON DELETE clause, list included.
func deleteListDocument(tenant, action string) map[string]string {
	return map[string]string{"schema.sql": `
CREATE TABLE "%[1]s".parents (tenant integer, id integer, PRIMARY KEY (tenant, id));
CREATE TABLE "%[1]s".children (
    id        integer PRIMARY KEY,
    ` + tenant + `,
    parent_id integer,
    CONSTRAINT children_parent_fk FOREIGN KEY (tenant, parent_id)
        REFERENCES "%[1]s".parents (tenant, id) ` + action + ` DEFERRABLE INITIALLY DEFERRED
);
COMMENT ON CONSTRAINT children_parent_fk ON "%[1]s".children IS 'Parent key comment';
`}
}

// liveDeleteColumns reads back the ON DELETE column list of the child's key.
func liveDeleteColumns(c *qt.C, conn *dbschema.DatabaseConnection, schemaName string) []string {
	c.Helper()
	live, err := dbschema.ReadSchemaWithSchemasContext(c.Context(), conn, []string{schemaName})
	c.Assert(err, qt.IsNil)
	var constraints []catalog.Constraint
	for _, constraint := range live.Constraints {
		if constraint.Name == "children_parent_fk" {
			constraints = append(constraints, constraint)
		}
	}
	c.Assert(constraints, qt.HasLen, 1)
	columns, _, err := pgtable.DeleteColumnsOf(constraints[0].Facets)
	c.Assert(err, qt.IsNil)
	return columns
}

// The key is created with its list over a NOT NULL tenant, compares clean
// against the document, reads back, and does what the list says: deleting the
// parent clears parent_id and keeps tenant.
func TestPostgresLiveForeignKeyDeleteColumnListConverges(t *testing.T) {
	c := qt.New(t)
	conn, schemaName := newDocumentSchema(c, dbtarget.PostgreSQL)

	settleDocument(c, conn, schemaName, deleteListDocument(notNullTenant, "ON DELETE SET NULL (parent_id)"))

	c.Assert(liveDeleteColumns(c, conn, schemaName), qt.DeepEquals, []string{"parent_id"})
	execStatements(c, conn, []string{
		fmt.Sprintf(`INSERT INTO "%s".parents VALUES (1, 1)`, schemaName),
		fmt.Sprintf(`INSERT INTO "%s".children VALUES (10, 1, 1)`, schemaName),
		fmt.Sprintf(`DELETE FROM "%s".parents`, schemaName),
	})
	var tenant int
	var parentID *int
	err := conn.QueryRowContext(c.Context(),
		fmt.Sprintf(`SELECT tenant, parent_id FROM "%s".children WHERE id = 10`, schemaName),
	).Scan(&tenant, &parentID)
	c.Assert(err, qt.IsNil)
	c.Assert(tenant, qt.Equals, 1)
	c.Assert(parentID, qt.IsNil)
}

// A list that changes which columns the action clears plans a change, in both
// directions, and the change settles. The narrowing row is the control for the
// test above: a clean second plan there is agreement, not a comparator that
// ignores the list.
func TestPostgresLiveForeignKeyDeleteColumnListChangePlans(t *testing.T) {
	tests := []struct {
		name        string
		from, to    string
		wantInPlan  string
		wantColumns []string
	}{
		{
			name:        "narrowed",
			from:        "ON DELETE SET NULL",
			to:          "ON DELETE SET NULL (parent_id)",
			wantInPlan:  `ON DELETE SET NULL ("parent_id")`,
			wantColumns: []string{"parent_id"},
		},
		{
			name:       "widened",
			from:       "ON DELETE SET NULL (parent_id)",
			to:         "ON DELETE SET NULL",
			wantInPlan: "ON DELETE SET NULL",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn, schemaName := newDocumentSchema(c, dbtarget.PostgreSQL)
			settleDocument(c, conn, schemaName, deleteListDocument(nullableTenant, test.from))

			statements := planDocument(c, conn, schemaName, deleteListDocument(nullableTenant, test.to))

			c.Assert(strings.Join(statements, "\n"), qt.Contains, test.wantInPlan)
			execStatements(c, conn, statements)
			c.Assert(planDocument(c, conn, schemaName, deleteListDocument(nullableTenant, test.to)), qt.HasLen, 0)
			c.Assert(liveDeleteColumns(c, conn, schemaName), qt.DeepEquals, test.wantColumns)
			var comment string
			var deferrable, deferred bool
			err := conn.QueryRowContext(c.Context(), `SELECT obj_description(c.oid, 'pg_constraint'), c.condeferrable, c.condeferred
FROM pg_constraint c JOIN pg_namespace n ON n.oid = c.connamespace
WHERE n.nspname = $1 AND c.conname = 'children_parent_fk'`, schemaName).Scan(&comment, &deferrable, &deferred)
			c.Assert(err, qt.IsNil)
			c.Assert(comment, qt.Equals, "Parent key comment")
			c.Assert(deferrable, qt.IsTrue)
			c.Assert(deferred, qt.IsTrue)
		})
	}
}

// A list naming every column of the key says what no list says. The server
// prints such a list back, so a key created with one compares clean against a
// document without it, and the reverse.
func TestPostgresLiveForeignKeyFullDeleteColumnListIsNoList(t *testing.T) {
	tests := []struct {
		name     string
		from, to string
	}{
		{name: "created with every column, declared with none", from: "ON DELETE SET NULL (tenant, parent_id)", to: "ON DELETE SET NULL"},
		{name: "created with none, declared with every column", from: "ON DELETE SET NULL", to: "ON DELETE SET NULL (parent_id, tenant)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn, schemaName := newDocumentSchema(c, dbtarget.PostgreSQL)
			settleDocument(c, conn, schemaName, deleteListDocument(nullableTenant, test.from))

			statements := planDocument(c, conn, schemaName, deleteListDocument(nullableTenant, test.to))

			c.Assert(statements, qt.HasLen, 0)
		})
	}
}
