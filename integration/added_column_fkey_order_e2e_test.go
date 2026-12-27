//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// addedColumnForeignKey is one change that adds a column with a foreign key to
// child and, in the same apply, adds the key the foreign key references to
// parent. On PostgreSQL the foreign key of the added column was planned before
// the primary key, unique constraint or unique index it references, and the
// server refused the plan with "there is no unique constraint matching given
// keys for referenced table" (stokaro/ptah#8464).
//
// Each row starts from a database holding parent and child without the key,
// applies the desired schema once, and reads the key and the foreign key back
// from the server's catalog. The next apply must find nothing to change.
type addedColumnForeignKey struct {
	name     string
	keyQuery string
	keyWant  string
}

const (
	addedColumnForeignKeyInitial = "CREATE TABLE parent (id INT PRIMARY KEY, code TEXT NOT NULL);\n" +
		"CREATE TABLE child (cid INT PRIMARY KEY);\n"
	addedColumnForeignKeyChild = "CREATE TABLE child (cid INT PRIMARY KEY, pc TEXT REFERENCES parent(code));\n"
)

func TestSchemaApplyAddsNewColumnForeignKeyAfterReferencedKeyE2E(t *testing.T) {
	const (
		foreignKeyQuery = `SELECT pg_get_constraintdef(oid) FROM pg_constraint
			WHERE conrelid = 'public.child'::regclass AND conname = 'child_pc_fkey'`
		foreignKeyWant = `FOREIGN KEY (pc) REFERENCES parent(code)`
	)
	tests := []struct {
		name     string
		desired  string
		keyQuery string
		keyWant  string
	}{
		{
			name: "named unique constraint",
			desired: "CREATE TABLE parent (id INT PRIMARY KEY, code TEXT NOT NULL, " +
				"CONSTRAINT parent_code_uq UNIQUE (code));\n" + addedColumnForeignKeyChild,
			keyQuery: `SELECT pg_get_constraintdef(oid) FROM pg_constraint
				WHERE conrelid = 'public.parent'::regclass AND conname = 'parent_code_uq'`,
			keyWant: `UNIQUE (code)`,
		},
		{
			name: "unique index",
			desired: "CREATE TABLE parent (id INT PRIMARY KEY, code TEXT NOT NULL);\n" +
				"CREATE UNIQUE INDEX parent_code_ux ON parent (code);\n" + addedColumnForeignKeyChild,
			keyQuery: `SELECT indexdef FROM pg_indexes
				WHERE schemaname = 'public' AND tablename = 'parent' AND indexname = 'parent_code_ux'`,
			keyWant: `CREATE UNIQUE INDEX parent_code_ux ON public.parent USING btree (code)`,
		},
		{
			name: "moved primary key",
			desired: "CREATE TABLE parent (id INT NOT NULL, code TEXT NOT NULL, " +
				"CONSTRAINT parent_code_pkey PRIMARY KEY (code));\n" + addedColumnForeignKeyChild,
			keyQuery: `SELECT pg_get_constraintdef(oid) FROM pg_constraint
				WHERE conrelid = 'public.parent'::regclass AND conname = 'parent_code_pkey'`,
			keyWant: `PRIMARY KEY (code)`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			url := newAddedColumnForeignKeyDatabase(c, addedColumnForeignKeyInitial)

			applied := applySchemaFile(c, url, test.desired, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0,
				qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(catalogDefinition(c, url, test.keyQuery), qt.Equals, test.keyWant)
			c.Assert(catalogDefinition(c, url, foreignKeyQuery), qt.Equals, foreignKeyWant)
			again := applySchemaFile(c, url, test.desired, "--dry-run")
			c.Assert(again.ExitCode, qt.Equals, 0,
				qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
			c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
		})
	}
}

// newAddedColumnForeignKeyDatabase creates a database of the test's own
// holding the initial schema and returns its URL. The database is dropped when
// the test ends.
func newAddedColumnForeignKeyDatabase(c *qt.C, initial string) string {
	c.Helper()
	adminURL := dbtarget.URL(c, dbtarget.PostgreSQL)
	admin, err := sql.Open("pgx", postgresFamilyDriverURL(c, adminURL))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(admin.Close(), qt.IsNil) })
	name := fmt.Sprintf("ptah_add_col_fk_%d", time.Now().UnixNano())
	createE2EDatabase(c, c.Context(), admin, name)
	c.Cleanup(func() { dropE2EDatabase(c, context.Background(), admin, name) })
	url := replaceDatabaseName(c, adminURL, name)
	execPostgresFamilySQL(c, c.Context(), url, initial)
	return url
}

// catalogDefinition runs query against the database at dbURL and returns the
// single definition it selects.
func catalogDefinition(c *qt.C, dbURL, query string) string {
	c.Helper()
	db, err := sql.Open("pgx", postgresFamilyDriverURL(c, dbURL))
	c.Assert(err, qt.IsNil)
	defer db.Close()
	var definition string
	c.Assert(db.QueryRowContext(c.Context(), query).Scan(&definition), qt.IsNil)
	return definition
}
