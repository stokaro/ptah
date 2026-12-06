//go:build integration

package integration_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
)

// A primary key makes its columns NOT NULL on Oracle by itself, and a NOT NULL
// a key column states is a check of its own beside the key. Ptah leaves a key
// column's NOT NULL to the key, in a CREATE TABLE and in a plan that makes a
// nullable column the key or adds a table-level key over nullable columns, so
// a table holds what one created by hand with `id NUMBER PRIMARY KEY` holds
// (stokaro/ptah#7053, stokaro/ptah#7087). These tests drive the
// built binary and read the constraints back from the catalog, since only the
// server says which constraints a statement made.

// oracleConstraintTypesQuery lists each constraint on the account's tables as
// its table and its type: P for a primary key, C for a check, which is what a
// stated NOT NULL is.
const oracleConstraintTypesQuery = `SELECT table_name || ' ' || constraint_type FROM user_constraints ` +
	`WHERE table_name NOT LIKE 'PTAH%' AND table_name NOT LIKE 'ptah%' AND table_name NOT LIKE 'SCHEMA_MIGRATIONS%' ` +
	`AND table_name NOT LIKE 'schema_migrations%' ORDER BY 1`

// oracleKeyNotNullCases are a table the account holds, a declaration that gives
// it a key, and the constraints and nullability the account holds after the
// apply.
var oracleKeyNotNullCases = []struct {
	name        string
	held        []string
	declared    string
	constraints []string
	nullability []string
}{
	{
		name:        "a table created with a key column",
		held:        make([]string, 0),
		declared:    "CREATE TABLE t (id NUMBER(10) PRIMARY KEY, n NUMBER(10));\n",
		constraints: []string{"T P"},
		nullability: []string{"T.ID N", "T.N Y"},
	},
	{
		name:        "a table created with a key column that also states NOT NULL",
		held:        make([]string, 0),
		declared:    "CREATE TABLE t (id NUMBER(10) NOT NULL PRIMARY KEY, n NUMBER(10));\n",
		constraints: []string{"T P"},
		nullability: []string{"T.ID N", "T.N Y"},
	},
	{
		name:        "a table created with a NOT NULL column beside the key",
		held:        make([]string, 0),
		declared:    "CREATE TABLE t (id NUMBER(10) PRIMARY KEY, n NUMBER(10) NOT NULL);\n",
		constraints: []string{"T C", "T P"},
		nullability: []string{"T.ID N", "T.N N"},
	},
	{
		name:        "an existing nullable column becomes the key",
		held:        []string{`CREATE TABLE t (id NUMBER(10), n NUMBER(10))`},
		declared:    "CREATE TABLE t (id NUMBER(10) PRIMARY KEY, n NUMBER(10));\n",
		constraints: []string{"T P"},
		nullability: []string{"T.ID N", "T.N Y"},
	},
	{
		name:        "a table created with a table-level key",
		held:        make([]string, 0),
		declared:    "CREATE TABLE t (a NUMBER(10), b NUMBER(10), CONSTRAINT t_pk PRIMARY KEY (a, b));\n",
		constraints: []string{"T P"},
		nullability: []string{"T.A N", "T.B N"},
	},
	{
		name:        "existing nullable columns become a table-level key",
		held:        []string{`CREATE TABLE t (a NUMBER(10), b NUMBER(10))`},
		declared:    "CREATE TABLE t (a NUMBER(10), b NUMBER(10), CONSTRAINT t_pk PRIMARY KEY (a, b));\n",
		constraints: []string{"T P"},
		nullability: []string{"T.A N", "T.B N"},
	},
	{
		name:        "existing nullable columns become a table-level key and one is declared NOT NULL",
		held:        []string{`CREATE TABLE t (a NUMBER(10), b NUMBER(10))`},
		declared:    "CREATE TABLE t (a NUMBER(10) NOT NULL, b NUMBER(10), CONSTRAINT t_pk PRIMARY KEY (a, b));\n",
		constraints: []string{"T C", "T P"},
		nullability: []string{"T.A N", "T.B N"},
	},
}

// TestOracleKeyNotNullE2E_TheKeyHoldsTheNotNull applies each declaration, reads
// the constraints and the nullability back, and plans again: the second plan is
// empty, so the comparison reads a key column whose NOT NULL is the key's as
// the declaration.
func TestOracleKeyNotNullE2E_TheKeyHoldsTheNotNull(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	binary := filepath.Join(c.TempDir(), "ptah")
	buildPtah(c, ctx, e2eRepoRoot(t), binary)

	for _, test := range oracleKeyNotNullCases {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, dbURL, conn := oracleCaseSensitiveAccount(c, ctx)
			runAsAccount(c, ctx, conn, test.held)
			schemaPath := writeDeclaredSchema(c, test.declared)

			stdout, stderr, err := runCLIProcess(ctx, c.TempDir(), binary,
				"schema", "apply", "--db-url", dbURL, "--schema-file", schemaPath, "--auto-approve")

			c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
			c.Assert(accountNames(c, ctx, conn, oracleConstraintTypesQuery), qt.DeepEquals, test.constraints)
			c.Assert(accountNames(c, ctx, conn, oracleNullabilityQuery), qt.DeepEquals, test.nullability)

			again, againStderr, err := runCLIProcess(ctx, c.TempDir(), binary,
				"schema", "apply", "--db-url", dbURL, "--schema-file", schemaPath, "--dry-run")

			c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", again, againStderr))
			c.Assert(again, qt.Contains, "Schema is synced")
		})
	}
}
