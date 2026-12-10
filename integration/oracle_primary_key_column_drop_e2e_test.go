//go:build integration

package integration_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
)

// oracleKeyColumnDropCases are a table held by the account and a declaration of it
// that drops a column its primary key lists, under a name the author chose and under
// one Oracle made up. Oracle refuses `DROP COLUMN` on a column of a key over two
// columns with ORA-12991, and drops a key with its only column, so a `DROP CONSTRAINT`
// after that drop answers ORA-02443. keys and nullability are what the account holds
// after the apply.
var oracleKeyColumnDropCases = []struct {
	name     string
	held     []string
	declared string
	// planned is matched against the plan, with (?s) so one pattern can pin the
	// order of the statements.
	planned     string
	keys        []string
	nullability []string
}{
	{
		name:        "a named key over two columns narrowed to the one the table keeps",
		held:        []string{`CREATE TABLE t (id NUMBER(10) NOT NULL, created DATE NOT NULL, CONSTRAINT t_pk PRIMARY KEY (id, created))`},
		declared:    "CREATE TABLE t (id NUMBER(10) NOT NULL, CONSTRAINT t_pk PRIMARY KEY (id));\n",
		planned:     `(?s)DROP CONSTRAINT T_PK;.*DROP COLUMN CREATED;.*ADD CONSTRAINT t_pk PRIMARY KEY \(id\)`,
		keys:        []string{"T P T_PK ID"},
		nullability: []string{"T.ID N"},
	},
	{
		name:        "a named key moved off the column the plan drops",
		held:        []string{`CREATE TABLE t (id NUMBER(10) NOT NULL, code NUMBER(10) NOT NULL, CONSTRAINT t_pk PRIMARY KEY (id))`},
		declared:    "CREATE TABLE t (code NUMBER(10) NOT NULL, CONSTRAINT t_pk PRIMARY KEY (code));\n",
		planned:     `(?s)DROP CONSTRAINT T_PK;.*DROP COLUMN ID;.*ADD CONSTRAINT t_pk PRIMARY KEY \(code\)`,
		keys:        []string{"T P T_PK CODE"},
		nullability: []string{"T.CODE N"},
	},
	{
		name:        "a named key dropped with its only column",
		held:        []string{`CREATE TABLE t (id NUMBER(10) NOT NULL, code NUMBER(10), CONSTRAINT t_pk PRIMARY KEY (id))`},
		declared:    "CREATE TABLE t (code NUMBER(10));\n",
		planned:     `(?s)DROP CONSTRAINT T_PK;.*DROP COLUMN ID;`,
		keys:        make([]string, 0),
		nullability: []string{"T.CODE Y"},
	},
	{
		name:        "a named key over two columns dropped with one of them",
		held:        []string{`CREATE TABLE t (id NUMBER(10) NOT NULL, created DATE NOT NULL, note NUMBER(10), CONSTRAINT t_pk PRIMARY KEY (id, created))`},
		declared:    "CREATE TABLE t (id NUMBER(10) NOT NULL, note NUMBER(10));\n",
		planned:     `(?s)DROP CONSTRAINT T_PK;.*DROP COLUMN CREATED;`,
		keys:        make([]string, 0),
		nullability: []string{"T.ID N", "T.NOTE Y"},
	},
	{
		name:        "a key Oracle named over two columns narrowed to the one the table keeps",
		held:        []string{`CREATE TABLE t (id NUMBER(10) NOT NULL, created DATE NOT NULL, PRIMARY KEY (id, created))`},
		declared:    "CREATE TABLE t (id NUMBER(10) NOT NULL, PRIMARY KEY (id));\n",
		planned:     `(?s)DROP PRIMARY KEY;.*DROP COLUMN CREATED;.*ADD CONSTRAINT t_pkey PRIMARY KEY \(id\)`,
		keys:        []string{"T P T_PKEY ID"},
		nullability: []string{"T.ID N"},
	},
	{
		name:        "a key Oracle named moved off the column the plan drops",
		held:        []string{`CREATE TABLE t (id NUMBER(10) NOT NULL, code NUMBER(10) NOT NULL, PRIMARY KEY (id))`},
		declared:    "CREATE TABLE t (code NUMBER(10) NOT NULL, PRIMARY KEY (code));\n",
		planned:     `(?s)DROP PRIMARY KEY;.*DROP COLUMN ID;.*ADD CONSTRAINT t_pkey PRIMARY KEY \(code\)`,
		keys:        []string{"T P T_PKEY CODE"},
		nullability: []string{"T.CODE N"},
	},
	{
		name:        "a key Oracle named dropped with its only column",
		held:        []string{`CREATE TABLE t (id NUMBER(10) NOT NULL, code NUMBER(10), PRIMARY KEY (id))`},
		declared:    "CREATE TABLE t (code NUMBER(10));\n",
		planned:     `(?s)DROP PRIMARY KEY;.*DROP COLUMN ID;`,
		keys:        make([]string, 0),
		nullability: []string{"T.CODE Y"},
	},
	{
		name:        "a key Oracle named over two columns dropped with one of them",
		held:        []string{`CREATE TABLE t (id NUMBER(10) NOT NULL, created DATE NOT NULL, note NUMBER(10), PRIMARY KEY (id, created))`},
		declared:    "CREATE TABLE t (id NUMBER(10) NOT NULL, note NUMBER(10));\n",
		planned:     `(?s)DROP PRIMARY KEY;.*DROP COLUMN CREATED;`,
		keys:        make([]string, 0),
		nullability: []string{"T.ID N", "T.NOTE Y"},
	},
}

// TestOraclePrimaryKeyColumnDropE2E_KeyLeavesBeforeItsColumn applies each declaration
// with the built binary and reads the keys and columns back from the catalog. The
// second plan is empty, so one apply reaches the declared state.
func TestOraclePrimaryKeyColumnDropE2E_KeyLeavesBeforeItsColumn(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	binary := filepath.Join(c.TempDir(), "ptah")
	buildPtah(c, ctx, e2eRepoRoot(t), binary)

	for _, test := range oracleKeyColumnDropCases {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, dbURL, conn := oracleCaseSensitiveAccount(c, ctx)
			runAsAccount(c, ctx, conn, test.held)
			schemaPath := writeDeclaredSchema(c, test.declared)

			stdout, stderr, err := runCLIProcess(ctx, c.TempDir(), binary,
				"schema", "apply", "--db-url", dbURL, "--schema-file", schemaPath, "--auto-approve")

			c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
			c.Assert(stdout, qt.Matches, "(?s).*"+test.planned+".*")
			c.Assert(accountNames(c, ctx, conn, oracleKeyColumnsQuery), qt.DeepEquals, test.keys)
			c.Assert(accountNames(c, ctx, conn, oracleNullabilityQuery), qt.DeepEquals, test.nullability)

			again, againStderr, err := runCLIProcess(ctx, c.TempDir(), binary,
				"schema", "apply", "--db-url", dbURL, "--schema-file", schemaPath, "--dry-run")

			c.Assert(err, qt.IsNil, qt.Commentf("stdout:\n%s\nstderr:\n%s", again, againStderr))
			c.Assert(again, qt.Contains, "Schema is synced")
		})
	}
}
