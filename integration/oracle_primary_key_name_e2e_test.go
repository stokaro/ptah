//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// A declared primary key name over the columns the live key holds is a rename
// on Oracle. The statement leaves the key where it is, so a foreign key over
// it stays, and only a server says that: dropped and added back, the key
// answers ORA-02273 while the foreign key stands. A name is unique in the
// account, so a rename waits for the key or the constraint that gives the name
// up, and answers ORA-02264 before that.
func TestOraclePrimaryKeyNameE2E(t *testing.T) {
	keys := `SELECT table_name || ' ' || constraint_name FROM user_constraints ` +
		`WHERE constraint_type = 'P' AND generated = 'USER NAME' ORDER BY 1`
	tests := []struct {
		name     string
		held     []string
		declared string
		planned  []string
		keys     []string
	}{
		{
			name: "a key a foreign key references",
			held: []string{
				"CREATE TABLE t (id NUMBER(19), CONSTRAINT pk1 PRIMARY KEY (id))",
				"CREATE TABLE c (id NUMBER(19), CONSTRAINT c_fk FOREIGN KEY (id) REFERENCES t (id))",
			},
			declared: "CREATE TABLE t (id NUMBER(19), CONSTRAINT pk2 PRIMARY KEY (id));\n" +
				"CREATE TABLE c (id NUMBER(19), CONSTRAINT c_fk FOREIGN KEY (id) REFERENCES t (id));\n",
			planned: []string{"ALTER TABLE t RENAME CONSTRAINT PK1 TO pk2;"},
			keys:    []string{"T PK2"},
		},
		{
			name:     "a key over two columns",
			held:     []string{"CREATE TABLE t (a NUMBER(19), b NUMBER(19), CONSTRAINT pk1 PRIMARY KEY (a, b))"},
			declared: "CREATE TABLE t (a NUMBER(19), b NUMBER(19), CONSTRAINT pk2 PRIMARY KEY (a, b));\n",
			planned:  []string{"ALTER TABLE t RENAME CONSTRAINT PK1 TO pk2;"},
			keys:     []string{"T PK2"},
		},
		{
			name: "a name another key gives up",
			held: []string{
				"CREATE TABLE a (id NUMBER(19), CONSTRAINT k1 PRIMARY KEY (id))",
				"CREATE TABLE b (id NUMBER(19), CONSTRAINT k2 PRIMARY KEY (id))",
			},
			declared: "CREATE TABLE a (id NUMBER(19), CONSTRAINT k2 PRIMARY KEY (id));\n" +
				"CREATE TABLE b (id NUMBER(19), CONSTRAINT k3 PRIMARY KEY (id));\n",
			planned: []string{"ALTER TABLE b RENAME CONSTRAINT K2 TO k3;\nALTER TABLE a RENAME CONSTRAINT K1 TO k2;"},
			keys:    []string{"A K2", "B K3"},
		},
		{
			name: "a name a CHECK of another table gives up",
			held: []string{
				"CREATE TABLE a (id NUMBER(19), CONSTRAINT x CHECK (id > 0))",
				"CREATE TABLE t (id NUMBER(19), CONSTRAINT pk1 PRIMARY KEY (id))",
			},
			declared: "CREATE TABLE a (id NUMBER(19));\nCREATE TABLE t (id NUMBER(19), CONSTRAINT x PRIMARY KEY (id));\n",
			planned:  []string{"ALTER TABLE A DROP CONSTRAINT X;\nALTER TABLE t RENAME CONSTRAINT PK1 TO x;"},
			keys:     []string{"T X"},
		},
		{
			name:     "a declaration that leaves the key unnamed",
			held:     []string{"CREATE TABLE t (id NUMBER(19), CONSTRAINT pk1 PRIMARY KEY (id))"},
			declared: "CREATE TABLE t (id NUMBER(19) PRIMARY KEY);\n",
			planned:  []string{"Schema is synced"},
			keys:     []string{"T PK1"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, dbURL, conn := oracleCaseSensitiveAccount(c, c.Context())
			runAsAccount(c, c.Context(), conn, test.held)
			schema := writeDeclaredSchema(c, test.declared)
			apply := []string{"schema", "apply", "--db-url", dbURL, "--schema-file", schema, "--auto-approve"}

			applied := runPtahIn(c, apply...)

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			for _, statement := range test.planned {
				c.Assert(applied.Stdout, qt.Contains, statement)
			}
			c.Assert(accountNames(c, c.Context(), conn, keys), qt.DeepEquals, test.keys)
			again := runPtahIn(c, apply...)
			c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
			c.Assert(again.Stdout, qt.Contains, "Schema is synced")
		})
	}
}

// An inspected file names the key, so an account built from it holds the key
// under the name a later RENAME or DROP CONSTRAINT uses, and it writes no NOT
// NULL beside the key: Oracle keeps one written there as a CHECK of its own,
// which the source account does not hold.
func TestOracleInspectKeepsThePrimaryKeyNameE2E(t *testing.T) {
	c := qt.New(t)
	constraints := `SELECT constraint_name || ' ' || constraint_type FROM user_constraints WHERE table_name = 'T' ORDER BY 1`
	_, dbURL, conn := oracleCaseSensitiveAccount(c, c.Context())
	_, copyURL, copied := oracleCaseSensitiveAccount(c, c.Context())
	runAsAccount(c, c.Context(), conn, []string{"CREATE TABLE t (a NUMBER(19), b NUMBER(19), CONSTRAINT t_key PRIMARY KEY (a, b))"})

	inspected := runPtahIn(c, "schema", "inspect", "--db-url", dbURL, "--format", "sql")
	c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
	applied := runPtahIn(c, "schema", "apply", "--db-url", copyURL, "--auto-approve",
		"--schema-file", writeDeclaredSchema(c, inspected.Stdout))

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(accountNames(c, c.Context(), copied, constraints), qt.DeepEquals, []string{"T_KEY P"})
	c.Assert(accountNames(c, c.Context(), conn, constraints), qt.DeepEquals, []string{"T_KEY P"})
}
