//go:build integration

package integration_test

import (
	"context"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// Oracle reads REFERENCES users in the schema of the session, the connected
// user's, whichever account the referencing table is of. Each row declares
// tables of the connected account, without a schema, and of another one, OTHER
// in the text, and reads back the table each key of OTHER references: the one
// the server reads in the same statement run by the same account. A name that
// only OTHER declares has no table there (ORA-00942), and the plan writes
// OTHER's.
func TestSchemaApplyReadsAnOracleReferenceInTheSessionE2E(t *testing.T) {
	const users = "CREATE TABLE users (id NUMBER(10) PRIMARY KEY)"
	const pair = "CREATE TABLE pair (a NUMBER(10), b NUMBER(10), CONSTRAINT pk_pair PRIMARY KEY (a, b))"
	tests := []struct {
		name     string
		held     []string
		declared string
		want     []string
	}{
		{
			name: "both accounts declare the table", held: []string{users},
			declared: users + ";\n" + "CREATE TABLE OTHER.users (id NUMBER(10) PRIMARY KEY);\n" +
				"CREATE TABLE OTHER.orders (id NUMBER(10) PRIMARY KEY, u NUMBER(10) CONSTRAINT fk_column REFERENCES users (id),\n" +
				"  v NUMBER(10), CONSTRAINT fk_table FOREIGN KEY (v) REFERENCES users (id));\n",
			want: []string{"FK_COLUMN SESSION.USERS", "FK_TABLE SESSION.USERS"},
		},
		{
			name: "the connected account alone declares it", held: []string{users},
			declared: users + ";\n" + "CREATE TABLE OTHER.orders (id NUMBER(10) PRIMARY KEY, u NUMBER(10) CONSTRAINT fk_column REFERENCES users (id),\n" +
				"  v NUMBER(10), CONSTRAINT fk_table FOREIGN KEY (v) REFERENCES users (id));\n",
			want: []string{"FK_COLUMN SESSION.USERS", "FK_TABLE SESSION.USERS"},
		},
		{
			name: "the other account alone declares it",
			declared: "CREATE TABLE OTHER.users (id NUMBER(10) PRIMARY KEY);\n" +
				"CREATE TABLE OTHER.orders (id NUMBER(10) PRIMARY KEY, u NUMBER(10) CONSTRAINT fk_column REFERENCES users (id),\n" +
				"  v NUMBER(10), CONSTRAINT fk_table FOREIGN KEY (v) REFERENCES users (id));\n",
			want: []string{"FK_COLUMN OTHER.USERS", "FK_TABLE OTHER.USERS"},
		},
		{
			name: "the other account's table names itself, and its name is one of the connected account", held: []string{users},
			declared: users + ";\n" + "CREATE TABLE OTHER.users (id NUMBER(10) PRIMARY KEY, boss NUMBER(10) CONSTRAINT fk_namesake REFERENCES users (id));\n" +
				"CREATE TABLE OTHER.node (id NUMBER(10) PRIMARY KEY, parent NUMBER(10) CONSTRAINT fk_self REFERENCES node (id));\n",
			want: []string{"FK_NAMESAKE SESSION.USERS", "FK_SELF OTHER.NODE"},
		},
		{
			name: "a key over two columns", held: []string{pair},
			declared: pair + ";\n" + "CREATE TABLE OTHER.pair (a NUMBER(10), b NUMBER(10), CONSTRAINT pk_other PRIMARY KEY (a, b));\n" +
				"CREATE TABLE OTHER.lines (id NUMBER(10) PRIMARY KEY, a NUMBER(10), b NUMBER(10),\n" +
				"  CONSTRAINT fk_pair FOREIGN KEY (a, b) REFERENCES pair (a, b), CONSTRAINT fk_named FOREIGN KEY (a, b) REFERENCES OTHER.pair (a, b));\n",
			want: []string{"FK_NAMED OTHER.PAIR", "FK_PAIR SESSION.PAIR"},
		},
		{
			name: "one plan creates both tables and the privilege the key needs",
			declared: users + ";\n" + "GRANT REFERENCES ON users TO OTHER;\nCREATE TABLE OTHER.users (id NUMBER(10) PRIMARY KEY);\n" +
				"CREATE TABLE OTHER.orders (id NUMBER(10) PRIMARY KEY, u NUMBER(10) CONSTRAINT fk_column REFERENCES users (id));\n",
			want: []string{"FK_COLUMN SESSION.USERS"},
		},
		{
			name: "one plan creates both tables and gives PUBLIC the privilege the key needs",
			declared: users + ";\n" + "GRANT REFERENCES ON users TO PUBLIC;\n" +
				"CREATE TABLE OTHER.orders (id NUMBER(10) PRIMARY KEY, u NUMBER(10) CONSTRAINT fk_column REFERENCES users (id));\n",
			want: []string{"FK_COLUMN SESSION.USERS"},
		},
		{
			name: "one plan gives PUBLIC the privilege a key of the connected account needs",
			declared: "CREATE TABLE OTHER.users (id NUMBER(10) PRIMARY KEY);\nGRANT REFERENCES ON OTHER.users TO PUBLIC;\n" +
				"CREATE TABLE orders (id NUMBER(10) PRIMARY KEY, u NUMBER(10) CONSTRAINT fk_column REFERENCES OTHER.users (id));\n",
			want: []string{"FK_COLUMN OTHER.USERS"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			accounts := newOracleAccountPair(c)
			accounts.hold(c, test.held...)

			applied := accounts.apply(c, test.declared)

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(accounts.keys(c), qt.DeepEquals, test.want)
		})
	}
}

// An account whose tables reference tables of both accounts is read back with a
// name for each: one of its own is written bare, and one of the other account
// with it. A document that puts the read in a schema block, as HCL does, names
// both, so it gives the same keys whichever account runs it.
func TestSchemaInspectNamesTheOracleTableAKeyReferencesE2E(t *testing.T) {
	c := qt.New(t)
	accounts := newOracleAccountPair(c)
	accounts.hold(c, "CREATE TABLE users (id NUMBER(10) PRIMARY KEY)")
	runAsAccount(c, accounts.ctx, accounts.admin, []string{
		"CREATE TABLE " + accounts.other + ".users (id NUMBER(10) PRIMARY KEY)",
		"CREATE TABLE " + accounts.other + ".orders (id NUMBER(10) PRIMARY KEY, u NUMBER(10) CONSTRAINT fk_far REFERENCES " +
			accounts.session + ".users (id), v NUMBER(10) CONSTRAINT fk_near REFERENCES " + accounts.other + ".users (id))",
	})
	inspect := func(format string) string {
		read := accounts.run(c, "schema", "inspect", "--db-url", accounts.otherURL, "--format", format)
		c.Assert(read.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", read.Stderr))
		return read.Stdout
	}

	c.Assert(inspect("sql"), qt.Contains, "FK_FAR FOREIGN KEY (U) REFERENCES "+accounts.session+".USERS (ID)")
	c.Assert(inspect("sql"), qt.Contains, "FK_NEAR FOREIGN KEY (V) REFERENCES USERS (ID)")

	document := c.TempDir() + "/read.hcl"
	c.Assert(os.WriteFile(document, []byte(inspect("hcl")), 0o600), qt.IsNil)
	again := accounts.run(c, "schema", "diff", "--from", accounts.otherURL, "--to", "file://"+document)
	c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", again.Stderr))
	c.Assert(again.Stdout, qt.Not(qt.Contains), "ALTER TABLE")
	rendered := accounts.run(c, "schema", "render", "--dialect", "oracle", "--schema-file", document)
	c.Assert(rendered.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", rendered.Stderr))
	c.Assert(rendered.Stdout, qt.Contains, "REFERENCES "+accounts.session+".USERS (ID)")
	c.Assert(rendered.Stdout, qt.Contains, "REFERENCES "+accounts.other+".USERS (ID)")
}

// oracleAccountPair is the account a run connects as, session, which can create
// and change tables of the second one, other.
type oracleAccountPair struct {
	ctx                  context.Context
	admin                *dbschema.DatabaseConnection
	session, other       string
	sessionURL, otherURL string
}

func newOracleAccountPair(c *qt.C) oracleAccountPair {
	c.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	c.Cleanup(cancel)
	admin, err := dbschema.ConnectToDatabase(ctx, dbtarget.URL(c, dbtarget.OracleAdmin))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(admin) })
	pair := oracleAccountPair{ctx: ctx, admin: admin}
	pair.session, pair.sessionURL = oracleScratchAccount(c, ctx, admin, "ref_s")
	pair.other, pair.otherURL = oracleScratchAccount(c, ctx, admin, "ref_o")
	runAsAccount(c, ctx, admin, []string{"GRANT CREATE ANY TABLE, ALTER ANY TABLE, CREATE ANY INDEX, GRANT ANY OBJECT PRIVILEGE TO " + pair.session})
	return pair
}

// hold creates the table each of statements declares in the session's account,
// with the privilege Oracle asks the owner of a referencing table for.
func (p oracleAccountPair) hold(c *qt.C, statements ...string) {
	c.Helper()
	for _, statement := range statements {
		declaration := strings.TrimPrefix(statement, "CREATE TABLE ")
		name, _, _ := strings.Cut(declaration, " ")
		runAsAccount(c, p.ctx, p.admin, []string{
			"CREATE TABLE " + p.session + "." + declaration,
			"GRANT REFERENCES ON " + p.session + "." + name + " TO " + p.other,
		})
	}
}

func (p oracleAccountPair) run(c *qt.C, arguments ...string) clirun.Result {
	c.Helper()
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
	return clirun.Run(c, clirun.Ptah, options, arguments...)
}

// apply applies declared as the session's account, OTHER standing for the other
// one.
func (p oracleAccountPair) apply(c *qt.C, declared string) clirun.Result {
	c.Helper()
	file := writeDeclaredSchema(c, strings.ReplaceAll(declared, "OTHER", p.other))
	return p.run(c, "schema", "apply", "--db-url", p.sessionURL, "--schema-file", file, "--auto-approve")
}

// keys is the foreign keys the two accounts own, each with the table it
// references, SESSION and OTHER standing for the accounts.
func (p oracleAccountPair) keys(c *qt.C) []string {
	c.Helper()
	keys := slices.Concat(accountKeys(c, p.ctx, p.admin, p.other), accountKeys(c, p.ctx, p.admin, p.session))
	for i := range keys {
		keys[i] = strings.NewReplacer(p.session, "SESSION", p.other, "OTHER").Replace(keys[i])
	}
	return keys
}
