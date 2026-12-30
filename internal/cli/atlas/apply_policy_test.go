package atlas_test

import (
	"os"
	"testing"

	qt "github.com/frankban/quicktest"
)

func applyPolicyFixture(c *qt.C, policy, sql string) {
	c.Helper()
	c.Assert(os.WriteFile("atlas.hcl", []byte("env \"ci\" {\n url=\"sqlite://target.db\"\n dev=\"sqlite://dev.db\"\n src=\"file://schema.sql\"\n migration {dir=\"file://migrations\"}\n"+policy+"\n}"), 0o600), qt.IsNil)
	c.Assert(os.Mkdir("migrations", 0o700), qt.IsNil)
	c.Assert(os.WriteFile("migrations/1.sql", []byte(sql), 0o600), qt.IsNil)
	hashPolicyDirectory(c)
	c.Assert(os.WriteFile("schema.sql", []byte("CREATE TABLE sample (id int);"), 0o600), qt.IsNil)
}

func hashPolicyDirectory(c *qt.C) {
	c.Helper()
	_, stderr, code := runScript(c, "migrate", "hash", "--dir", "file://migrations")
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
}

func verifyPolicySQL(c *qt.C, query, want string) {
	c.Helper()
	c.Assert(os.WriteFile("verify.script.hcl", []byte("script \"query\" \"verify\" {\n query {\n format=CSV\n sql=\""+query+"\"\n }\n}"), 0o600), qt.IsNil)
	stdout, stderr, code := runScript(c, "script", "query", "--url", "sqlite://target.db", "--file", "verify.script.hcl", "-q")
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
	c.Assert(stdout, qt.Equals, want+"\n")
}

func TestApplyCheckBlocksBeforeFirstStatement(t *testing.T) {
	for _, test := range []struct {
		name, kind, action, expr string
		extra                    []string
	}{
		{"versioned", "migrate", "deny", "length(self.planned_migration.files) > 0", nil},
		{"versioned preview", "migrate", "deny", `anytrue([for s in self.planned_migration.statements : regexmatch("(?i)CREATE TABLE", s)])`, []string{"--dry-run"}},
		{"declarative", "schema", "allow", "length(self.planned_migration.statements)==0", []string{"--auto-approve"}},
		{"schema preview", "schema", "deny", `getenv("DEPLOY_WINDOW")!="open"`, []string{"--dry-run"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			t.Chdir(t.TempDir())
			t.Setenv("DEPLOY_WINDOW", "closed")
			applyPolicyFixture(c, "check \""+test.kind+"_apply\" {\n "+test.action+" \"release\" {\n condition="+test.expr+"\n message=\"deployment closed\"\n }\n}", "CREATE TABLE sample (id int);")
			stdout, stderr, code := runScript(c, append([]string{test.kind, "apply", "--env", "ci"}, test.extra...)...)
			c.Assert(code, qt.Equals, 1, qt.Commentf("%s %s", stdout, stderr))
			c.Assert(stdout+stderr, qt.Contains, "release")
			c.Assert(stdout+stderr, qt.Contains, "deployment closed")
			verifyPolicySQL(c, "select count(*) from sqlite_master where name='sample'", "0")
		})
	}
}
func TestApplyCheckOnlyOnSelectedVerb(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	applyPolicyFixture(c, `check "migrate_apply" {
 deny "unreadable" {condition=self.unknown}
 }`, "CREATE TABLE sample (id int);")
	_, stderr, code := runScript(c, "migrate", "status", "--env", "ci")
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
	_, stderr, code = runScript(c, "migrate", "apply", "--env", "ci")
	c.Assert(code, qt.Equals, 1)
	c.Assert(stderr, qt.Contains, "unreadable")
}
func TestMigrationTransactionHooks(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	applyPolicyFixture(c, `hook "sql" "audit" {
 transaction {
 after_begin=["CREATE TABLE IF NOT EXISTS audit (event text)","INSERT INTO audit VALUES ('start')"]
 before_commit=["INSERT INTO audit VALUES ('end')"]
 }
 }`, "INSERT INTO audit VALUES ('body');")
	c.Assert(os.WriteFile("migrations/2.sql", []byte("-- atlas:txmode none\n\nINSERT INTO audit VALUES ('none');"), 0o600), qt.IsNil)
	hashPolicyDirectory(c)
	stdout, stderr, code := runScript(c, "migrate", "apply", "--env", "ci")
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s %s", stdout, stderr))
	verifyPolicySQL(c, "select group_concat(event) from audit", "\"start,body,end,none\"")
}
func TestFailedTransactionHookRollsBack(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	applyPolicyFixture(c, `hook "sql" {
 transaction {
 before_commit=["INSERT INTO missing VALUES (1)"]
 }
 }`, "CREATE TABLE sample(id int);")
	hashPolicyDirectory(c)
	stdout, stderr, code := runScript(c, "migrate", "apply", "--env", "ci")
	c.Assert(code, qt.Equals, 1, qt.Commentf("%s %s", stdout, stderr))
	c.Assert(stdout+stderr, qt.Contains, "before_commit")
	verifyPolicySQL(c, "select count(*) from sqlite_master where name='sample'", "0")
}
