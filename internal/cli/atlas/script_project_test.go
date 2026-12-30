package atlas_test

import (
	"os"
	"testing"

	qt "github.com/frankban/quicktest"
)

func TestScriptProjectReport(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	c.Assert(os.Mkdir("scripts", 0o700), qt.IsNil)
	c.Assert(os.WriteFile("ci.hcl", []byte(`env "ci" {
 url = "sqlite://app.db"
 script { src = "file://scripts" }
 }`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("scripts/query.script.hcl", []byte(`variable "id" { type = int }
 script "query" "vip" {
 query {
  sql = "select ? + 1"
  format = CSV
  args = [var.id]
 }
 }`), 0o600), qt.IsNil)
	stdout, stderr, code := runScript(c, "script", "query", "--env", "ci", "--config", "file://ci.hcl", "--var", "id=6", "--run", "^vip$", "-q", "--format", "{{ json . }}")
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", stderr))
	c.Assert(stdout, qt.Contains, `"Name":"vip"`)
	c.Assert(stdout, qt.Contains, `"Out":"7`)
}

func TestScriptTestsFromProject(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	c.Assert(os.WriteFile("atlas.hcl", []byte(`env "ci" {
 dev="sqlite://dev.db"
 test {
  script { src = ["data.test.hcl"] }
 }
 }`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("data.script.hcl", []byte(`variable "id" { type = int }
 script "query" "items" {
 query {
  sql = "select count(*) from items where id=?"
  args = [var.id]
  format = CSV
 }
 }
 script "exec" "verify" {
 assert "empty" {
 sql="select count(*)=0 from items"
 error_message = "expected no rows"
 }
 }`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("data.test.hcl", []byte(`test "script" "items" {
 exec { sql = "create table items(id int)" }
 exec { sql = "insert into items values (1)" }
 script "query" {
 file="data.script.hcl"
 run="^items$"
 vars={id=1}
 output="1"
 }
 script "exec" {
 file="data.script.hcl"
 vars={id=1}
 run="verify"
 error="expected no rows"
 }
 }`), 0o600), qt.IsNil)
	stdout, stderr, code := runScript(c, "script", "test", "--env", "ci", "--run", "items")
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s %s", stdout, stderr))
	c.Assert(stdout, qt.Contains, `PASS  case "items"`)
}

func TestSchemaTestProjectFiles(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	c.Assert(os.WriteFile("atlas.hcl", []byte(`test {
 schema { src = ["wrong.test.hcl"] }
 }
 env "ci" {
 src="file://schema.sql"
 dev="sqlite://dev.db"
 test {
 schema {
 src = ["a.test.hcl","b.test.hcl"]
 vars = { x=7, y=8 }
 }
 }
 }`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("schema.sql", []byte("create table items(id int);"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("a.test.hcl", []byte(`variable "x" { type = number }
 test "schema" "first" {
 exec {
 sql = "select ${var.x}"
 output = "7"
 }
 }`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("b.test.hcl", []byte(`variable "y" { type = number }
 test "schema" "second" {
 exec {
 sql = "select ${var.y}"
 output = "9"
 }
 }`), 0o600), qt.IsNil)
	stdout, stderr, code := runScript(c, "schema", "test", "--env", "ci", "--var", "y=9")
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s %s", stdout, stderr))
	c.Assert(stdout, qt.Contains, `PASS  case "first"`)
	c.Assert(stdout, qt.Contains, `PASS  case "second"`)
}

func TestScriptMissingFailure(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	c.Assert(os.WriteFile("data.script.hcl", []byte(`script "query" "count" {
 query { sql="select 1" }
 }`), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("data.test.hcl", []byte(`test "script" "mustfail" {
 script "query" {
 file="data.script.hcl"
 error=".*"
 }
 }`), 0o600), qt.IsNil)
	stdout, stderr, code := runScript(c, "script", "test", "--dev-url", "sqlite://dev.db", "data.test.hcl")
	c.Assert(code, qt.Equals, 1, qt.Commentf("%s %s", stdout, stderr))
	c.Assert(stdout+stderr, qt.Contains, "script succeeded")
}
