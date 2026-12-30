package atlas_test

import (
	"os"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
)

const countriesDDL = "CREATE TABLE countries (id INTEGER PRIMARY KEY, code TEXT);\n"

func applyCountries(c *qt.C, source, body, policy string) (string, int) {
	c.Helper()
	c.Assert(os.WriteFile(source, []byte(body), 0o600), qt.IsNil)
	c.Assert(os.WriteFile("atlas.hcl", []byte("env \"ci\" {\n url=\"sqlite://target.db\"\n dev=\"sqlite://dev.db\"\n src=\"file://"+source+"\"\n data {\n"+policy+"\n }\n}"), 0o600), qt.IsNil)
	stdout, stderr, code := runScript(c, "schema", "apply", "--env", "ci", "--auto-approve")
	return stdout + stderr, code
}

func TestDeclaredDataModes(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	run := func(rows, policy string) {
		c.Helper()
		out, code := applyCountries(c, "schema.sql", countriesDDL+rows, policy)
		c.Assert(code, qt.Equals, 0, qt.Commentf("%s", out))
		c.Assert(strings.Contains(out, "is ignored"), qt.IsFalse)
	}
	run("INSERT INTO countries VALUES (1,'US'), (9,'GB');", "mode=INSERT")
	check := func(want string) {
		c.Helper()
		verifyPolicySQL(c, "SELECT group_concat(id || ':' || code, '|') FROM (SELECT * FROM countries ORDER BY id)", want)
	}
	check("1:US|9:GB")
	rows := "INSERT INTO countries (code,id) VALUES ('CA',1); INSERT INTO countries VALUES(2, 'IL');"
	run(rows, "mode=\"INSERT\"")
	check("1:US|2:IL|9:GB")
	run(rows, "mode=UPSERT")
	check("1:CA|2:IL|9:GB")
	run(rows, "mode=SYNC\nmax_rows=4\ninclude=[\"other\"]")
	check("1:CA|2:IL|9:GB")
	for _, policy := range []string{"mode=SYNC", "mode=SYNC\nmax_rows=2", "mode=SYNC\nmax_rows=1"} {
		out, code := applyCountries(c, "schema.sql", countriesDDL+rows, policy)
		c.Assert(code, qt.Equals, 1, qt.Commentf("%s", out))
		c.Assert(out, qt.Contains, "max_rows")
		check("1:CA|2:IL|9:GB")
	}
	run(rows, "mode=SYNC\nmax_rows=3\ninclude=[\"coun*\"]")
	check("1:CA|2:IL")
	run(rows, "mode=SYNC\nmax_rows=3")
	check("1:CA|2:IL")
}
func TestDeclaredDataHCL(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	body := `variable "country" {
 type=string
 default="US"
 }
 schema "main" {}
 table "countries" {
 schema=schema.main
 column "id" {type=integer}
 column "code" {
 type=text
 null=true
 }
 primary_key {columns=[column.id]}
 }
 data {
 table=table.countries
 rows=[{id=1,code=var.country},{id=2,code=null}]
 }`
	out, code := applyCountries(c, "schema.hcl", body, "mode=INSERT")
	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", out))
	verifyPolicySQL(c, "SELECT code FROM countries WHERE id=1", "US")
	verifyPolicySQL(c, "SELECT count(*) FROM countries WHERE code IS NULL", "1")
	out, code = applyCountries(c, "schema.hcl", strings.ReplaceAll(body, "primary_key {columns=[column.id]}", ""), "mode=INSERT")
	c.Assert(code, qt.Equals, 1)
	c.Assert(out, qt.Contains, "primary key")
}
func TestDeclaredDataRejectsNonliteralRows(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	for _, stmt := range []string{
		"INSERT INTO countries SELECT 1,'US';",
		"INSERT INTO countries VALUES (1,upper('us'));",
		"INSERT INTO countries VALUES (1,'US') ON CONFLICT DO NOTHING;",
		"INSERT INTO countries VALUES (1);",
	} {
		out, code := applyCountries(c, "schema.sql", countriesDDL+stmt, "mode=INSERT")
		c.Assert(code, qt.Equals, 1, qt.Commentf("%s", out))
		c.Assert(out, qt.Contains, "INSERT")
	}
	verifyPolicySQL(c, "select count(*) from sqlite_master where name='countries'", "0")
}
