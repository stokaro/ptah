package lint_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

const objectPolicy = `rules:
  design/table:
    match: 'table.added && table.primary_key == null'
    message: missing primary key
    severity: error
  design/field:
    match: 'column.added && column.nullable && column.name == "name"'
    message: nullable name
  design/index:
    match: 'index.added && !index.unique'
    message: nonunique index
  design/foreign:
    match: '!foreign_key.indexed'
    message: missing supporting index
  design/changed:
    match: 'table.changed && !table.rls_enabled'
    message: changed table needs RLS
`

func TestObjectRulesInspectEachVersion(t *testing.T) {
	c := qt.New(t)
	t.Chdir(t.TempDir())
	dir := t.TempDir()
	writeLintTestFile(c, dir, "1.sql", "CREATE TABLE parent (id integer primary key); CREATE TABLE old (z int);")
	writeLintTestFile(c, dir, "2.sql", "CREATE TABLE child (k integer REFERENCES parent(id));")
	writeLintTestFile(c, dir, "3.sql", "ALTER TABLE child ADD COLUMN name text; CREATE INDEX child_fk ON child(k);")
	writeLintTestFile(c, dir, ".ptah-lint.yaml", objectPolicy)
	stdout, stderr, err := execute("--migrations-dir", dir, "--dir-format", "atlas", "--latest", "2", "--dev-url", "sqlite://dev.db", "--format", "json")
	c.Assert(err, qt.IsNotNil)
	for _, want := range []string{"child: missing primary key", "nullable name", "child_fk: nonunique index", "missing supporting index", "child: changed table needs RLS"} {
		c.Assert(stdout, qt.Contains, want, qt.Commentf("%s", stderr))
	}
	c.Assert(stdout, qt.Not(qt.Contains), "old: missing primary key")
}
func TestObjectRulesNeedDev(t *testing.T) {
	c := qt.New(t)
	dir := t.TempDir()
	writeLintTestFile(c, dir, "1.sql", "CREATE TABLE child (k text);")
	writeLintTestFile(c, dir, ".ptah-lint.yaml", objectPolicy)
	_, stderr, err := execute("--migrations-dir", dir, "--dir-format", "atlas")
	c.Assert(err, qt.IsNotNil)
	c.Assert(stderr, qt.Contains, "--dev-url")
}
