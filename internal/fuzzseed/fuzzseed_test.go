package fuzzseed_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/fuzzseed"
)

const source = "package x\n\nvar a, b, c, d = `CREATE TABLE t (id int)`, \"create table\\tu\", \"CREATE TABLE t (id int)\", \"CREATE VIEW v\"\n"

func TestLiterals_HappyPath(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "x_test.go"), []byte(source), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "x.go"), []byte("package x\n\nvar e = `CREATE TABLE production`\n"), 0o600), qt.IsNil)

	got, err := fuzzseed.Literals(dir, "create", "TABLE")

	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.DeepEquals, []string{"CREATE TABLE t (id int)", "create table\tu"})
}

func TestLiterals_FailurePath(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "x_test.go"), []byte(source), 0o600), qt.IsNil)

	got, err := fuzzseed.Literals(dir, "create sequence")

	c.Assert(err, qt.ErrorMatches, `no test file in .* holds a string literal with \["create sequence"\]`)
	c.Assert(got, qt.IsNil)
}

func TestMustLiterals_ThinsOutManySeeds(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	var source strings.Builder
	source.WriteString("package x\n\nvar values = []string{\n")
	for i := range 1000 {
		fmt.Fprintf(&source, "\t%q,\n", fmt.Sprintf("CREATE TABLE t%04d (id int)", i))
	}
	source.WriteString("}\n")
	c.Assert(os.WriteFile(filepath.Join(dir, "x_test.go"), []byte(source.String()), 0o600), qt.IsNil)

	got := fuzzseed.MustLiterals(t, dir, "create table")

	c.Assert(got, qt.HasLen, 300)
	c.Assert(got[0], qt.Equals, "CREATE TABLE t0000 (id int)")
	c.Assert(got[299], qt.Equals, "CREATE TABLE t0996 (id int)")
}
