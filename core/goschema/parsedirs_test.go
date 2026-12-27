package goschema_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/goschema"
	"ptah.run/core/schemamodel"
)

func writeGoFile(c *qt.C, dir, name, content string) {
	c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600), qt.IsNil)
}

func TestParseDirsMergesMultipleRoots(t *testing.T) {
	c := qt.New(t)

	rootA := t.TempDir()
	rootB := t.TempDir()
	writeGoFile(c, rootA, "users.go", usersSource)
	writeGoFile(c, rootB, "orders.go", ordersSource)

	db, err := goschema.ParseDirs(noOwners, rootA, rootB)
	c.Assert(err, qt.IsNil)

	// Both roots contribute their table, finalized together.
	c.Assert(db.Tables, qt.HasLen, 2)
	c.Assert(db.Fields, qt.HasLen, 4)

	// orders (root B) references users (root A), so the shared dependency sort
	// orders users first across roots.
	c.Assert(tableIndex(db, "users") < tableIndex(db, "orders"), qt.IsTrue)
}

func TestParseDirsSingleRoot(t *testing.T) {
	c := qt.New(t)

	root := t.TempDir()
	writeGoFile(c, root, "users.go", usersSource)

	db, err := goschema.ParseDirs(noOwners, root)
	c.Assert(err, qt.IsNil)
	c.Assert(db.Tables, qt.HasLen, 1)
	c.Assert(tableIndex(db, "users") >= 0, qt.IsTrue)
	c.Assert(db.Fields, qt.HasLen, 2)
}

func TestParseDirsNoRootsReturnsEmpty(t *testing.T) {
	c := qt.New(t)

	db, err := goschema.ParseDirs(noOwners)
	c.Assert(err, qt.IsNil)
	c.Assert(db, qt.IsNotNil)
	c.Assert(db.Tables, qt.HasLen, 0)
}

func TestParseDirRawFeedsMerge(t *testing.T) {
	c := qt.New(t)

	rootA := t.TempDir()
	rootB := t.TempDir()
	writeGoFile(c, rootA, "users.go", usersSource)
	writeGoFile(c, rootB, "orders.go", ordersSource)

	// ParseDirRaw yields un-finalized sources suitable for Merge to combine and
	// finalize once, matching a single finalized ParseDirs over both roots.
	rawA, err := goschema.ParseDirRaw(noOwners, rootA)
	c.Assert(err, qt.IsNil)
	rawB, err := goschema.ParseDirRaw(noOwners, rootB)
	c.Assert(err, qt.IsNil)

	merged, err := schemamodel.Merge(rawA, rawB)
	c.Assert(err, qt.IsNil)
	c.Assert(merged.Tables, qt.HasLen, 2)
	c.Assert(tableIndex(merged, "users") < tableIndex(merged, "orders"), qt.IsTrue)
}

func TestParseDirs_KeepsFieldsOnNonTableHosts(t *testing.T) {
	c := qt.New(t)
	first, second := t.TempDir(), t.TempDir()
	const declarations = `package models

//ptah:schema:data table="%[1]s_rows" key="code" file="rows.yaml"
type Row struct {
	//ptah:schema:field name="code" type="TEXT"
	Code string
}

//ptah:schema:view name="%[1]s_view" body="SELECT 1 AS id"
type View struct {
	//ptah:schema:field name="id" type="INTEGER"
	ID int
}

//ptah:schema:matview name="%[1]s_report" body="SELECT 1 AS id"
//ptah:schema:index name="%[1]s_ix" fields="id"
type Report struct {
	//ptah:schema:field name="id" type="INTEGER"
	ID int
}
`
	writeGoFile(c, first, "models.go", fmt.Sprintf(declarations, "first"))
	writeGoFile(c, second, "models.go", fmt.Sprintf(declarations, "second"))

	db, err := goschema.ParseDirs(noOwners, first, second)
	c.Assert(err, qt.IsNil)
	c.Assert(db.Tables, qt.HasLen, 0)
	c.Assert(db.Fields, qt.HasLen, 6)
	c.Assert(db.ManagedData, qt.HasLen, 2)
	c.Assert(db.Views, qt.HasLen, 2)
	c.Assert(db.MaterializedViews, qt.HasLen, 2)
	fields := make(map[string]string, len(db.Fields))
	for _, field := range db.Fields {
		fields[field.StructName] = field.Name
	}
	c.Assert(fields, qt.HasLen, 6)
	for _, declaration := range db.ManagedData {
		c.Check(fields[declaration.StructName], qt.Equals, "code")
	}
	for _, view := range db.Views {
		c.Check(fields[view.StructName], qt.Equals, "id")
	}
	for _, view := range db.MaterializedViews {
		c.Check(fields[view.StructName], qt.Equals, "id")
	}
	c.Check(db.IndexOwners(), qt.ContentEquals, []string{"first_report", "second_report"})
}
