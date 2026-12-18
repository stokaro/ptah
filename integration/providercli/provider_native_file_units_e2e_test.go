//go:build integration

package providercli_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// docfixResizeOrders declares the collections of docfixSchemaV1 with orders
// resized: a migration from docfixSchemaV1 holds one unit, a resize of a
// collection the planned store created.
const docfixResizeOrders = "collection \"orders\" {\n  capacity = 2000\n}\n\ncollection \"app\" \"events\" {\n  capacity = 10\n}\n"

// docfixMigrationFile generates a migration from docfixSchemaV1 to
// docfixResizeOrders against the store of f, and returns the directory and
// the body of its up file.
func docfixMigrationFile(c *qt.C, f docfixCLI) (dir, up string) {
	c.Helper()
	f.apply(c, docfixSchemaV1)
	dir = filepath.Join(f.dir, "migrations")
	schema := f.write(c, "schema.hcl", docfixResizeOrders)
	f.success(c, "migrations", "generate", "--db-url", f.address(""), "--schema-file", schema, "--migrations-dir", dir, "--name", "resize")
	files := migrationFiles(c, dir)
	c.Assert(files, qt.HasLen, 2)
	data, err := os.ReadFile(filepath.Join(dir, files[1]))
	c.Assert(err, qt.IsNil)
	return dir, string(data)
}

// TestDocfixMigrationFile_HappyPath_AnotherStore generates a migration from
// one store and applies it to another store at the same version. The store
// creates each collection as an instance of its own, and a plan for schema
// apply expects the instance it read; the provider lists render.file-units,
// so the file's units are rendered in the FILE form, which names a collection
// by its schema and name alone.
func TestDocfixMigrationFile_HappyPath_AnotherStore(t *testing.T) {
	c := qt.New(t)
	planned, other := newDocfixCLI(c), newDocfixCLI(c)
	other.apply(c, docfixSchemaV1)

	dir, up := docfixMigrationFile(c, planned)
	other.success(c, "migrations", "up", "--db-url", other.address(""), "--migrations-dir", dir, "--allow-destructive")

	c.Assert(up, qt.Not(qt.Contains), `"instance"`)
	c.Assert(other.collections(c), qt.DeepEquals, []string{"app.events=10", "orders=2000"})
	c.Assert(planned.collections(c), qt.DeepEquals, []string{"app.events=10", "orders=1000"})
}

// TestDocfixMigrationFile_HappyPath_WithoutFileUnits generates a migration
// with a provider that lists no render.file-units, as one of contract 26.8
// does; the fixture reads the variable that selects it by presence, so the
// empty value selects it too. The host renders the file's units in the ANY
// form, and the file carries the instance the plan read, so it applies to the
// store it was planned against.
func TestDocfixMigrationFile_HappyPath_WithoutFileUnits(t *testing.T) {
	c := qt.New(t)
	planned := newDocfixCLI(c, "FIXTURE_NO_FILE_UNITS=")

	dir, up := docfixMigrationFile(c, planned)
	planned.success(c, "migrations", "up", "--db-url", planned.address(""), "--migrations-dir", dir, "--allow-destructive")

	c.Assert(up, qt.Contains, `"instance"`)
	c.Assert(planned.collections(c), qt.DeepEquals, []string{"app.events=10", "orders=2000"})
}

// TestDocfixMigrationFile_FailurePath_WithoutFileUnits applies a migration
// generated in the ANY form to another store at the same version: the unit
// expects the instance of the planned store, so the provider refuses it, the
// run says why, and the store keeps what it held.
func TestDocfixMigrationFile_FailurePath_WithoutFileUnits(t *testing.T) {
	c := qt.New(t)
	planned, other := newDocfixCLI(c, "FIXTURE_NO_FILE_UNITS=1"), newDocfixCLI(c, "FIXTURE_NO_FILE_UNITS=1")
	other.apply(c, docfixSchemaV1)
	dir, _ := docfixMigrationFile(c, planned)

	_, stderr, code := other.run(c, "migrations", "up", "--db-url", other.address(""), "--migrations-dir", dir, "--allow-destructive")

	c.Assert(code, qt.Not(qt.Equals), 0)
	c.Assert(stderr, qt.Contains, "collection orders is not the instance the unit was planned against")
	c.Assert(other.collections(c), qt.DeepEquals, []string{"app.events=10", "orders=1000"})
}

// TestDocfixMigrationFile_FailurePath_NoFileForm generates a migration whose
// change the provider writes only against the instance it was planned for.
// The FILE render refuses the change by name, and the generation stops with
// the provider's reason and writes no file.
func TestDocfixMigrationFile_FailurePath_NoFileForm(t *testing.T) {
	c := qt.New(t)
	f := newDocfixCLI(c)
	dir := filepath.Join(f.dir, "migrations")
	schema := f.write(c, "schema.hcl", "collection \"pinned\" {\n  capacity = 5\n}\n")

	_, stderr, code := f.run(c, "migrations", "generate", "--db-url", f.address(""), "--schema-file", schema, "--migrations-dir", dir, "--name", "pin")

	c.Assert(code, qt.Equals, 2)
	c.Assert(stderr, qt.Contains, "unsupported feature: the change cannot be written into a migration file: the docfix provider refuses "+
		"the change of example.com/docfix/collection pinned: the store changes collection pinned only as the instance the plan read")
	_, err := os.ReadDir(dir)
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
}
