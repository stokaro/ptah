//go:build integration

package providercli_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
)

// docfixShapedV1 and docfixShapedV2 declare app.events in two shapes and two
// capacities. The store cannot change a collection's shape in place, so the
// change between them replaces the collection.
const (
	docfixShapedV1 = "collection \"orders\" {\n  capacity = 1e3\n}\n\ncollection \"app\" \"events\" {\n  capacity = 10\n  shape = \"plain\"\n}\n"
	docfixShapedV2 = "collection \"orders\" {\n  capacity = 1e3\n}\n\ncollection \"app\" \"events\" {\n  capacity = 20\n  shape = \"capped\"\n}\n"
)

// shapes reads the store back: each collection as group.name=capacity/shape.
func (f docfixCLI) shapes(c *qt.C) []string {
	c.Helper()
	var held []string
	for _, stored := range f.store(c).Collections {
		held = append(held, strings.TrimPrefix(stored.Schema+"."+stored.Name, ".")+"="+strconv.FormatInt(stored.Capacity, 10)+"/"+stored.Shape)
	}
	slices.Sort(held)
	return held
}

// instance reads the instance of the stored collection of a group and a name.
func (f docfixCLI) instance(c *qt.C, group, name string) string {
	c.Helper()
	stored, found := f.store(c).Collections[group+"\x00"+name]
	c.Assert(found, qt.IsTrue)
	return stored.Instance
}

// docfixUnits reads a migration file of the docfix format back: each unit as
// its collection and its operation in compact JSON.
func docfixUnits(c *qt.C, path string) []string {
	c.Helper()
	data, err := os.ReadFile(path)
	c.Assert(err, qt.IsNil)
	var file struct {
		Units []struct {
			Schema    string          `json:"schema"`
			Name      string          `json:"name"`
			Operation json.RawMessage `json:"operation"`
		} `json:"units"`
	}
	c.Assert(json.Unmarshal(data, &file), qt.IsNil)
	units := make([]string, 0, len(file.Units))
	for _, unit := range file.Units {
		var operation bytes.Buffer
		c.Assert(json.Compact(&operation, unit.Operation), qt.IsNil)
		units = append(units, strings.TrimPrefix(unit.Schema+"."+unit.Name, ".")+" "+operation.String())
	}
	return units
}

// A change of a collection's shape is planned by the provider as a
// replacement: a drop of the collection the plan read, then a creation of the
// declared one, in that order. The host lets the change through because the
// provider plans its kind, applies both steps, and finds nothing to change
// after. The store holds the declared shape in a new instance. A plan labels
// the collection by its schema, or by its namespace path where the identity
// names no database, and never with an empty database.
func TestDocfixReplacement_HappyPath_SchemaApply(t *testing.T) {
	for _, shape := range docfixShapes {
		t.Run(shape.name, func(t *testing.T) {
			c := qt.New(t)
			f := newDocfixCLI(c, shape.environment...)
			f.apply(c, docfixShapedV1)
			replaced := f.instance(c, "app", "events")
			schema := f.write(c, "schema.hcl", docfixShapedV2)

			planned := f.success(c, "schema", "apply", "--db-url", f.address(""), "--schema-file", schema, "--tx-mode", "none", "--dry-run")
			c.Assert(planned, qt.Contains, "Native operation: example.com/docfix/collection\n"+
				"  "+shape.events+": a collection drop deletes its documents (destructive)\n"+
				"  Access unchanged: the engine has no privileges\n"+
				"Native operation: example.com/docfix/collection\n"+
				"  "+shape.events+": a collection create adds an empty collection (safe)\n")
			c.Assert(planned, qt.Not(qt.Contains), `database=""`)
			c.Assert(f.shapes(c), qt.DeepEquals, []string{"app.events=10/plain", "orders=1000/"})

			f.apply(c, docfixShapedV2)
			c.Assert(f.shapes(c), qt.DeepEquals, []string{"app.events=20/capped", "orders=1000/"})
			c.Assert(f.instance(c, "app", "events"), qt.Not(qt.Equals), replaced)
			synced := f.success(c, "schema", "apply", "--db-url", f.address(""), "--schema-file", schema, "--tx-mode", "none", "--dry-run")
			c.Assert(synced, qt.Contains, "Schema is synced, no changes to be made.")
		})
	}
}

// A generated migration writes the replacement as two units, the drop before
// the creation, and its rollback as the replacement back, which names what it
// cannot restore. Up replaces the collection, the declaration is then in
// sync, and down restores the shape and the capacity the collection had.
func TestDocfixReplacement_HappyPath_Migrations(t *testing.T) {
	for _, shape := range docfixShapes {
		t.Run(shape.name, func(t *testing.T) {
			c := qt.New(t)
			f := newDocfixCLI(c, shape.environment...)
			f.apply(c, docfixShapedV1)
			dir := filepath.Join(f.dir, "migrations")
			schema := f.write(c, "schema.hcl", docfixShapedV2)

			generated, generatedErr, code := f.run(c, "migrations", "generate", "--db-url", f.address(""), "--schema-file", schema, "--migrations-dir", dir, "--name", "reshape")
			c.Assert(code, qt.Equals, 0, qt.Commentf("stdout: %s\nstderr: %s", generated, generatedErr))
			c.Assert(generatedErr, qt.Contains, `Recovery limit: "the rollback replaces the collection again, empty: the documents the replacement deleted are not restored"`)
			files := migrationFiles(c, dir)
			c.Assert(files, qt.HasLen, 2)
			c.Assert(docfixUnits(c, filepath.Join(dir, files[1])), qt.DeepEquals, []string{
				`app.events {"op":"drop"}`, `app.events {"op":"create","capacity":20,"shape":"capped"}`})
			c.Assert(docfixUnits(c, filepath.Join(dir, files[0])), qt.DeepEquals, []string{
				`app.events {"op":"drop"}`, `app.events {"op":"create","capacity":10,"shape":"plain"}`})
			c.Assert(f.shapes(c), qt.DeepEquals, []string{"app.events=10/plain", "orders=1000/"})

			f.success(c, "migrations", "up", "--db-url", f.address(""), "--migrations-dir", dir, "--allow-destructive")
			c.Assert(f.shapes(c), qt.DeepEquals, []string{"app.events=20/capped", "orders=1000/"})
			synced := f.success(c, "schema", "apply", "--db-url", f.address(""), "--schema-file", schema, "--tx-mode", "none", "--dry-run")
			c.Assert(synced, qt.Contains, "Schema is synced, no changes to be made.")

			f.success(c, "migrations", "down", "--db-url", f.address(""), "--migrations-dir", dir, "--limit", "1", "--confirm")
			c.Assert(f.shapes(c), qt.DeepEquals, []string{"app.events=10/plain", "orders=1000/"})
			c.Assert(f.revisions(c), qt.HasLen, 0)
		})
	}
}

// A provider that orders a replacement's creation ahead of its drop is
// refused by name before anything runs: the creation would meet the
// collection it replaces. The store keeps the collection it held, and a
// generation writes no file.
func TestDocfixReplacement_FailurePath_CreationFirst(t *testing.T) {
	const refusal = `invalid schema diff: feature step example.com/docfix/collection/0/create creates .* before step ` +
		`example.com/docfix/collection/0/drop drops it; a replacement drops the object first`

	t.Run("schema apply", func(t *testing.T) {
		c := qt.New(t)
		f := newDocfixCLI(c, "FIXTURE_CREATE_FIRST=")
		f.apply(c, docfixShapedV1)
		replaced := f.instance(c, "app", "events")
		schema := f.write(c, "schema.hcl", docfixShapedV2)

		stdout, stderr, code := f.run(c, "schema", "apply", "--db-url", f.address(""), "--schema-file", schema, "--tx-mode", "none", "--auto-approve")

		c.Assert(code, qt.Equals, 2, qt.Commentf("stdout: %s\nstderr: %s", stdout, stderr))
		c.Assert(stderr, qt.Matches, `(?s).*`+refusal+`.*`)
		c.Assert(f.shapes(c), qt.DeepEquals, []string{"app.events=10/plain", "orders=1000/"})
		c.Assert(f.instance(c, "app", "events"), qt.Equals, replaced)
	})

	t.Run("migrations generate", func(t *testing.T) {
		c := qt.New(t)
		f := newDocfixCLI(c, "FIXTURE_CREATE_FIRST=")
		f.apply(c, docfixShapedV1)
		dir := filepath.Join(f.dir, "migrations")
		c.Assert(os.Mkdir(dir, 0o750), qt.IsNil)
		schema := f.write(c, "schema.hcl", docfixShapedV2)

		stdout, stderr, code := f.run(c, "migrations", "generate", "--db-url", f.address(""), "--schema-file", schema, "--migrations-dir", dir, "--name", "reshape")

		c.Assert(code, qt.Equals, 2, qt.Commentf("stdout: %s\nstderr: %s", stdout, stderr))
		c.Assert(stderr, qt.Matches, `(?s).*`+refusal+`.*`)
		c.Assert(migrationFiles(c, dir), qt.HasLen, 0)
		c.Assert(f.shapes(c), qt.DeepEquals, []string{"app.events=10/plain", "orders=1000/"})
	})
}
