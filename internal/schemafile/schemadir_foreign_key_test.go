package schemafile_test

import (
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/internal/schemafile"
)

func TestLoadPath_ParentKeyInALaterFile(t *testing.T) {
	for _, tc := range []struct{ name, child, parent, columns string }{
		{"inline", "CREATE TABLE child (pid INT REFERENCES parent", "CREATE TABLE parent(id INTEGER PRIMARY KEY);", "(id)"},
		{"composite", "CREATE TABLE child (a INT, b INT, CONSTRAINT fk FOREIGN KEY (a,b) REFERENCES parent", "CREATE TABLE parent(x INT, y INT, PRIMARY KEY (y,x));", "(y,x)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			opts := schemafile.Options{SQL: builtintest.Runtime().SQL(), Dialect: "sqlite"}
			dir := writeSchemaDir(c, map[string]string{"01_child.sql": tc.child + ");\n", "02_parent.sql": tc.parent + "\n"})
			explicit := writeSchemaDir(c, map[string]string{"all.sql": tc.child + tc.columns + ");\n" + tc.parent + "\n"})
			want, err := schemafile.LoadPath(t.Context(), filepath.Join(explicit, "all.sql"), opts)
			c.Assert(err, qt.IsNil)
			got, err := schemafile.LoadPath(t.Context(), dir, opts)
			c.Assert(err, qt.IsNil)
			c.Assert(got.Fields, qt.DeepEquals, want.Fields)
			c.Assert(got.Constraints, qt.DeepEquals, want.Constraints)
			sources := []schemafile.Source{{Path: filepath.Join(dir, "01_child.sql")}, {Path: filepath.Join(dir, "02_parent.sql")}}
			got, err = schemafile.LoadSources(t.Context(), sources, opts)
			c.Assert(err, qt.IsNil)
			c.Assert(got.Fields, qt.DeepEquals, want.Fields)
			c.Assert(got.Constraints, qt.DeepEquals, want.Constraints)
			imported := writeSchemaDir(c, map[string]string{"root.sql": "-- atlas:import parent.sql\n" + tc.child + ");\n", "parent.sql": tc.parent + "\n"})
			got, err = schemafile.LoadPath(t.Context(), filepath.Join(imported, "root.sql"), opts)
			c.Assert(err, qt.IsNil)
			c.Assert(got.Fields, qt.DeepEquals, want.Fields)
			c.Assert(got.Constraints, qt.DeepEquals, want.Constraints)
		})
	}
}

func TestLoadPath_ParentKeyInALaterFile_FailurePath(t *testing.T) {
	for _, tc := range []struct{ name, parent, want string }{
		{"missing parent", "CREATE TABLE other(id INT PRIMARY KEY);", "cannot resolve the primary key of undeclared table parent"},
		{"missing key", "CREATE TABLE parent(id INT);", "primary key of parent has 0"},
		{"wrong width", "CREATE TABLE parent(x INT,y INT, PRIMARY KEY(x,y));", "primary key of parent has 2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			dir := writeSchemaDir(c, map[string]string{"01_child.sql": "CREATE TABLE child (pid INT, CONSTRAINT fk FOREIGN KEY(pid) REFERENCES parent);\n", "02_parent.sql": tc.parent + "\n"})
			_, err := schemafile.LoadPath(t.Context(), dir, schemafile.Options{SQL: builtintest.Runtime().SQL(), Dialect: "sqlite"})
			c.Assert(err, qt.ErrorMatches, "(?s).*foreign key fk.*"+tc.want+".*")
		})
	}
}
