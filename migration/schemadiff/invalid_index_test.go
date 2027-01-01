package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/schemadiff"
)

// invalidIndexDiff compares a table t, whose UNIQUE index over a is declared
// as ua, with a database that holds the index held on it.
func invalidIndexDiff(c *qt.C, dialect string, held catalog.Index) *difftypes.SchemaDiff {
	c.Helper()
	held.TableName, held.Columns, held.IsUnique = "t", []string{"a"}, true
	return must.Must(schemadiff.CompareWithDialect(c.Context(),
		&schemamodel.Database{
			Tables:  []schemamodel.Table{{StructName: "T", Name: "t"}},
			Fields:  []schemamodel.Field{{StructName: "T", Name: "a", Type: "INTEGER", Nullable: true}},
			Indexes: []schemamodel.Index{{StructName: "T", Name: "ua", Fields: []string{"a"}, Unique: true}},
		},
		&catalog.Database{
			Tables:  []catalog.Table{{Name: "t", Columns: []catalog.Column{{Name: "a", DataType: "integer", IsNullable: "YES"}}}},
			Indexes: []catalog.Index{held},
		},
		dialect, builtintest.Runtime(),
	))
}

// TestCompare_AnInvalidIndexIsReplaced compares a declared index with one the
// server holds under its name, or under another, and does not use. The
// definitions are equal, and the plan builds the index again: neither a
// synced result nor a rename would give the table the unique index it
// declares.
func TestCompare_AnInvalidIndexIsReplaced(t *testing.T) {
	for _, test := range []struct{ name, dialect, held string }{
		{name: "PostgreSQL", dialect: platform.Postgres, held: "ua"},
		{name: "YugabyteDB", dialect: platform.YugabyteDB, held: "ua"},
		{name: "under another name", dialect: platform.Postgres, held: "ub"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff := invalidIndexDiff(c, test.dialect, catalog.Index{Name: test.held, Invalid: true})

			c.Assert(diff.IndexesAdded, qt.HasLen, 1)
			c.Assert(diff.IndexesAdded[0].Index.Name, qt.Equals, "ua")
			c.Assert(diff.IndexesRemoved, qt.DeepEquals, []difftypes.IndexRef{{Name: test.held, TableName: "t"}})
			c.Assert(diff.IndexesRenamed, qt.HasLen, 0)
		})
	}
}

// TestCompare_AnInvalidIndexIsNamed holds the reason a report prints beside a
// rebuild of an index whose definition did not change, and that an index the
// server uses gives none and plans nothing.
func TestCompare_AnInvalidIndexIsNamed(t *testing.T) {
	t.Run("invalid", func(t *testing.T) {
		c := qt.New(t)

		diff := invalidIndexDiff(c, platform.Postgres, catalog.Index{Name: "ua", Invalid: true})

		c.Assert(diff.InvalidIndexesReplaced, qt.DeepEquals, []difftypes.IndexRef{{Name: "ua", TableName: "t"}})
	})
	t.Run("in use", func(t *testing.T) {
		c := qt.New(t)

		diff := invalidIndexDiff(c, platform.Postgres, catalog.Index{Name: "ua"})

		c.Assert(diff.InvalidIndexesReplaced, qt.HasLen, 0)
		c.Assert(diff.IndexesAdded, qt.HasLen, 0)
		c.Assert(diff.IndexesRemoved, qt.HasLen, 0)
	})
}
