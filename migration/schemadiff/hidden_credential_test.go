package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// ClickHouse returns [HIDDEN] in place of a password in the query of a view. The
// comparison takes the declared password for it, so a view that did not change is
// no change, a materialized view is not dropped, and any other difference of the
// query is one.
func TestCompareHiddenCredentials(t *testing.T) {
	const held = "SELECT id FROM postgresql('h:5432', 'db', 't', 'u', '[HIDDEN]') WHERE id > 1"
	tests := []struct {
		name, declared string
		want           int
	}{
		{name: "the same query", declared: "SELECT id FROM postgresql('h:5432', 'db', 't', 'u', 'S3cret') WHERE id > 1"},
		{name: "another condition", declared: "SELECT id FROM postgresql('h:5432', 'db', 't', 'u', 'S3cret') WHERE id > 2", want: 1},
		{name: "another user", declared: "SELECT id FROM postgresql('h:5432', 'db', 't', 'v', 'S3cret') WHERE id > 1", want: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired := &schemamodel.Database{
				Views:             []schemamodel.View{{Name: "v", Body: test.declared}},
				MaterializedViews: []schemamodel.MaterializedView{{Name: "mv", Body: test.declared}},
			}
			current := &catalog.Database{
				Views:    []catalog.View{{Name: "v", Body: held}},
				MatViews: []catalog.MaterializedView{{Name: "mv", Body: held}},
			}

			diff, err := schemadiff.CompareWithDialect(c.Context(), desired, current, "clickhouse", must.Must(builtin.New()))

			c.Assert(err, qt.IsNil)
			c.Assert(diff.ViewsModified, qt.HasLen, test.want)
			c.Assert(diff.MaterializedViewsModified, qt.HasLen, test.want)
			c.Assert(current.Views[0].Body, qt.Equals, held)
		})
	}
}
