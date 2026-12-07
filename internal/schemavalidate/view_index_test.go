package schemavalidate_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/schemavalidate"
)

// viewIndexSchema declares the table dbo.t, the view dbo.v with attributes,
// and the index v_a on the view.
func viewIndexSchema(attributes ...string) *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "t", Schema: "dbo"}},
		Fields: []schemamodel.Field{{StructName: "T", Name: "a", Type: "INTEGER", Primary: true}},
		Views:  []schemamodel.View{{Name: "dbo.v", Body: "SELECT a FROM dbo.t", Attributes: attributes}},
		Indexes: []schemamodel.Index{{
			Name: "v_a", TableName: "dbo.v", Fields: []string{"a"}, Unique: true, Type: "CLUSTERED",
		}},
	}
}

// TestCollect_IndexOnView_HappyPath accepts an index on a view SQL Server
// indexes, one created WITH SCHEMABINDING, whatever the case the attribute is
// written in. A view's columns come from its query, so only its existence is
// checked.
func TestCollect_IndexOnView_HappyPath(t *testing.T) {
	for _, attributes := range [][]string{{"SCHEMABINDING"}, {"VIEW_METADATA", "schemabinding"}} {
		t.Run(attributes[0], func(t *testing.T) {
			c := qt.New(t)

			problems, err := schemavalidate.Collect(c.Context(), must.Must(builtin.New()), viewIndexSchema(attributes...), "sqlserver")

			c.Assert(err, qt.IsNil)
			c.Assert(messages(problems), qt.HasLen, 0)
		})
	}
}

// TestCollect_IndexOnView_FailurePath reports an index on a view its server
// does not index as naming no table: on SQL Server a view created without
// SCHEMABINDING, Msg 1939 on SQL Server 2025 (17.0.5065.9), and on PostgreSQL
// any view, which the server answers "cannot create index on relation".
func TestCollect_IndexOnView_FailurePath(t *testing.T) {
	rows := []struct {
		name       string
		dialect    string
		attributes []string
	}{
		{name: "SQL Server, no SCHEMABINDING", dialect: "sqlserver"},
		{name: "SQL Server, VIEW_METADATA alone", dialect: "sqlserver", attributes: []string{"VIEW_METADATA"}},
		{name: "PostgreSQL", dialect: "postgres", attributes: []string{"SCHEMABINDING"}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			problems, err := schemavalidate.Collect(c.Context(), must.Must(builtin.New()), viewIndexSchema(row.attributes...), row.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(problems, qt.HasLen, 1)
			c.Assert(problems[0].Message, qt.Contains, `names table "dbo.v", which no declaration defines`)
		})
	}
}
