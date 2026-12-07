package schemaprep_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/internal/schemaprep"
)

// childOn is a database that declares the table schema.table and the feature
// object child, whose identity names a parent table.
func childOn(c *qt.C, schema, table string, child schemaext.Object) *schemamodel.Database {
	c.Helper()
	return &schemamodel.Database{Tables: []schemamodel.Table{{Schema: schema, Name: table}}, FeatureObjects: must.Must(schemaext.NewObjects(child))}
}

// rowPolicy is a ClickHouse row policy whose identity is ref.
func rowPolicy(ref objectidentity.ID) schemaext.Object {
	return must.Must(chschema.DesiredRowPolicyObject(ref, chschema.DesiredRowPolicy{}))
}

// exclusion is a PostgreSQL exclusion constraint whose identity is ref.
func exclusion(ref objectidentity.ID) schemaext.Object {
	return schemaext.Object{Ref: ref, Value: &pgtable.DesiredExclusion{StructName: "T", Exclusion: pgtable.Exclusion{Elements: "s WITH =", UsingMethod: "gist"}}}
}

// connectionTo is dialect's identifier semantics for a connection whose
// default schema is schema, under which an unqualified name is built.
func connectionTo(dialect, schema string) identifier.Semantics {
	semantics := identifier.ForDialect(dialect)
	semantics.DefaultSchema = schema
	return semantics
}

// TestValidateFeatureParents_HappyPath accepts a child on t beside its table.
// On ClickHouse, which has no default schema, that holds whether the child's
// identity was built under the dialect's rules or under a connection's
// database, as a rollback captures it from a read. On PostgreSQL a child
// built under the connection's app pairs with app.t.
func TestValidateFeatureParents_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name    string
		dialect string
		schema  string
		child   schemaext.Object
	}{
		{name: "ClickHouse, built under the dialect's rules", dialect: "clickhouse",
			child: rowPolicy(chschema.RowPolicyRefWith(identifier.ForDialect("clickhouse"), "", "t", "p"))},
		{name: "ClickHouse, built under a connection's database", dialect: "clickhouse",
			child: rowPolicy(chschema.RowPolicyRefWith(connectionTo("clickhouse", "d1"), "", "t", "p"))},
		{name: "PostgreSQL, built under a connection's schema", dialect: "postgres", schema: "app",
			child: exclusion(pgtable.ExclusionRef("t", "p", connectionTo("postgres", "app")))},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := schemaprep.ValidateFeatureParents(childOn(c, test.schema, "t", test.child), test.dialect)

			c.Assert(err, qt.IsNil)
		})
	}
}

// TestValidateFeatureParents_FailurePath refuses a child whose table the
// database does not declare: on ClickHouse a policy on t beside only u,
// however its identity was built, and one whose schema the author wrote as d2
// beside the table t, which names none. On PostgreSQL a child built under the
// connection's app is refused beside public.t, the table an unqualified name
// means under the dialect's own default.
func TestValidateFeatureParents_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name    string
		dialect string
		schema  string
		table   string
		child   schemaext.Object
		want    string
	}{
		{name: "ClickHouse, no table t under the dialect's rules", dialect: "clickhouse", table: "u",
			child: rowPolicy(chschema.RowPolicyRefWith(identifier.ForDialect("clickhouse"), "", "t", "p")),
			want:  `.*feature object ptah.run/clickhouse/row-policy t\.p has no declared parent table`},
		{name: "ClickHouse, no table t under a connection's database", dialect: "clickhouse", table: "u",
			child: rowPolicy(chschema.RowPolicyRefWith(connectionTo("clickhouse", "d1"), "", "t", "p")),
			want:  `.*feature object ptah.run/clickhouse/row-policy d1\.t\.p has no declared parent table`},
		{name: "ClickHouse, a schema the author wrote", dialect: "clickhouse", table: "t",
			child: rowPolicy(chschema.RowPolicyRef("d2", "t", "p")),
			want:  `.*feature object ptah.run/clickhouse/row-policy d2\.t\.p has no declared parent table`},
		{name: "PostgreSQL, the dialect's default schema beside a connection's", dialect: "postgres", schema: "public", table: "t",
			child: exclusion(pgtable.ExclusionRef("t", "p", connectionTo("postgres", "app"))),
			want:  `.*feature object ptah.run/postgres/exclusion-constraint app\.t\.p has no declared parent table`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := schemaprep.ValidateFeatureParents(childOn(c, test.schema, test.table, test.child), test.dialect)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
			c.Assert(err, qt.ErrorMatches, test.want)
		})
	}
}
