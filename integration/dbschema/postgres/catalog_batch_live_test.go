//go:build integration

package postgres_test

import (
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/dbschema"
	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/dialect/postgres/pgtableprobe"
	"ptah.run/internal/dbexprprobe"
)

func TestPostgresSchemaBatchLive(t *testing.T) {
	c := qt.New(t)
	ctx := c.Context()
	a := prepareRoutineGrantFixture(c, ctx)
	b := prepareRoutineGrantFixture(c, ctx)
	for i, f := range []routineGrantFixture{b, a} {
		f.exec(c, ctx,
			fmt.Sprintf("CREATE TYPE %s.tier AS ENUM ('tier_%d')", f.schema, i),
			fmt.Sprintf("CREATE TABLE %s.t (id int GENERATED ALWAYS AS IDENTITY (START WITH %d), x%d int CHECK (x%d>0))", f.schema, i+5, i, i),
			fmt.Sprintf("CREATE VIEW %s.v AS SELECT * FROM %s.t", f.schema, f.schema))
	}
	got, err := dbschema.ReadSchemaWithSchemasContext(ctx, a.conn, []string{b.schema, a.schema})
	c.Assert(err, qt.IsNil)
	c.Assert(got.Tables, qt.HasLen, 2)
	c.Assert(got.Enums, qt.HasLen, 2)
	for i, table := range got.Tables {
		c.Assert(table.Columns, qt.HasLen, 2)
		c.Assert(table.Columns[1].Name, qt.Equals, fmt.Sprintf("x%d", i))
		c.Assert(got.Enums[i].Schema, qt.Equals, table.Schema)
		c.Assert(got.Enums[i].Values, qt.DeepEquals, []string{fmt.Sprintf("tier_%d", i)})
	}
}

func TestPostgresProbeBatchLive(t *testing.T) {
	c := qt.New(t)
	f := prepareRoutineGrantFixture(c, c.Context())
	var probes []dbexprprobe.CheckExpressionProbe
	for i := range 5 {
		probes = append(probes, dbexprprobe.CheckExpressionProbe{Table: "t", Key: fmt.Sprint(i), Expression: fmt.Sprintf("x > %d", i), Columns: []dbexprprobe.CheckProbeColumn{{Name: "x", Type: "integer"}}})
	}
	got, err := dbexprprobe.ResolveCheckExpressions(c.Context(), f.conn, probes)
	c.Assert(err, qt.IsNil)
	for i := range 5 {
		c.Assert(got[fmt.Sprint(i)].Expression, qt.Equals, fmt.Sprintf("(x > %d)", i))
	}
	probes[1].Expression = "missing > 0"
	got, err = dbexprprobe.ResolveCheckExpressions(c.Context(), f.conn, probes)
	c.Assert(err, qt.IsNil)
	c.Assert(got["1"].Resolved, qt.IsFalse)
	c.Assert(got["4"].Expression, qt.Equals, "(x > 4)")
	columns, refused, err := dbexprprobe.ResolveColumnSpellings(c.Context(), f.conn, []dbexprprobe.ColumnSpellingProbe{
		{Table: "pg_temp.a", Statement: "CREATE TABLE pg_temp.a(a int)", Columns: []dbexprprobe.ColumnSpellingColumn{{Name: "a", Key: "one"}}},
		{Table: "pg_temp.b", Statement: "CREATE TABLE pg_temp.b(a text)", Columns: []dbexprprobe.ColumnSpellingColumn{{Name: "a", Key: "two"}}},
	})
	c.Assert(err, qt.IsNil)
	c.Assert(refused, qt.HasLen, 0)
	c.Assert(columns["one"].Type, qt.Equals, "integer")
	c.Assert(columns["two"].Type, qt.Equals, "text")
}

func TestPostgresPartitionBatchLive(t *testing.T) {
	c := qt.New(t)
	f := prepareRoutineGrantFixture(c, c.Context())
	f.exec(c, c.Context(), "CREATE TABLE "+f.schema+".events (n integer) PARTITION BY LIST(n)")
	r := schemaext.FacetNormalizationRequest{Target: "postgres", Session: f.conn}
	for i, bound := range []string{"FOR VALUES IN ('bad')", "FOR VALUES IN ('1')", "FOR VALUES IN ('01')"} {
		subject := objectidentity.NewBuilder(identifier.ForDialect("postgres")).TableParts(f.schema, fmt.Sprintf("part%d", i))
		values, err := schemaext.NewFacets(&pgtable.DesiredPartitionMember{PartitionMember: pgtable.PartitionMember{Parent: "events", ParentSchema: f.schema, Bound: bound}})
		c.Assert(err, qt.IsNil)
		r.Owners = append(r.Owners, schemaext.ParentState{Subject: subject, Current: true, Desired: true})
		r.Desired.Records = append(r.Desired.Records, schemaext.FacetRecord{Subject: subject, Values: values})
	}
	got, err := (pgtableprobe.PartitionMemberService{}).NormalizeFacets(c.Context(), r)
	c.Assert(err, qt.IsNil)
	for _, record := range got.Desired.Records[1:] {
		value, ok, err := schemaext.FacetAs[*pgtable.DesiredPartitionMember](record.Values, pgtable.PartitionMemberKind)
		c.Assert(err, qt.IsNil)
		c.Assert(ok, qt.IsTrue)
		c.Assert(value.Normalized, qt.IsNotNil)
		c.Assert(value.Normalized.Key, qt.Equals, pgtable.PartitionBoundKey("FOR VALUES IN (1)"))
	}
}
