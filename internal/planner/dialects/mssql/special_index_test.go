package mssql_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/engine"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

const specialDDL = `CREATE TABLE dbo.facts (a int NOT NULL);
CREATE CLUSTERED COLUMNSTORE INDEX cci ON dbo.facts;
CREATE TABLE dbo.d (id int NOT NULL, x xml, g geography, t nvarchar(300), CONSTRAINT d_pk PRIMARY KEY (id));
CREATE NONCLUSTERED COLUMNSTORE INDEX ncci ON dbo.d (id);
CREATE PRIMARY XML INDEX xi ON dbo.d (x);
CREATE SPATIAL INDEX si ON dbo.d (g) USING GEOGRAPHY_AUTO_GRID;
CREATE FULLTEXT CATALOG c AS DEFAULT;
CREATE FULLTEXT INDEX ON dbo.d (t) KEY INDEX d_pk ON c;`
const specialHCL = `schema "dbo" {}
fulltext_catalog "c" { default=true }
table "facts" {
 schema=schema.dbo
 column "a" { type=int }
 index "cci" { type=COLUMNSTORE }
}
table "d" {
 schema=schema.dbo
 column "id" { type=int }
 column "x" { type=xml }
 column "g" { type=geography }
 column "t" { type=nvarchar(300) }
 primary_key { columns=[column.id] }
 index "ncci" {
  type=COLUMNSTORE
  nonclustered=true
  columns=[column.id]
 }
 index "xi" {
  type=XML
  columns=[column.x]
 }
 index "si" {
  type=SPATIAL
  columns=[column.g]
  tessellation_scheme=GEOGRAPHY_AUTO_GRID
 }
 fulltext {
  columns=[column.t]
  primary_key=true
  catalog=fulltext_catalog.c
 }
}`

func TestSQLServerSpecialIndexes(t *testing.T) {
	runtime := must.Must(builtin.New())
	t.Run("sql", func(t *testing.T) {
		c := qt.New(t)
		desired, _, err := sqlschema.ReadWith(t.Context(), []byte(specialDDL), platform.SQLServer, nil, sqlschema.Options{Owners: runtime.SQL(), Relations: runtime})
		c.Assert(err, qt.IsNil)
		checkSpecialPlan(c, runtime, &desired)
	})
	t.Run("hcl", func(t *testing.T) {
		c := qt.New(t)
		desired, err := atlashcl.ParseWithOptions(t.Context(), []byte(specialHCL), "schema.hcl", atlashcl.Options{Dialect: platform.SQLServer, HCL: runtime.HCL()})
		c.Assert(err, qt.IsNil)
		checkSpecialPlan(c, runtime, desired)
	})
}
func checkSpecialPlan(c *qt.C, runtime *engine.Runtime, desired *schemamodel.Database) {
	c.Helper()
	c.Assert(desired.Indexes, qt.HasLen, 4)
	c.Assert(desired.FullTextIndexes, qt.HasLen, 1)
	diff, err := schemadiff.CompareWithDialect(c.Context(), desired, &catalog.Database{}, platform.SQLServer, runtime)
	c.Assert(err, qt.IsNil)
	plan, err := planner.GenerateSchemaDiffSQLStatements(c.Context(), runtime, diff, platform.SQLServer)
	c.Assert(err, qt.IsNil)
	sql := strings.Join(plan, "\n")
	for _, want := range []string{"CREATE CLUSTERED COLUMNSTORE INDEX [cci] ON [dbo].[facts]",
		"CREATE NONCLUSTERED COLUMNSTORE INDEX [ncci] ON [dbo].[d] ([id])",
		"CREATE PRIMARY XML INDEX [xi] ON [dbo].[d] ([x])",
		"CREATE SPATIAL INDEX [si] ON [dbo].[d] ([g]) USING GEOGRAPHY_AUTO_GRID",
		"CREATE FULLTEXT CATALOG [c] AS DEFAULT",
		"CREATE FULLTEXT INDEX ON [dbo].[d] ([t]) KEY INDEX", " ON [c]"} {
		c.Check(sql, qt.Contains, want)
	}
	c.Check(strings.Index(sql, "CREATE FULLTEXT CATALOG") < strings.Index(sql, "CREATE FULLTEXT INDEX"), qt.IsTrue)
}
func TestSQLServerSpecialIndexRefusal(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	for _, src := range []string{strings.Replace(specialHCL, "type=XML", "type=UNKNOWN", 1), strings.Replace(specialHCL, "primary_key=true", "primary_key=false", 1), strings.Replace(specialHCL, "type=COLUMNSTORE }", "type=SPATIAL }", 1)} {
		_, err := atlashcl.ParseWithOptions(t.Context(), []byte(src), "schema.hcl", atlashcl.Options{Dialect: platform.SQLServer, HCL: runtime.HCL()})
		c.Check(err, qt.IsNotNil)
	}
}
