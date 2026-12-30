package mssql_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

const temporalDDL = "CREATE TABLE dbo.price (id int NOT NULL PRIMARY KEY, valid_from datetime2 GENERATED ALWAYS AS ROW START HIDDEN NOT NULL, valid_to datetime2 GENERATED ALWAYS AS ROW END NOT NULL, PERIOD FOR SYSTEM_TIME (valid_from, valid_to)) WITH (SYSTEM_VERSIONING = ON (HISTORY_TABLE = dbo.price_history, HISTORY_RETENTION_PERIOD = 3 MONTHS));"
const temporalHCL = `schema "dbo" {}
table "price" {
 schema=schema.dbo
 column "id" {
  type=int
  null=false
 }
 primary_key { columns=[column.id] }
 column "valid_from" {
  type=datetime2
  null=false
  generated_always {
   as=ROW_START
   hidden=true
  }
 }
 column "valid_to" {
  type=datetime2
  null=false
  generated_always { as=ROW_END }
 }
 period "system_time" {
  start=column.valid_from
  end=column.valid_to
  type=SYSTEM_TIME
 }
 system_versioned {
  history_table="dbo.price_history"
  retention=3
  retention_unit=MONTH
 }
}`

func TestSQLServerTableModes(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	desired, _, err := sqlschema.ReadWith(t.Context(), []byte(temporalDDL+
		"CREATE TABLE dbo.hot(id int NOT NULL PRIMARY KEY NONCLUSTERED) WITH (MEMORY_OPTIMIZED=ON); "+
		"CREATE TABLE dbo.people(id int NOT NULL) AS NODE; CREATE TABLE dbo.knows(id int NOT NULL) AS EDGE;"), platform.SQLServer, nil, sqlschema.Options{Owners: runtime.SQL(), Relations: runtime})
	c.Assert(err, qt.IsNil)
	c.Assert(desired.Tables, qt.HasLen, 4)
	hcl, err := atlashcl.ParseWithOptions(t.Context(), []byte(temporalHCL), "schema.hcl", atlashcl.Options{Dialect: platform.SQLServer, HCL: runtime.HCL()})
	c.Assert(err, qt.IsNil)
	modes := make(map[string]*schemaext.TableMode)
	for _, table := range desired.Tables {
		modes[table.Name] = table.Mode
	}
	c.Assert(hcl.Tables[0].Mode, qt.DeepEquals, modes["price"])
	diff, err := schemadiff.CompareWithDialect(t.Context(), &desired, &catalog.Database{}, platform.SQLServer, runtime)
	c.Assert(err, qt.IsNil)
	plan, err := planner.GenerateSchemaDiffSQLStatements(t.Context(), runtime, diff, platform.SQLServer)
	c.Assert(err, qt.IsNil)
	sql := strings.Join(plan, "\n")
	for _, want := range []string{"GENERATED ALWAYS AS ROW START HIDDEN NOT NULL", "GENERATED ALWAYS AS ROW END NOT NULL", "PERIOD FOR SYSTEM_TIME ([valid_from], [valid_to])", "HISTORY_TABLE = [dbo].[price_history]", "HISTORY_RETENTION_PERIOD = 3 MONTH", "MEMORY_OPTIMIZED = ON", " AS NODE", " AS EDGE"} {
		c.Check(sql, qt.Contains, want)
	}
}
func TestSQLServerBracketedPeriodAndTableType(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	const sql = `CREATE TYPE [dbo].[ids] AS TABLE ([id] INT NOT NULL, PRIMARY KEY ([id]));
 CREATE TABLE [dbo].[prices] (
 [id] INT NOT NULL PRIMARY KEY,
 [start]]col] datetime2 GENERATED ALWAYS AS ROW START NOT NULL,
 [end] datetime2 GENERATED ALWAYS AS ROW END NOT NULL,
 PERIOD FOR SYSTEM_TIME ([start]]col], [end])
 ) WITH (SYSTEM_VERSIONING = ON (HISTORY_TABLE = [dbo].[prices_history]));`
	desired, _, err := sqlschema.ReadWith(t.Context(), []byte(sql), platform.SQLServer, nil, sqlschema.Options{Owners: runtime.SQL(), Relations: runtime})
	c.Assert(err, qt.IsNil)
	c.Assert(desired.DefinedTypes[0].Columns[0].Name, qt.Equals, "id")
	c.Assert(desired.DefinedTypes[0].PrimaryKey, qt.DeepEquals, []string{"id"})
	c.Assert(desired.Tables[0].Mode.Period, qt.DeepEquals, &schemaext.SystemPeriod{
		Start: "start]col", End: "end", Versioned: true, HistorySchema: "dbo", HistoryTable: "prices_history",
	})
}

func TestSQLServerModeChange(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	desired, err := atlashcl.ParseWithOptions(t.Context(), []byte(`table "hot" {
 memory_optimized=true
 column "id" { type=int }
 primary_key {columns=[column.id]}
}
table "people" {
 graph=NODE
 column "id" { type=int }
}`), "schema.hcl", atlashcl.Options{Dialect: platform.SQLServer, HCL: runtime.HCL()})
	c.Assert(err, qt.IsNil)
	c.Assert(desired.Tables[1].Mode, qt.DeepEquals, &schemaext.TableMode{Graph: "NODE"})
	_, err = schemadiff.CompareWithDialect(t.Context(), desired, &catalog.Database{Tables: []catalog.Table{{Name: "hot"}}}, platform.SQLServer, runtime)
	c.Assert(err, qt.ErrorMatches, "(?s).*hot.*MEMORY_OPTIMIZED.*")
}
