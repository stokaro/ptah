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

const typeDDL = "CREATE TYPE dbo.email FROM nvarchar(320); CREATE TYPE dbo.id_list AS TABLE (id int NOT NULL PRIMARY KEY);"

func TestSQLServerDefinedTypePlan(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	desired, _, err := sqlschema.Read([]byte(typeDDL+"CREATE TABLE dbo.p (id int NOT NULL, email dbo.email NULL);"), platform.SQLServer)
	c.Assert(err, qt.IsNil)
	c.Assert(desired.DefinedTypes, qt.HasLen, 2)
	diff, err := schemadiff.CompareWithDialect(t.Context(), &desired, &catalog.Database{}, platform.SQLServer, runtime)
	c.Assert(err, qt.IsNil)
	plan, err := planner.GenerateSchemaDiffSQLStatements(t.Context(), runtime, diff, platform.SQLServer)
	c.Assert(err, qt.IsNil)
	c.Assert(plan, qt.HasLen, 3)
	c.Assert(strings.ToUpper(plan[0]), qt.Contains, "CREATE TYPE [DBO].[EMAIL] FROM NVARCHAR(320) NULL")
	c.Assert(strings.ToUpper(plan[1]), qt.Contains, "CREATE TYPE [DBO].[ID_LIST] AS TABLE ([ID] INT NOT NULL, PRIMARY KEY ([ID]))")
	c.Assert(plan[2], qt.Contains, "CREATE TABLE")
}
func TestSQLServerDefinedTypeHCL(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	desired, err := atlashcl.ParseWithOptions(t.Context(), []byte(`schema "dbo" {}
type_alias "email" {
 schema=schema.dbo
 type=nvarchar(320)
 null=true
}
type_table "id_list" {
 schema=schema.dbo
 column "id" {
  type=int
  null=false
 }
 primary_key { columns=[column.id] }
}`), "schema.hcl", atlashcl.Options{Dialect: platform.SQLServer, HCL: runtime.HCL()})
	c.Assert(err, qt.IsNil)
	c.Assert(desired.DefinedTypes, qt.HasLen, 2)
	observed, _, err := sqlschema.Read([]byte(typeDDL), platform.SQLServer)
	c.Assert(err, qt.IsNil)
	current := &catalog.Database{DefinedTypes: observed.DefinedTypes}
	same, err := schemadiff.CompareWithDialect(t.Context(), desired, current, platform.SQLServer, runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(same.DefinedTypes, qt.HasLen, 0)
	current.DefinedTypes[0].Base = "nvarchar(100)"
	changed, err := schemadiff.CompareWithDialect(t.Context(), desired, current, platform.SQLServer, runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(changed.DefinedTypes, qt.HasLen, 1)
	statements, err := planner.GenerateSchemaDiffSQLStatements(t.Context(), runtime, changed, platform.SQLServer)
	c.Assert(err, qt.IsNil)
	c.Assert(strings.Join(statements, "\n"), qt.Contains, "DROP TYPE [dbo].[email]")
	c.Assert(strings.Join(statements, "\n"), qt.Contains, "CREATE TYPE [dbo].[email]")
	current.Tables = []catalog.Table{{Name: "p", Columns: []catalog.Column{{Name: "mail", ColumnType: "dbo.email"}}}}
	_, err = schemadiff.CompareWithDialect(t.Context(), desired, current, platform.SQLServer, runtime)
	c.Assert(err, qt.ErrorMatches, "(?s).*cannot drop type dbo.email.*p.mail.*")
}
func TestSQLServerDefinedTypeOutsideEngine(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	desired, _, err := sqlschema.Read([]byte("CREATE TABLE t(id int);"), platform.MySQL)
	c.Assert(err, qt.IsNil)
	desired.DefinedTypes = []schemaext.SQLServerType{{Name: "email", Base: "varchar(100)"}}
	_, err = schemadiff.CompareWithDialect(t.Context(), &desired, &catalog.Database{}, platform.MySQL, runtime)
	c.Assert(err, qt.ErrorMatches, "(?s).*alias and table types.*unsupported.*")
}
