package mssql_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/platform"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/atlashclrender"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/migration/schemadiff"
)

const aliasesHCL = `schema "dbo" {}
type_alias "email" {
 schema=schema.dbo
 type=nvarchar(320)
 null=true
}
type_table "id_list" {
 schema=schema.dbo
 column "id" {type=int}
 primary_key {columns=[column.id]}
}
table "people" {
 schema=schema.dbo
 column "email" {
  type=type_alias.email
  null=true
 }
}`

func TestSQLServerSpecialInspection(t *testing.T) {
	runtime := must.Must(builtin.New())
	for _, test := range []struct{ name, source string }{
		{"aliases", aliasesHCL},
		{"period", temporalHCL},
		{"indexes", specialHCL},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var dropped []atlashcl.IgnoredName
			opts := atlashcl.Options{Dialect: platform.SQLServer, HCL: runtime.HCL(), IgnoreUnknownNames: true, RecordIgnored: func(n atlashcl.IgnoredName) { dropped = append(dropped, n) }}
			desired, err := atlashcl.ParseWithOptions(t.Context(), []byte(test.source), "input.hcl", opts)
			c.Assert(err, qt.IsNil)
			c.Assert(dropped, qt.HasLen, 0)
			hcl, err := atlashclrender.RenderInspectedForAtlasCLI(desired, "dbo", atlashclrender.Options{Dialect: platform.SQLServer, HCL: runtime.HCL()})
			c.Assert(err, qt.IsNil)
			round, err := atlashcl.ParseWithOptions(t.Context(), hcl.Data, "output.hcl", opts)
			c.Assert(err, qt.IsNil)
			c.Assert(dropped, qt.HasLen, 0)
			c.Check(round.DefinedTypes, qt.DeepEquals, desired.DefinedTypes)
			c.Check(round.FullTextIndexes, qt.DeepEquals, desired.FullTextIndexes)
			c.Check(round.FullTextCatalogs, qt.DeepEquals, desired.FullTextCatalogs)
			c.Check(round.Tables[0].Mode, qt.DeepEquals, desired.Tables[0].Mode)
			current, err := goschematodb.ToDBSchema(t.Context(), desired, platform.SQLServer, runtime)
			c.Assert(err, qt.IsNil)
			diff, err := schemadiff.CompareWithDialect(t.Context(), desired, current, platform.SQLServer, runtime)
			c.Assert(err, qt.IsNil)
			c.Check(diff.FullText, qt.IsNil)
			c.Check(diff.DefinedTypes, qt.HasLen, 0)
			c.Check(diff.IndexesAdded, qt.HasLen, 0)
			c.Check(diff.IndexesRemoved, qt.HasLen, 0)
		})
	}
}
