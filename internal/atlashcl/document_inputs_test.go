package atlashcl_test

import (
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/hclext"
	"ptah.run/internal/atlashcl"
)

func TestDocumentLocalDependencyOrder(t *testing.T) {
	for _, tc := range []struct{ expr, want string }{
		{`try(local.b, "fallback")`, "real"},
		{`can(local.b) ? "yes" : "no"`, "yes"},
		{`try(local["b"], "fallback")`, "real"},
		{`try(local.absent, "fallback")`, "fallback"},
		{`can(local.absent) ? "yes" : "no"`, "no"},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			c := qt.New(t)
			db, err := atlashcl.Parse(t.Context(), []byte(`locals {
 a = `+tc.expr+`
 b = local.c
 c = "real"
}
table "t" {
 column "x" {
 type = text
 default = local.a
 }
}`), "locals.hcl")
			c.Assert(err, qt.IsNil)
			c.Assert(db.Fields[0].Default, qt.Equals, tc.want)
		})
	}
}

func TestDocumentSemanticErrors(t *testing.T) {
	for _, tc := range []struct {
		name, doc, want string
		tolerant        bool
	}{
		{"cycle", `locals {
 a = try(local.b, "x")
 b = local.a
}`, `.*cycle.*a.*b.*`, false},
		{"top level", "bogus = 1", `.*input.hcl:1.*unsupported top-level attribute "bogus".*`, false},
		{"ignored expression", "bogus = nope.bad", `.*unknown variable "nope".*`, true},
		{"invalid target", `view "v" {
 as = "SELECT 1"
 depends_on = [viw.zz]
}`, `.*depends_on.*viw.zz.*`, true},
		{"bare reference", `table "t" { depends_on = view.zz }`, `.*depends_on.*view.zz.*`, false},
		{"column comment", `view "v" {
 as = "SELECT 1"
 column "a" { comment = "lost" }
}`, `.*view column attribute "comment".*`, true},
		{"unknown column", `table "t" {
 foreign_key "fk" {
 columns = [column.missing]
 ref_columns = [column.id]
 }
 column "id" { type = int }
}`, `.*unknown local column "missing".*`, false},
		{"mixed targets", `table "t" {
 foreign_key "fk" {
 columns = [column.x, column.y]
 ref_columns = [column.id, table.other.column.x]
 }
}`, `.*must target one table.*`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := atlashcl.ParseWithOptions(t.Context(), []byte(tc.doc), "input.hcl", atlashcl.Options{HCL: hclext.None(), IgnoreUnknownNames: tc.tolerant})
			c.Assert(err, qt.ErrorMatches, tc.want)
		})
	}
}

func TestDocumentTopLevelWarnings(t *testing.T) {
	c := qt.New(t)
	var names []string
	_, err := atlashcl.ParseWithOptions(t.Context(), []byte("z = true\nignored {}\na = 42\nschema \"main\" {}"), "input.hcl", atlashcl.Options{
		HCL: hclext.None(), IgnoreUnknownNames: true,
		RecordIgnored: func(n atlashcl.IgnoredName) { names = append(names, fmt.Sprintf("%s:%s:%d", n.Scope, n.Name, n.Line)) },
	})
	c.Assert(err, qt.IsNil)
	c.Assert(names, qt.DeepEquals, []string{"top-level:z:1", "top-level:ignored:2", "top-level:a:3"})
}

func TestDocumentForeignKeyOrderAndSelfReferences(t *testing.T) {
	for _, tc := range []struct{ cols, refs, qualified string }{
		{"column.parent", "table.users.column.id", "table.users.column.id"},
		{"column.parent", "column.id", "table.nodes.column.id"},
		{"column.parent,column.zone", "column.id,column.zone", "table.nodes.column.id,table.nodes.column.zone"},
	} {
		t.Run(tc.refs, func(t *testing.T) {
			c := qt.New(t)
			const prefix = `schema "public" {}
table "nodes" {
 schema = schema.public
`
			const fields = ` column "id" { type = int }
 column "zone" { type = int }
 column "parent" { type = int }
`
			key := func(refs string) string {
				return ` foreign_key "fk" {
 columns = [` + tc.cols + `]
 ref_columns = [` + refs + `]
 on_delete = CASCADE
 }
`
			}
			want, err := atlashcl.Parse(t.Context(), []byte(prefix+fields+key(tc.qualified)+"}"), "input.hcl")
			c.Assert(err, qt.IsNil)
			got, err := atlashcl.Parse(t.Context(), []byte(prefix+key(tc.refs)+fields+"}"), "input.hcl")
			c.Assert(err, qt.IsNil)
			c.Assert(got.Fields, qt.DeepEquals, want.Fields)
			c.Assert(got.Constraints, qt.DeepEquals, want.Constraints)
		})
	}
}
