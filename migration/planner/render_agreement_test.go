package planner_test

import (
	"regexp"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

var (
	createdTablePattern = regexp.MustCompile("CREATE TABLE ([^ ]+) ")
	foreignKeyPattern   = regexp.MustCompile("CONSTRAINT ([^ ]+) FOREIGN KEY [^;\n]*")
)

// createdTables is the tables sql creates, in order.
func createdTables(sql string) []string {
	var tables []string
	for _, match := range createdTablePattern.FindAllStringSubmatch(sql, -1) {
		tables = append(tables, match[1])
	}
	return tables
}

// writtenForeignKeys is every foreign key clause sql writes, sorted, so that a
// key written twice stands twice.
func writtenForeignKeys(sql string) []string {
	clauses := foreignKeyPattern.FindAllString(sql, -1)
	for i, clause := range clauses {
		clauses[i] = strings.TrimSuffix(clause, ",")
	}
	slices.Sort(clauses)
	return clauses
}

// A render and a plan for an empty database create the same tables in the same
// order with the same foreign keys, whether the declaration was finalized or
// assembled in memory. Both read one table graph and one sort.
func TestPlanForAnEmptyDatabase_AgreesWithTheRender(t *testing.T) {
	tests := []struct {
		name       string
		declared   func() *schemamodel.Database
		wantTables []string
		wantKeys   int
	}{
		{
			name: "a relation embedded from a table to itself",
			declared: func() *schemamodel.Database {
				return &schemamodel.Database{
					Tables: []schemamodel.Table{{StructName: "Node", Name: "nodes"}},
					Fields: []schemamodel.Field{{StructName: "Node", Name: "id", Type: "INTEGER", Primary: true}},
					EmbeddedFields: []schemamodel.EmbeddedField{{
						StructName: "Node", Mode: "relation", Field: "parent_id", Ref: "nodes(id)", OnDelete: "CASCADE",
					}},
				}
			},
			wantTables: []string{`"nodes"`}, wantKeys: 1,
		},
		{
			name: "a sequence creator behind a cycle",
			declared: func() *schemamodel.Database {
				return &schemamodel.Database{
					Tables: []schemamodel.Table{
						{StructName: "Borrow", Name: "a_borrow"}, {StructName: "Left", Name: "b_left"},
						{StructName: "Right", Name: "c_right"}, {StructName: "Owner", Name: "d_owner"},
					},
					Fields: []schemamodel.Field{
						{StructName: "Borrow", Name: "id", Type: "BIGINT", Primary: true, DefaultExpr: "nextval('d_owner_id_seq')"},
						{StructName: "Left", Name: "id", Type: "INTEGER", Primary: true},
						{StructName: "Left", Name: "right_id", Type: "INTEGER", Foreign: "c_right(id)", ForeignKeyName: "fk_left"},
						{StructName: "Right", Name: "id", Type: "INTEGER", Primary: true},
						{StructName: "Right", Name: "left_id", Type: "INTEGER", Foreign: "b_left(id)", ForeignKeyName: "fk_right"},
						{StructName: "Owner", Name: "id", Type: "SERIAL", Primary: true},
						{StructName: "Owner", Name: "left_id", Type: "INTEGER", Foreign: "b_left(id)", ForeignKeyName: "fk_owner"},
					},
				}
			},
			wantTables: []string{`"b_left"`, `"c_right"`, `"d_owner"`, `"a_borrow"`}, wantKeys: 3,
		},
		{
			name: "a table free of the cycle before it",
			declared: func() *schemamodel.Database {
				return &schemamodel.Database{
					Tables: []schemamodel.Table{
						{StructName: "Free", Name: "z_free"}, {StructName: "Left", Name: "a_left"}, {StructName: "Right", Name: "b_right"},
					},
					Fields: []schemamodel.Field{
						{StructName: "Free", Name: "id", Type: "INTEGER", Primary: true},
						{StructName: "Left", Name: "id", Type: "INTEGER", Primary: true},
						{StructName: "Left", Name: "right_id", Type: "INTEGER", Foreign: "b_right(id)", ForeignKeyName: "fk_left"},
						{StructName: "Right", Name: "id", Type: "INTEGER", Primary: true},
						{StructName: "Right", Name: "left_id", Type: "INTEGER", Foreign: "a_left(id)", ForeignKeyName: "fk_right"},
					},
				}
			},
			wantTables: []string{`"a_left"`, `"b_right"`, `"z_free"`}, wantKeys: 2,
		},
		{
			name: "an edge the declaration states",
			declared: func() *schemamodel.Database {
				return &schemamodel.Database{
					Tables: []schemamodel.Table{
						{StructName: "Report", Name: "a_report", DependsOn: []string{"b_source"}}, {StructName: "Source", Name: "b_source"},
					},
					Fields: []schemamodel.Field{
						{StructName: "Report", Name: "id", Type: "INTEGER", Primary: true},
						{StructName: "Source", Name: "id", Type: "INTEGER", Primary: true},
					},
				}
			},
			wantTables: []string{`"b_source"`, `"a_report"`}, wantKeys: 0,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := builtintest.Runtime()
			finalized := test.declared()
			schemamodel.Finalize(finalized)
			rendered, err := builtin.GetOrderedCreateStatements(finalized, platform.Postgres)
			c.Assert(err, qt.IsNil)
			render := strings.Join(rendered, "\n")
			c.Assert(createdTables(render), qt.DeepEquals, test.wantTables)
			c.Assert(writtenForeignKeys(render), qt.HasLen, test.wantKeys)

			for _, desired := range []*schemamodel.Database{finalized, test.declared()} {
				diff, err := schemadiff.CompareWithDialect(c.Context(), desired, &catalog.Database{}, platform.Postgres, runtime)
				c.Assert(err, qt.IsNil)
				nodes, err := planner.GenerateSchemaDiffAST(c.Context(), runtime, diff, platform.Postgres)
				c.Assert(err, qt.IsNil)
				plan, err := builtin.RenderSQL(platform.Postgres, nodes...)
				c.Assert(err, qt.IsNil)
				c.Assert(createdTables(plan), qt.DeepEquals, test.wantTables)
				c.Assert(writtenForeignKeys(plan), qt.DeepEquals, writtenForeignKeys(render))
			}
		})
	}
}
