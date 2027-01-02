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

// A plan for an empty database and a render read the table a foreign key names
// by one rule, the one of the target: in the session's schema on PostgreSQL and
// SQL Server, in the table's own schema first elsewhere, and without regard to
// letter case where the target compares names so. Each writes every declared key
// once.
func TestPlanForAnEmptyDatabase_ReadsAReferenceAsTheRenderDoes(t *testing.T) {
	table := func(structName, schema, name string) schemamodel.Table {
		return schemamodel.Table{StructName: structName, Schema: schema, Name: name}
	}
	id := func(structName string) schemamodel.Field {
		return schemamodel.Field{StructName: structName, Name: "id", Type: "INTEGER", Primary: true}
	}
	key := func(structName, column, foreign, name string) schemamodel.Field {
		return schemamodel.Field{StructName: structName, Name: column, Type: "INTEGER", Nullable: true, Foreign: foreign, ForeignKeyName: name}
	}
	all := []string{platform.Postgres, platform.CockroachDB, platform.YugabyteDB, platform.MySQL, platform.MariaDB, platform.SQLServer, platform.Oracle}
	tests := []struct {
		name     string
		dialects []string
		tables   []schemamodel.Table
		fields   []schemamodel.Field
		wantKeys int
	}{
		{
			name: "a name without a schema that two schemas hold", dialects: all,
			tables: []schemamodel.Table{table("Users", "", "users"), table("AppUsers", "app", "users")},
			fields: []schemamodel.Field{
				id("Users"), key("Users", "boss", "users(id)", "fk_boss"),
				id("AppUsers"), key("AppUsers", "boss", "users(id)", "fk_app_boss"),
			},
			wantKeys: 2,
		},
		{
			name: "the same with no key name", dialects: all,
			tables:   []schemamodel.Table{table("T", "", "t1"), table("AppT", "app", "t1")},
			fields:   []schemamodel.Field{id("T"), key("T", "ref2", "t1(id)", ""), id("AppT"), key("AppT", "ref3", "t1(id)", "")},
			wantKeys: 2,
		},
		{
			name: "names with their schema", dialects: all,
			tables: []schemamodel.Table{table("AuxUsers", "aux", "users"), table("AppUsers", "app", "users")},
			fields: []schemamodel.Field{
				id("AuxUsers"), key("AuxUsers", "boss", "aux.users(id)", "fk_boss"), key("AuxUsers", "peer", "app.users(id)", ""),
				id("AppUsers"), key("AppUsers", "boss", "app.users(id)", ""), key("AppUsers", "peer", "aux.users(id)", "fk_peer"),
			},
			wantKeys: 4,
		},
		{
			name: "names that differ by letter case in two schemas", dialects: all,
			tables: []schemamodel.Table{table("Upper", "", "Users"), table("Lower", "aux", "users")},
			fields: []schemamodel.Field{
				id("Upper"), key("Upper", "boss", "Users(id)", "fk_boss"),
				id("Lower"), key("Lower", "ref_id", "Users(id)", "fk_ref"), key("Lower", "own_id", "aux.users(id)", ""),
			},
			wantKeys: 3,
		},
		{
			name: "a table named in another letter case", dialects: []string{platform.SQLServer, platform.Oracle},
			tables:   []schemamodel.Table{table("Users", "", "Users"), table("Items", "", "items")},
			fields:   []schemamodel.Field{id("Users"), key("Users", "boss", "USERS(id)", "fk_boss"), id("Items"), key("Items", "owner", "users(id)", "")},
			wantKeys: 2,
		},
	}
	for _, test := range tests {
		for _, dialect := range test.dialects {
			t.Run(dialect+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				runtime := builtintest.Runtime()
				declared := func() *schemamodel.Database {
					return &schemamodel.Database{Tables: slices.Clone(test.tables), Fields: slices.Clone(test.fields)}
				}
				finalized := declared()
				schemamodel.Finalize(finalized)
				rendered, err := builtin.GetOrderedCreateStatements(finalized, dialect)
				c.Assert(err, qt.IsNil)
				render := strings.Join(rendered, "\n")
				keys := addedForeignKeys(render)
				c.Assert(keys, qt.HasLen, test.wantKeys)
				c.Assert(slices.Compact(slices.Clone(keys)), qt.HasLen, test.wantKeys)

				for _, desired := range []*schemamodel.Database{finalized, declared()} {
					diff, err := schemadiff.CompareWithDialect(c.Context(), desired, &catalog.Database{}, dialect, runtime)
					c.Assert(err, qt.IsNil)
					statements, err := planner.GenerateSchemaDiffSQLStatements(c.Context(), runtime, diff, dialect)
					c.Assert(err, qt.IsNil)
					plan := strings.Join(statements, ";\n")
					c.Assert(addedForeignKeys(plan), qt.DeepEquals, keys)
					c.Assert(createdTables(plan), qt.DeepEquals, createdTables(render))
				}
			})
		}
	}
}

var addedForeignKeyPattern = regexp.MustCompile(`ALTER TABLE (\S+) ADD (CONSTRAINT \S+ FOREIGN KEY [^;\n]*)`)

// addedForeignKeys is every foreign key sql adds to a table, sorted, each with
// the table, so that a key written twice stands twice.
func addedForeignKeys(sql string) []string {
	var keys []string
	for _, match := range addedForeignKeyPattern.FindAllStringSubmatch(sql, -1) {
		keys = append(keys, match[1]+" "+match[2])
	}
	slices.Sort(keys)
	return keys
}
