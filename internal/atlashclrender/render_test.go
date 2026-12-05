package atlashclrender_test

import (
	"maps"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/goschema"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/feature/pgextension"
	"ptah.run/feature/pgpolicy"
	"ptah.run/feature/pgtype"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/atlashclrender"
	"ptah.run/internal/builtintest"
)

func TestRenderColumnUniqueExprAndIdentityOptionsRoundTrip(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "t"}},
		Fields: []schemamodel.Field{
			{
				StructName:         "T",
				Name:               "id",
				Type:               "bigint",
				IdentityGeneration: "ALWAYS",
				IdentityOptions:    "START WITH 100 INCREMENT BY 5",
			},
			{
				StructName: "T",
				Name:       "email",
				Type:       "text",
				UniqueExpr: "lower(email)",
			},
		},
	}
	schemamodel.Finalize(db)

	rendered, err := atlashclrender.Render(db, atlashclrender.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil)
	hcl := string(rendered.Data)
	c.Assert(hcl, qt.Contains, `options = "START WITH 100 INCREMENT BY 5"`)
	c.Assert(hcl, qt.Contains, `unique_expr = "lower(email)"`)

	parsed, err := atlashcl.ParseWithOptions(t.Context(), rendered.Data, "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil, qt.Commentf("rendered HCL:\n%s", hcl))
	c.Assert(fieldByName(parsed.Fields, "id").IdentityOptions, qt.Equals, "START WITH 100 INCREMENT BY 5")
	c.Assert(fieldByName(parsed.Fields, "email").UniqueExpr, qt.Equals, "lower(email)")
}

// TestRender_IdentityStartAndIncrementAreNumbers writes an identity's start
// and increment as HCL numbers, the way the community binary writes and reads
// them, and reads them back unchanged. Quoted, the community binary refuses
// the whole document: `value of attr "start" cannot be read as integer`.
// A value that is not an integer is not a number, and stays quoted.
func TestRender_IdentityStartAndIncrementAreNumbers(t *testing.T) {
	tests := []struct {
		name, start, increment string
		want                   []string
	}{
		{name: "ascending", start: "100", increment: "5", want: []string{"start = 100", "increment = 5"}},
		{name: "descending", start: "1000", increment: "-1", want: []string{"start = 1000", "increment = -1"}},
		{name: "not an integer", start: "1.5", increment: "2", want: []string{`start = "1.5"`, "increment = 2"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "T", Name: "t"}},
				Fields: []schemamodel.Field{{
					StructName: "T", Name: "id", Type: "bigint", IdentityGeneration: "BY DEFAULT",
					IdentityStart: test.start, IdentityIncrement: test.increment,
				}},
			}
			schemamodel.Finalize(db)

			rendered, err := atlashclrender.Render(db, atlashclrender.Options{HCL: builtintest.Runtime().HCL()})

			c.Assert(err, qt.IsNil)
			hcl := string(rendered.Data)
			for _, line := range test.want {
				c.Assert(hcl, qt.Contains, "      "+line+"\n")
			}
			parsed, err := atlashcl.ParseWithOptions(t.Context(), rendered.Data, "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})
			c.Assert(err, qt.IsNil, qt.Commentf("rendered HCL:\n%s", hcl))
			id := fieldByName(parsed.Fields, "id")
			c.Assert([]string{id.IdentityStart, id.IdentityIncrement}, qt.DeepEquals, []string{test.start, test.increment})
		})
	}
}

func TestRenderSystemExtensionSchemaAsLiteralRoundTrip(t *testing.T) {
	c := qt.New(t)
	plpgsql := pgextension.DesiredExtension{Schema: "pg_catalog", Version: "1.0", IfNotExists: true}
	db := declaring(func() *schemamodel.Database { return &schemamodel.Database{} }, "plpgsql", plpgsql)
	want := map[string]pgextension.DesiredExtension{"plpgsql": plpgsql}

	neutral, err := atlashclrender.Render(db, atlashclrender.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil)
	c.Assert(string(neutral.Data), qt.Not(qt.Contains), `schema "pg_catalog"`)
	c.Assert(string(neutral.Data), qt.Not(qt.Contains), `schema = schema.pg_catalog`)
	c.Assert(string(neutral.Data), qt.Contains, `schema = "pg_catalog"`)
	parsedNeutral, err := atlashcl.ParseWithOptions(t.Context(), neutral.Data, "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil, qt.Commentf("rendered HCL:\n%s", neutral.Data))
	c.Assert(parsedNeutral.Schemas, qt.HasLen, 0)
	c.Assert(parsedExtensions(c, parsedNeutral), qt.DeepEquals, want)

	inspected, err := atlashclrender.RenderInspected(db, "public", atlashclrender.Options{HCL: builtintest.Runtime().HCL(), Dialect: "postgres"})
	c.Assert(err, qt.IsNil)
	c.Assert(string(inspected.Data), qt.Contains, `extension "plpgsql"`)
	c.Assert(string(inspected.Data), qt.Not(qt.Contains), `schema "pg_catalog"`)
	c.Assert(string(inspected.Data), qt.Not(qt.Contains), `schema = schema.pg_catalog`)
	c.Assert(string(inspected.Data), qt.Contains, `schema = "pg_catalog"`)
	parsedInspected, err := atlashcl.ParseWithOptions(t.Context(), inspected.Data, "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil, qt.Commentf("rendered HCL:\n%s", inspected.Data))
	c.Assert(parsedInspected.Schemas, qt.HasLen, 0)
	c.Assert(parsedExtensions(c, parsedInspected), qt.DeepEquals, want)

	authored, err := atlashclrender.Render(db, atlashclrender.Options{HCL: builtintest.Runtime().HCL(), Dialect: "postgres"})
	c.Assert(err, qt.IsNil)
	c.Assert(string(authored.Data), qt.Not(qt.Contains), `schema "pg_catalog"`)
	c.Assert(string(authored.Data), qt.Contains, `schema = "pg_catalog"`)

	parsed, err := atlashcl.ParseWithOptions(t.Context(), authored.Data, "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil, qt.Commentf("rendered HCL:\n%s", authored.Data))
	c.Assert(parsed.Schemas, qt.HasLen, 0)
	c.Assert(parsedExtensions(c, parsed), qt.DeepEquals, want)
}

func TestRenderExtensionInstallationSchemaRoundTrip(t *testing.T) {
	c := qt.New(t)
	pgcrypto := pgextension.DesiredExtension{Schema: "Extension Store", IfNotExists: true, Version: "1.3"}
	db := declaring(func() *schemamodel.Database { return &schemamodel.Database{} }, "pgcrypto", pgcrypto)
	want := map[string]pgextension.DesiredExtension{"pgcrypto": pgcrypto}

	rendered, err := atlashclrender.Render(db, atlashclrender.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil)
	c.Assert(string(rendered.Data), qt.Contains, `schema "Extension Store" {`)
	c.Assert(string(rendered.Data), qt.Contains, `schema = schema["Extension Store"]`)

	parsed, err := atlashcl.ParseWithOptions(t.Context(), rendered.Data, "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil, qt.Commentf("rendered HCL:\n%s", rendered.Data))
	c.Assert(parsedExtensions(c, parsed), qt.DeepEquals, want)
}

func TestRenderExtensionWhitespaceOnlyInstallationSchemaRoundTrip(t *testing.T) {
	c := qt.New(t)
	pgcrypto := pgextension.DesiredExtension{Schema: " "}
	db := declaring(func() *schemamodel.Database { return &schemamodel.Database{} }, "pgcrypto", pgcrypto)
	want := map[string]pgextension.DesiredExtension{"pgcrypto": pgcrypto}

	rendered, err := atlashclrender.Render(db, atlashclrender.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil)
	c.Assert(string(rendered.Data), qt.Contains, `schema " " {`)
	c.Assert(string(rendered.Data), qt.Contains, `schema = schema[" "]`)

	parsed, err := atlashcl.ParseWithOptions(t.Context(), rendered.Data, "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil, qt.Commentf("rendered HCL:\n%s", rendered.Data))
	c.Assert(parsedExtensions(c, parsed), qt.DeepEquals, want)
}

func TestRenderPrimaryKeyColumnIsNotNullable(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{
			StructName: "User",
			Name:       "users",
			PrimaryKey: []string{"id"},
		}},
		Fields: []schemamodel.Field{{
			StructName: "User",
			Name:       "id",
			Type:       "BIGINT",
			Nullable:   true,
		}},
	}

	rendered, err := atlashclrender.Render(db, atlashclrender.Options{HCL: builtintest.Runtime().HCL()})

	c.Assert(err, qt.IsNil)
	c.Assert(string(rendered.Data), qt.Not(qt.Contains), "null = true")
	parsed, err := atlashcl.ParseWithOptions(t.Context(), rendered.Data, "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil)
	c.Assert(parsed.Fields, qt.HasLen, 1)
	c.Assert(parsed.Fields[0].Nullable, qt.IsFalse)
}

// A ClickHouse key does not make a column NOT NULL by itself: a column the
// sorting key reads inside ifNull is read back nullable and marked
// is_in_primary_key, and the document keeps null = true for it, so a schema
// inspect writes compares unchanged against the table it came from.
func TestRenderClickHouseKeyColumnKeepsItsNullability(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Event", Name: "events"}},
		Fields: []schemamodel.Field{
			{StructName: "Event", Name: "id", Type: "Int32", Primary: true},
			{StructName: "Event", Name: "d", Type: "Nullable(Date)", Nullable: true, Primary: true},
		},
	}

	rendered, err := atlashclrender.Render(db, atlashclrender.Options{HCL: builtintest.Runtime().HCL(), Dialect: "clickhouse"})

	c.Assert(err, qt.IsNil)
	parsed, err := atlashcl.ParseWithOptions(t.Context(), rendered.Data, "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil, qt.Commentf("rendered HCL:\n%s", rendered.Data))
	c.Assert(parsed.Fields, qt.HasLen, 2)
	c.Assert(parsed.Fields[0].Nullable, qt.IsFalse)
	c.Assert(parsed.Fields[1].Nullable, qt.IsTrue)
}

func TestRenderTablesIndexesConstraintsAndDiagnostics(t *testing.T) {
	c := qt.New(t)
	falseValue := false
	db := &schemamodel.Database{
		Schemas: []schemamodel.Schema{{Name: "auth", Comment: "Authentication objects"}},
		Enums:   []schemamodel.Enum{{Name: "enum_user_status", Values: []string{"active", "disabled"}}},
		Tables: []schemamodel.Table{
			{StructName: "Account", Name: "accounts", Schema: "auth", PrimaryKey: []string{"id"}},
			{StructName: "Team", Name: "teams", Schema: "auth", PrimaryKey: []string{"id"}},
			{StructName: "User", Name: "users", Schema: "auth", Comment: "User accounts"},
		},
		Fields: []schemamodel.Field{
			{StructName: "Account", FieldName: "ID", Name: "id", Type: "SERIAL", Primary: true},
			{StructName: "Team", FieldName: "ID", Name: "id", Type: "SERIAL", Primary: true},
			{StructName: "User", FieldName: "ID", Name: "id", Type: "SERIAL", Primary: true},
			{StructName: "User", FieldName: "AccountID", Name: "account_id", Type: "INTEGER", Foreign: "auth.accounts(id)", ForeignKeyName: "users_account_fk", OnDelete: "CASCADE"},
			{StructName: "User", FieldName: "TeamID", Name: "team_id", Type: "INTEGER", Foreign: "auth.teams(id)", OnUpdate: "CASCADE"},
			{StructName: "User", FieldName: "Status", Name: "status", Type: "enum_user_status", Default: "active", DefaultSet: true},
			{StructName: "User", FieldName: "CreatedAt", Name: "created_at", Type: "TIMESTAMP", DefaultExpr: "CURRENT_TIMESTAMP", Check: "created_at IS NOT NULL"},
		},
		Indexes: []schemamodel.Index{{
			StructName:     "User",
			TableName:      "auth.users",
			Name:           "users_status_idx",
			Fields:         []string{"status"},
			Unique:         true,
			NullsDistinct:  &falseValue,
			IncludeColumns: []string{"created_at"},
		}},
		Constraints: []schemamodel.Constraint{
			{StructName: "User", Name: "users_status_check", Type: "CHECK", Table: "auth.users", CheckExpression: "status <> ''"},
			{StructName: "User", Name: "users_email_key", Type: "UNIQUE", Table: "auth.users", Columns: []string{"account_id"}, IncludeColumns: []string{"created_at"}, NullsDistinct: &falseValue},
			{StructName: "User", Name: "users_account_fk", Type: "FOREIGN KEY", Table: "auth.users", Columns: []string{"account_id"}, ForeignTable: "auth.accounts", ForeignColumn: "id", OnDelete: "CASCADE"},
		},
		Functions: []schemamodel.Function{{Name: "set_tenant_context", Body: "BEGIN END;"}},
	}
	schemamodel.Finalize(db)

	first, err := atlashclrender.Render(db, atlashclrender.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil)
	second, err := atlashclrender.Render(db, atlashclrender.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil)
	c.Assert(string(first.Data), qt.Equals, string(second.Data))
	c.Assert(string(first.Data), qt.Contains, `schema "auth"`)
	c.Assert(string(first.Data), qt.Contains, `table "users"`)
	c.Assert(string(first.Data), qt.Contains, `default = sql("CURRENT_TIMESTAMP")`)
	c.Assert(string(first.Data), qt.Contains, `foreign_key "users_account_fk"`)
	c.Assert(string(first.Data), qt.Contains, `check "users_status_check"`)
	c.Assert(string(first.Data), qt.Contains, `unique "users_email_key"`)
	c.Assert(string(first.Data), qt.Contains, `foreign_key "fk_users_team_id"`)
	c.Assert(string(first.Data), qt.Contains, `check = "created_at IS NOT NULL"`)
	c.Assert(string(first.Data), qt.Contains, `include = [column.created_at]`)
	c.Assert(string(first.Data), qt.Contains, `nulls_distinct = false`)
	c.Assert(string(first.Data), qt.Contains, `function "set_tenant_context"`)
	c.Assert(strings.Count(string(first.Data), `foreign_key "users_account_fk"`), qt.Equals, 1)
	c.Assert(first.Diagnostics, qt.HasLen, 0)

	parsed, err := atlashcl.ParseWithOptions(t.Context(), first.Data, "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil, qt.Commentf("rendered HCL:\n%s", string(first.Data)))
	c.Assert(parsed.Tables, qt.HasLen, 3)
	c.Assert(parsed.Enums, qt.HasLen, 1)
	c.Assert(parsed.Constraints, qt.HasLen, 2)
	c.Assert(parsed.Functions, qt.HasLen, 1)
	c.Assert(constraintByName(parsed.Constraints, "users_email_key").IncludeColumns, qt.DeepEquals, []string{"created_at"})
	// `accounts`, not `auth.accounts`: the reference names the `accounts` block,
	// which the same document declares in `auth`, so the schema is written once
	// on that block instead of on every reference to it. The declaring table is
	// in `auth` too, which is what makes the short name unambiguous to every
	// reader of this IR -- tablelookup.ResolveReference, the one the DDL path
	// calls, resolves it to `auth.accounts` from these same tables. Only a
	// reference the document cannot resolve keeps its schema; see
	// TestRenderKeepsQualifiedReferenceWhenTargetTableIsAbsent.
	c.Assert(fieldByName(parsed.Fields, "account_id").Foreign, qt.Equals, "accounts(id)")
	c.Assert(fieldByName(parsed.Fields, "account_id").ForeignKeyName, qt.Equals, "users_account_fk")
	c.Assert(fieldByName(parsed.Fields, "team_id").Foreign, qt.Equals, "teams(id)")
	c.Assert(fieldByName(parsed.Fields, "team_id").OnUpdate, qt.Equals, "CASCADE")
}

func TestRender_ExplicitTableReferencePreservesStructuralIdentity(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "Literal", Name: "tenant.data"},
			{StructName: "Qualified", Schema: "tenant", Name: "data"},
		},
		Fields: []schemamodel.Field{
			{StructName: "Literal", Name: "literal_id", Type: "INTEGER"},
			{StructName: "Qualified", Name: "qualified_id", Type: "INTEGER"},
		},
		Indexes: []schemamodel.Index{
			{
				StructName: "Literal",
				Name:       "literal_lookup",
				TableName:  `"tenant.data"`,
				Fields:     []string{"literal_id"},
			},
			{
				StructName: "Literal",
				Name:       "qualified_lookup",
				TableName:  "tenant.data",
				Fields:     []string{"qualified_id"},
			},
		},
		Constraints: []schemamodel.Constraint{
			{
				StructName:    "Literal",
				Name:          "literal_self_fk",
				Type:          "FOREIGN KEY",
				Table:         `"tenant.data"`,
				Columns:       []string{"literal_id"},
				ForeignTable:  `"tenant.data"`,
				ForeignColumn: "literal_id",
			},
			{
				StructName:    "Qualified",
				Name:          "qualified_self_fk",
				Type:          "FOREIGN KEY",
				Table:         "tenant.data",
				Columns:       []string{"qualified_id"},
				ForeignTable:  "tenant.data",
				ForeignColumn: "qualified_id",
			},
		},
		Triggers: []schemamodel.Trigger{
			{
				Name:    "literal_trigger",
				Table:   `"tenant.data"`,
				Timing:  "AFTER",
				Event:   "INSERT",
				ForEach: "ROW",
				Body:    "SELECT 1",
			},
			{
				Name:    "qualified_trigger",
				Table:   "tenant.data",
				Timing:  "AFTER",
				Event:   "INSERT",
				ForEach: "ROW",
				Body:    "SELECT 1",
			},
		},
		Functions: []schemamodel.Function{
			{Name: `"tenant.data"`, Returns: "integer", Language: "sql", Body: "SELECT 1"},
			{Name: "tenant.data", Returns: "integer", Language: "sql", Body: "SELECT 1"},
		},
		Views: []schemamodel.View{
			{Name: `"tenant.data"`, Body: "SELECT 1"},
			{Name: "tenant.data", Body: "SELECT 1"},
		},
		MaterializedViews: []schemamodel.MaterializedView{
			{Name: `"tenant.data"`, Body: "SELECT 1"},
			{Name: "tenant.data", Body: "SELECT 1"},
		},
	}

	rendered, err := atlashclrender.Render(db, atlashclrender.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil)
	parsed, err := atlashcl.ParseWithOptions(t.Context(), rendered.Data, "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil, qt.Commentf("rendered HCL:\n%s", string(rendered.Data)))

	c.Assert(parsed.Tables, qt.HasLen, 2)
	c.Assert(parsed.Tables[0].QualifiedName(), qt.Equals, `"tenant.data"`)
	c.Assert(parsed.Tables[1].QualifiedName(), qt.Equals, "tenant.data")
	c.Assert(parsed.Fields, qt.HasLen, 2)
	c.Assert(parsed.Fields[0].StructName, qt.Equals, `"tenant.data"`)
	c.Assert(parsed.Fields[1].StructName, qt.Equals, "tenant.data")
	c.Assert(parsed.Indexes, qt.HasLen, 2)
	c.Assert(parsed.Indexes[0].TableName, qt.Equals, `"tenant.data"`)
	c.Assert(parsed.Indexes[1].TableName, qt.Equals, "tenant.data")
	// The two identities stay apart, which is what this test is for. The literal
	// name keeps its quotes and its dot -- it is one name, not a qualification,
	// and nothing shortens it. The qualified one loses the schema from the
	// REFERENCE, because the `data` block the document declares carries it and
	// the declaring table is in `tenant` as well; what it must not do is come
	// back looking like the literal one.
	c.Assert(fieldByName(parsed.Fields, "literal_id").Foreign, qt.Equals, `"tenant.data"(literal_id)`)
	c.Assert(fieldByName(parsed.Fields, "qualified_id").Foreign, qt.Equals, "data(qualified_id)")
	c.Assert(parsed.Triggers, qt.HasLen, 2)
	c.Assert(parsed.Triggers[0].Table, qt.Equals, `"tenant.data"`)
	c.Assert(parsed.Triggers[1].Table, qt.Equals, "tenant.data")
	c.Assert(parsed.Functions, qt.HasLen, 2)
	c.Assert(parsed.Functions[0].Name, qt.Equals, `"tenant.data"`)
	c.Assert(parsed.Functions[1].Name, qt.Equals, "tenant.data")
	c.Assert(parsed.Views, qt.HasLen, 2)
	c.Assert(parsed.Views[0].Name, qt.Equals, `"tenant.data"`)
	c.Assert(parsed.Views[1].Name, qt.Equals, "tenant.data")
	c.Assert(parsed.MaterializedViews, qt.HasLen, 2)
	c.Assert(parsed.MaterializedViews[0].Name, qt.Equals, `"tenant.data"`)
	c.Assert(parsed.MaterializedViews[1].Name, qt.Equals, "tenant.data")
}

func TestRenderFixture023SchemaObjectsRoundTrip(t *testing.T) {
	c := qt.New(t)
	db, err := goschema.ParseDir(builtintest.Annotations(), "../../integration/internal/fixtures/entities/023-go-annotations-objects")
	c.Assert(err, qt.IsNil)

	rendered, err := atlashclrender.Render(db, atlashclrender.Options{HCL: builtintest.Runtime().HCL()})

	c.Assert(err, qt.IsNil)
	hcl := string(rendered.Data)
	c.Assert(hcl, qt.Contains, `extension "pg_trgm"`)
	c.Assert(hcl, qt.Contains, `role "fixture_app_user"`)
	c.Assert(hcl, qt.Contains, `row_security {`)
	c.Assert(hcl, qt.Contains, `function "get_fixture_tenant_id"`)
	c.Assert(hcl, qt.Contains, `view "active_users"`)
	c.Assert(hcl, qt.Contains, `materialized "user_stats"`)
	c.Assert(hcl, qt.Contains, `trigger "users_set_updated_at"`)
	c.Assert(hcl, qt.Contains, `policy "users_tenant_policy"`)
	c.Assert(hcl, qt.Contains, `permission {`)
	c.Assert(diagnosticPaths(rendered.Diagnostics), qt.HasLen, 0)

	parsed, err := atlashcl.ParseWithOptions(t.Context(), rendered.Data, "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil, qt.Commentf("rendered HCL:\n%s", hcl))
	c.Assert(parsedExtensions(c, parsed), qt.DeepEquals, map[string]pgextension.DesiredExtension{
		"pg_trgm": {IfNotExists: true, Comment: "Fixture extension"},
	})
	c.Assert(parsed.Sequences, qt.HasLen, 1)
	c.Assert(parsed.Sequences[0].Name, qt.Equals, "fixture_order_seq")
	for kind, name := range map[schemaext.Kind]string{pgtype.DomainKind: "fixture_email", pgtype.CompositeKind: "fixture_address", pgtype.RangeKind: "fixture_floatrange"} {
		types := must.Must(parsed.FeatureObjects.Select(func(ref objectidentity.ID) bool { return ref.Kind == objectidentity.Kind(kind) }).All())
		c.Assert(types, qt.HasLen, 1)
		c.Assert(types[0].Ref.Name.Source, qt.Equals, name)
	}
	c.Assert(parsed.Functions, qt.HasLen, 1)
	c.Assert(parsed.Functions[0].Name, qt.Equals, "get_fixture_tenant_id")
	c.Assert(parsed.Functions[0].Returns, qt.Equals, "text")
	c.Assert(parsed.Functions[0].Language, qt.Equals, "sql")
	c.Assert(parsed.Functions[0].Body, qt.Equals, "SELECT current_setting('app.tenant_id', true)")
	c.Assert(parsed.Views, qt.HasLen, 1)
	c.Assert(parsed.Views[0].Name, qt.Equals, "active_users")
	c.Assert(parsed.Views[0].Body, qt.Equals, "SELECT id, email FROM users WHERE deleted_at IS NULL")
	c.Assert(parsed.MaterializedViews, qt.HasLen, 1)
	c.Assert(parsed.MaterializedViews[0].Name, qt.Equals, "user_stats")
	c.Assert(parsed.MaterializedViews[0].Body, qt.Equals, "SELECT COUNT(*) as cnt FROM users")
	c.Assert(parsed.Triggers, qt.HasLen, 1)
	c.Assert(parsed.Triggers[0].Name, qt.Equals, "users_set_updated_at")
	c.Assert(parsed.Triggers[0].Table, qt.Equals, "users")
	c.Assert(parsed.Triggers[0].Timing, qt.Equals, "BEFORE")
	c.Assert(parsed.Triggers[0].Event, qt.Equals, "UPDATE")
	c.Assert(parsed.Triggers[0].ForEach, qt.Equals, "ROW")
	c.Assert(parsed.Triggers[0].Body, qt.Equals, "NEW.updated_at = NOW(); RETURN NEW;")
	policies := ownerPolicies(c, parsed)
	c.Assert(policies, qt.HasLen, 1)
	policy := policies["public.users.users_tenant_policy"]
	c.Assert(policy.Command, qt.Equals, pgpolicy.CommandSelect)
	c.Assert(policy.Roles, qt.DeepEquals, []pgpolicy.RoleSelector{{Name: "fixture_app_user"}})
	c.Assert(*policy.Using, qt.Equals, "get_fixture_tenant_id() IS NOT NULL")
	c.Assert(slices.Collect(maps.Keys(ownerSwitches(c, parsed))), qt.DeepEquals, []string{"users"})
	c.Assert(ownerSwitches(c, parsed)["users"].Comment, qt.Equals, "Enable RLS for fixture users")
	c.Assert(parsed.Roles, qt.HasLen, 1)
	c.Assert(parsed.Roles[0].Name, qt.Equals, "fixture_app_user")
	c.Assert(parsed.Roles[0].Inherit, qt.IsTrue)
	c.Assert(parsed.Grants, qt.HasLen, 4)
	c.Assert(parsed.ManagedData, qt.HasLen, 1)
	c.Assert(parsed.ManagedData[0].Table, qt.Equals, "users")
}

func TestRenderPreservesSensitiveAndComplexValuesWhileReportingInvalidObjects(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "User", Name: "users"}},
		Roles:  []schemamodel.Role{{Name: "app_user", Password: "secret"}},
		Functions: []schemamodel.Function{{
			Name:       "filter_user",
			Parameters: "OUT tenant_id text",
			Returns:    "text",
			Language:   "sql",
			Body:       "SELECT tenant_id",
		}},
		MaterializedViews: []schemamodel.MaterializedView{{
			Name: "user_stats",
			Body: "SELECT count(*) FROM users",
		}},
		Triggers: []schemamodel.Trigger{{
			Name:   "bad_event",
			Table:  "users",
			Timing: "BEFORE",
			Event:  "ALTER",
			Body:   "RETURN NEW;",
		}},
		Grants: []schemamodel.Grant{{Role: "app_user", Privileges: []string{"SELECT"}}},
	}

	rendered, err := atlashclrender.Render(db, atlashclrender.Options{HCL: builtintest.Runtime().HCL()})

	c.Assert(err, qt.IsNil)
	c.Assert(diagnosticPaths(rendered.Diagnostics), qt.DeepEquals, []string{
		`roles["app_user"].password`,
		`triggers["users"]["bad_event"]`,
		"grants.app_user",
	})
	parsed, err := atlashcl.ParseWithOptions(t.Context(), rendered.Data, "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil, qt.Commentf("rendered HCL:\n%s", string(rendered.Data)))
	c.Assert(parsed.Roles, qt.HasLen, 1)
	// The password is written as the variable it is read from, never the
	// value (ADR 0071), and reads back as that reference.
	c.Assert(parsed.Roles[0].Password, qt.Equals, "$PTAH_SECRET_PASSWORD_APP_USER")
	c.Assert(string(rendered.Data), qt.Not(qt.Contains), `"secret"`)
	c.Assert(parsed.Functions, qt.HasLen, 1)
	c.Assert(parsed.Functions[0].Parameters, qt.Equals, "out tenant_id text")
}

func TestRenderPreservesTableChecksAndManagedDataWhileReportingOrphans(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{
			StructName: "User",
			Name:       "users",
			Checks:     []string{"id > 0"},
		}},
		ManagedData: []schemamodel.ManagedData{{
			StructName: "User",
			Table:      "users",
			Keys:       []string{"id"},
			File:       "users.yaml",
		}},
		Indexes: []schemamodel.Index{{
			Name:      "missing_table_idx",
			TableName: "missing",
			Fields:    []string{"id"},
		}},
		Constraints: []schemamodel.Constraint{{
			Name:    "missing_table_check",
			Table:   "missing",
			Type:    "CHECK",
			Columns: []string{"id"},
		}},
	}

	rendered, err := atlashclrender.Render(db, atlashclrender.Options{HCL: builtintest.Runtime().HCL()})

	c.Assert(err, qt.IsNil)
	c.Assert(rendered.Diagnostics, qt.DeepEquals, []atlashclrender.Diagnostic{
		{
			Severity: atlashclrender.SeverityWarning,
			Path:     "index missing_table_idx",
			Message:  "index cannot be rendered because the target table is absent from the exported schema",
		},
		{
			Severity: atlashclrender.SeverityWarning,
			Path:     "constraint missing_table_check",
			Message:  "constraint cannot be rendered because the target table is absent from the exported schema",
		},
	})
	parsed, err := atlashcl.ParseWithOptions(t.Context(), rendered.Data, "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil, qt.Commentf("rendered HCL:\n%s", string(rendered.Data)))
	c.Assert(parsed.Tables, qt.HasLen, 1)
	c.Assert(parsed.Tables[0].Checks, qt.DeepEquals, []string{"id > 0"})
	c.Assert(parsed.ManagedData, qt.HasLen, 1)
	c.Assert(parsed.ManagedData[0].Keys, qt.DeepEquals, []string{"id"})
	c.Assert(parsed.ManagedData[0].File, qt.Equals, "users.yaml")
}

// TestRenderMaterializedViewRoundTripCarriesNoRefreshStrategy is the round trip
// for a document that carries no refresh strategy.
//
// Ptah writes none, and its own parser refuses one, so this
// asserts the pair agrees: what the renderer emits is a document the parser
// takes. A renderer that still wrote the attribute would fail here on the
// PARSE, not on the substring -- which is the stronger of the two checks
// (stokaro/ptah#1625).
func TestRenderMaterializedViewRoundTripCarriesNoRefreshStrategy(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		MaterializedViews: []schemamodel.MaterializedView{{
			Name: "user_stats",
			Body: "SELECT count(*) FROM users",
		}},
	}

	rendered, err := atlashclrender.Render(db, atlashclrender.Options{HCL: builtintest.Runtime().HCL()})

	c.Assert(err, qt.IsNil)
	c.Assert(diagnosticPaths(rendered.Diagnostics), qt.HasLen, 0)
	hcl := string(rendered.Data)
	c.Assert(hcl, qt.Not(qt.Contains), "refresh_strategy")

	parsed, err := atlashcl.ParseWithOptions(t.Context(), rendered.Data, "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil, qt.Commentf("rendered HCL:\n%s", hcl))
	c.Assert(parsed.MaterializedViews, qt.HasLen, 1)
	c.Assert(parsed.MaterializedViews[0].Body, qt.Equals, "SELECT count(*) FROM users")
}

func TestRenderMaterializedViewOmitsTheRetiredAttribute(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		MaterializedViews: []schemamodel.MaterializedView{{
			Name: "user_stats",
			Body: "SELECT count(*) FROM users",
		}},
	}

	rendered, err := atlashclrender.Render(db, atlashclrender.Options{HCL: builtintest.Runtime().HCL()})

	c.Assert(err, qt.IsNil)
	c.Assert(diagnosticPaths(rendered.Diagnostics), qt.HasLen, 0)
	c.Assert(string(rendered.Data), qt.Not(qt.Contains), "refresh_strategy")
}

func TestRenderIndexCommentRoundTrip(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "User", Name: "users"}},
		Fields: []schemamodel.Field{{StructName: "User", FieldName: "Email", Name: "email", Type: "text"}},
		Indexes: []schemamodel.Index{{
			StructName: "User",
			TableName:  "users",
			Name:       "idx_users_email",
			Fields:     []string{"email"},
			Comment:    "lookup by email",
		}},
	}
	schemamodel.Finalize(db)

	rendered, err := atlashclrender.Render(db, atlashclrender.Options{HCL: builtintest.Runtime().HCL()})

	c.Assert(err, qt.IsNil)
	c.Assert(diagnosticPaths(rendered.Diagnostics), qt.HasLen, 0)
	hcl := string(rendered.Data)
	c.Assert(hcl, qt.Contains, `comment = "lookup by email"`)

	parsed, err := atlashcl.ParseWithOptions(t.Context(), rendered.Data, "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil, qt.Commentf("rendered HCL:\n%s", hcl))
	c.Assert(parsed.Indexes, qt.HasLen, 1)
	c.Assert(parsed.Indexes[0].Comment, qt.Equals, "lookup by email")
}

func TestRenderIndexGranularityRoundTrip(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Event", Name: "events"}},
		Fields: []schemamodel.Field{{StructName: "Event", FieldName: "Payload", Name: "payload", Type: "String"}},
		Indexes: []schemamodel.Index{{
			StructName: "Event",
			TableName:  "events",
			Name:       "idx_events_payload",
			Fields:     []string{"payload"},
			Type:       "bloom_filter",
			Overrides:  map[string]map[string]string{"clickhouse": {"granularity": "64"}},
		}},
	}
	schemamodel.Finalize(db)

	rendered, err := atlashclrender.Render(db, atlashclrender.Options{HCL: builtintest.Runtime().HCL()})

	c.Assert(err, qt.IsNil)
	c.Assert(diagnosticPaths(rendered.Diagnostics), qt.HasLen, 0)
	hcl := string(rendered.Data)
	c.Assert(hcl, qt.Contains, `override "granularity"`)
	c.Assert(hcl, qt.Not(qt.Contains), `granularity =`)

	parsed, err := atlashcl.ParseWithOptions(t.Context(), rendered.Data, "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil, qt.Commentf("rendered HCL:\n%s", hcl))
	c.Assert(parsed.Indexes, qt.HasLen, 1)
	c.Assert(parsed.Indexes[0].Overrides, qt.DeepEquals, db.Indexes[0].Overrides)
}

func TestRenderIndexZeroGranularityOmitsAttribute(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Event", Name: "events"}},
		Fields: []schemamodel.Field{{StructName: "Event", FieldName: "Payload", Name: "payload", Type: "String"}},
		Indexes: []schemamodel.Index{{
			StructName: "Event",
			TableName:  "events",
			Name:       "idx_events_payload",
			Fields:     []string{"payload"},
		}},
	}
	schemamodel.Finalize(db)

	rendered, err := atlashclrender.Render(db, atlashclrender.Options{HCL: builtintest.Runtime().HCL()})

	c.Assert(err, qt.IsNil)
	c.Assert(diagnosticPaths(rendered.Diagnostics), qt.HasLen, 0)
	c.Assert(string(rendered.Data), qt.Not(qt.Contains), "granularity")
}

func TestRenderColumnParityExtensionsRoundTrip(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Enums: []schemamodel.Enum{{
			Name:   "enum_user_status",
			Values: []string{"active", "disabled"},
		}},
		Tables: []schemamodel.Table{{
			StructName: "User",
			Name:       "users",
			Overrides: map[string]map[string]string{
				"mysql": {"engine": "InnoDB"},
			},
		}},
		Fields: []schemamodel.Field{
			{
				StructName: "User",
				FieldName:  "ID",
				Name:       "id",
				Type:       "SERIAL",
				Primary:    true,
				Overrides: map[string]map[string]string{
					"mysql": {"type": "INT AUTO_INCREMENT"},
				},
			},
			{
				StructName: "User",
				FieldName:  "Status",
				Name:       "status",
				Type:       "enum_user_status",
				Enum:       []string{"active", "disabled"},
			},
		},
	}

	rendered, err := atlashclrender.Render(db, atlashclrender.Options{HCL: builtintest.Runtime().HCL()})

	c.Assert(err, qt.IsNil)
	c.Assert(diagnosticPaths(rendered.Diagnostics), qt.HasLen, 0)
	c.Assert(string(rendered.Data), qt.Contains, `table "users"`)
	c.Assert(string(rendered.Data), qt.Contains, `column "id"`)
	parsed, err := atlashcl.ParseWithOptions(t.Context(), rendered.Data, "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil, qt.Commentf("rendered HCL:\n%s", string(rendered.Data)))
	c.Assert(parsed.Tables, qt.HasLen, 1)
	c.Assert(parsed.Tables[0].Overrides, qt.DeepEquals, db.Tables[0].Overrides)
	c.Assert(parsed.Fields, qt.HasLen, 2)
	c.Assert(parsed.Fields[0].Overrides, qt.DeepEquals, db.Fields[0].Overrides)
	c.Assert(parsed.Fields[1].Enum, qt.DeepEquals, db.Fields[1].Enum)
}

func TestRenderStringTemplateIntroducersRoundTrip(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{
			StructName: "Template",
			Name:       "templates",
			Comment:    "literal ${tenant} and %{if enabled}",
		}},
		Fields: []schemamodel.Field{{
			StructName: "Template",
			FieldName:  "Body",
			Name:       "body",
			Type:       "TEXT",
			Default:    "${literal}",
			DefaultSet: true,
		}},
		Roles: []schemamodel.Role{{Name: "role${literal}"}},
		Grants: []schemamodel.Grant{{
			Role:       "role${literal}",
			Privileges: []string{"SELECT"},
			OnTable:    "templates",
		}},
	}

	rendered, err := atlashclrender.Render(db, atlashclrender.Options{HCL: builtintest.Runtime().HCL()})

	c.Assert(err, qt.IsNil)
	c.Assert(rendered.Diagnostics, qt.HasLen, 0)
	c.Assert(string(rendered.Data), qt.Contains, `$${tenant}`)
	c.Assert(string(rendered.Data), qt.Contains, `%%{if enabled}`)
	c.Assert(string(rendered.Data), qt.Contains, `$${literal}`)
	parsed, err := atlashcl.ParseWithOptions(t.Context(), rendered.Data, "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil)
	c.Assert(parsed.Tables[0].Comment, qt.Equals, db.Tables[0].Comment)
	c.Assert(parsed.Fields[0].Default, qt.Equals, db.Fields[0].Default)
	c.Assert(parsed.Roles[0].Name, qt.Equals, db.Roles[0].Name)
	c.Assert(parsed.Grants[0].Role, qt.Equals, db.Grants[0].Role)
}

func TestRenderQuotedIdentifiersRoundTrip(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Schemas: []schemamodel.Schema{{Name: "tenant.data"}},
		Tables: []schemamodel.Table{{
			StructName: "Record",
			Name:       "user-records",
			Schema:     "tenant.data",
			PrimaryKey: []string{"tenant-id"},
		}},
		Fields: []schemamodel.Field{
			{StructName: "Record", FieldName: "TenantID", Name: "tenant-id", Type: "TEXT"},
			{StructName: "Record", FieldName: "DisplayName", Name: "display.name", Type: "TEXT"},
		},
		Indexes: []schemamodel.Index{{
			StructName: "Record",
			Name:       "display-name-index",
			Fields:     []string{"display.name"},
		}},
	}

	rendered, err := atlashclrender.Render(db, atlashclrender.Options{HCL: builtintest.Runtime().HCL()})

	c.Assert(err, qt.IsNil)
	c.Assert(rendered.Diagnostics, qt.HasLen, 0)
	hcl := string(rendered.Data)
	c.Assert(hcl, qt.Contains, `schema["tenant.data"]`)
	c.Assert(hcl, qt.Contains, `column["tenant-id"]`)
	c.Assert(hcl, qt.Contains, `column["display.name"]`)
	parsed, err := atlashcl.ParseWithOptions(t.Context(), rendered.Data, "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil)
	c.Assert(parsed.Tables[0].Schema, qt.Equals, "tenant.data")
	c.Assert(parsed.Tables[0].PrimaryKey, qt.DeepEquals, []string{"tenant-id"})
	c.Assert(parsed.Indexes[0].Fields, qt.DeepEquals, []string{"display.name"})
}

func TestRenderPreservesQualifiedTargetsAndRoleInheritance(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Schemas: []schemamodel.Schema{{Name: "auth"}},
		Tables:  []schemamodel.Table{{StructName: "User", Name: "users", Schema: "auth"}},
		Roles: []schemamodel.Role{
			{Name: "inheriting", Inherit: true},
			{Name: "isolated", Inherit: false},
		},
		Triggers: []schemamodel.Trigger{{
			Name:    "users_touch",
			Table:   "auth.users",
			Timing:  "BEFORE",
			Event:   "UPDATE",
			ForEach: "ROW",
			Body:    "RETURN NEW;",
		}},
		RLSPolicies: []schemamodel.RLSPolicy{{
			Name:            "users_policy",
			Table:           "auth.users",
			PolicyFor:       "SELECT",
			ToRoles:         "isolated",
			UsingExpression: "true",
		}},
		Grants: []schemamodel.Grant{{
			Role:       "isolated",
			Privileges: []string{"SELECT"},
			OnTable:    "auth.users",
		}},
	}
	schemamodel.Finalize(db)

	rendered, err := atlashclrender.Render(db, atlashclrender.Options{HCL: builtintest.Runtime().HCL()})

	c.Assert(err, qt.IsNil)
	hcl := string(rendered.Data)
	c.Assert(hcl, qt.Contains, `inherit = true`)
	c.Assert(hcl, qt.Contains, `inherit = false`)
	// The reference names the `users` block, which this document declares, and a
	// block is named by its label alone. `table.auth.users` is what the pinned
	// Atlas community binary v1.3.0 refuses with `Unsupported attribute; This
	// object does not have an attribute named "auth"` -- measured with the
	// target in the SAME schema as the referring table too, so this is not a
	// cross-schema special case. What has to survive is the IR below, and it
	// does: the schema is written on the table block and read back off it.
	c.Assert(hcl, qt.Contains, `on = table.users`)
	c.Assert(hcl, qt.Contains, `for = table.users`)
	c.Assert(hcl, qt.Contains, `table "users" {`)
	c.Assert(hcl, qt.Contains, `schema = schema.auth`)
	parsed, err := atlashcl.ParseWithOptions(t.Context(), rendered.Data, "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil, qt.Commentf("rendered HCL:\n%s", hcl))
	c.Assert(roleByName(parsed.Roles, "inheriting").Inherit, qt.IsTrue)
	c.Assert(roleByName(parsed.Roles, "isolated").Inherit, qt.IsFalse)
	c.Assert(parsed.Triggers[0].Table, qt.Equals, "auth.users")
	c.Assert(slices.Collect(maps.Keys(ownerPolicies(c, parsed))), qt.DeepEquals, []string{"auth.users.users_policy"})
	c.Assert(parsed.Grants[0].OnTable, qt.Equals, "auth.users")
}

func TestRenderSkipsIncompleteObjectsWithDiagnostics(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Functions:         []schemamodel.Function{{Name: "missing_body"}},
		Views:             []schemamodel.View{{Name: "missing_body"}},
		MaterializedViews: []schemamodel.MaterializedView{{Name: "missing_body"}},
		Triggers:          []schemamodel.Trigger{{Name: "missing_table", Timing: "BEFORE", Event: "UPDATE", Body: "RETURN NEW;"}},
		RLSPolicies:       []schemamodel.RLSPolicy{{Name: "missing_table"}},
	}

	rendered, err := atlashclrender.Render(db, atlashclrender.Options{HCL: builtintest.Runtime().HCL()})

	c.Assert(err, qt.IsNil)
	c.Assert(diagnosticPaths(rendered.Diagnostics), qt.DeepEquals, []string{
		"functions.missing_body",
		"views.missing_body",
		"materialized_views.missing_body",
		`triggers[""]["missing_table"]`,
		"rls_policies.missing_table",
	})
	_, err = atlashcl.ParseWithOptions(t.Context(), rendered.Data, "schema.hcl", atlashcl.Options{HCL: builtintest.Runtime().HCL()})
	c.Assert(err, qt.IsNil, qt.Commentf("rendered HCL:\n%s", string(rendered.Data)))
}

func TestRenderCollapsesEmbeddedFieldsToConcreteColumns(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "User", Name: "users"}},
		Fields: []schemamodel.Field{
			{StructName: "User", FieldName: "CreatedAt", Name: "created_at", Type: "TIMESTAMP"},
			{StructName: "User", FieldName: "UpdatedAt", Name: "updated_at", Type: "TIMESTAMP"},
		},
		EmbeddedFields: []schemamodel.EmbeddedField{{StructName: "User", Mode: "inline", EmbeddedTypeName: "Timestamps"}},
	}

	result, err := atlashclrender.Render(db, atlashclrender.Options{HCL: builtintest.Runtime().HCL()})

	c.Assert(err, qt.IsNil)
	hcl := string(result.Data)
	c.Assert(hcl, qt.Contains, `column "created_at"`)
	c.Assert(hcl, qt.Contains, `column "updated_at"`)
	c.Assert(hcl, qt.Not(qt.Contains), "embedded")
}

func fieldByName(fields []schemamodel.Field, name string) schemamodel.Field {
	for _, field := range fields {
		if field.Name == name {
			return field
		}
	}
	return schemamodel.Field{}
}

func constraintByName(constraints []schemamodel.Constraint, name string) schemamodel.Constraint {
	for _, constraint := range constraints {
		if constraint.Name == name {
			return constraint
		}
	}
	return schemamodel.Constraint{}
}

func diagnosticPaths(diagnostics []atlashclrender.Diagnostic) []string {
	paths := make([]string, 0, len(diagnostics))
	for _, diagnostic := range diagnostics {
		paths = append(paths, diagnostic.Path)
	}
	return paths
}

func roleByName(roles []schemamodel.Role, name string) schemamodel.Role {
	for _, role := range roles {
		if role.Name == name {
			return role
		}
	}
	return schemamodel.Role{}
}

// TestRenderKeepsTheDeclaredColumnOrder pins that a document describes the
// table it was read from.
//
// The renderer sorted columns by name, so `schema inspect` wrote them
// alphabetically whatever order the table had, and replaying the document
// produced a different table: `SELECT *` returns columns in table order and a
// positional INSERT binds to it. Measured on SQLite against master at
// 96215166, a table read as `id, name, active` was written as
// `active, id, name` and replayed that way by the pinned community binary
// (stokaro/ptah#2085).
//
// The names are chosen so that source order and alphabetical order disagree in
// both directions: sorted they are active, id, name.
func TestRenderKeepsTheDeclaredColumnOrder(t *testing.T) {
	c := qt.New(t)
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Author", Name: "authors"}},
		Fields: []schemamodel.Field{
			{StructName: "Author", Name: "id", Type: "bigint", Primary: true},
			{StructName: "Author", Name: "name", Type: "text"},
			{StructName: "Author", Name: "active", Type: "boolean"},
		},
	}

	rendered, err := atlashclrender.Render(db, atlashclrender.Options{HCL: builtintest.Runtime().HCL()})

	c.Assert(err, qt.IsNil)
	c.Assert(columnOrder(string(rendered.Data)), qt.DeepEquals, []string{"id", "name", "active"})
}

// columnOrder returns the column names in the order the document writes them.
func columnOrder(rendered string) []string {
	names := make([]string, 0, 4)
	for line := range strings.SplitSeq(rendered, "\n") {
		trimmed := strings.TrimSpace(line)
		if !strings.HasPrefix(trimmed, `column "`) {
			continue
		}
		rest := trimmed[len(`column "`):]
		if name, _, found := strings.Cut(rest, `"`); found {
			names = append(names, name)
		}
	}
	return names
}

// parsedExtensions is the declaration of each extension a parsed document
// holds as the extension owner's objects, keyed by name.
func parsedExtensions(c *qt.C, db *schemamodel.Database) map[string]pgextension.DesiredExtension {
	c.Helper()
	extensions := make(map[string]pgextension.DesiredExtension)
	for _, name := range pgextension.Names(db.FeatureObjects) {
		object, _, err := db.FeatureObjects.Get(pgextension.Ref(name))
		c.Assert(err, qt.IsNil)
		extensions[name] = *object.Value.(*pgextension.DesiredExtension)
	}
	return extensions
}
