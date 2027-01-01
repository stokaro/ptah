package schemamodel_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/planner/dialects/postgres"
)

// tenantChain is a chain of four tables, each of which references the ones
// before it, and users references itself. The tables are declared against the
// order they have to be created in.
func tenantChain() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{
			{Name: "areas", StructName: "Area"},
			{Name: "locations", StructName: "Location"},
			{Name: "users", StructName: "User"},
			{Name: "tenants", StructName: "Tenant"},
		},
		Fields: []schemamodel.Field{
			{StructName: "Tenant", Name: "id", Type: "TEXT", Primary: true},
			{StructName: "User", Name: "id", Type: "TEXT", Primary: true},
			{StructName: "User", Name: "tenant_id", Type: "TEXT", Foreign: "tenants(id)", ForeignKeyName: "fk_entity_tenant"},
			{StructName: "User", Name: "user_id", Type: "TEXT", Foreign: "users(id)", ForeignKeyName: "fk_entity_user", Nullable: true},
			{StructName: "Location", Name: "id", Type: "TEXT", Primary: true},
			{StructName: "Location", Name: "tenant_id", Type: "TEXT", Foreign: "tenants(id)", ForeignKeyName: "fk_entity_tenant"},
			{StructName: "Location", Name: "user_id", Type: "TEXT", Foreign: "users(id)", ForeignKeyName: "fk_entity_user"},
			{StructName: "Area", Name: "id", Type: "TEXT", Primary: true},
			{StructName: "Area", Name: "tenant_id", Type: "TEXT", Foreign: "tenants(id)", ForeignKeyName: "fk_entity_tenant"},
			{StructName: "Area", Name: "user_id", Type: "TEXT", Foreign: "users(id)", ForeignKeyName: "fk_entity_user"},
			{StructName: "Area", Name: "location_id", Type: "TEXT", Foreign: "locations(id)", ForeignKeyName: "fk_area_location"},
		},
	}
}

func tableNames(database *schemamodel.Database) []string {
	names := make([]string, 0, len(database.Tables))
	for _, table := range database.Tables {
		names = append(names, table.Name)
	}
	return names
}

// A self-reference is kept apart from the dependencies, so a table that
// references itself still has a place in the order.
func TestFinalize_OrdersAChainWithASelfReference(t *testing.T) {
	c := qt.New(t)
	database := tenantChain()

	schemamodel.Finalize(database)

	c.Assert(database.SelfReferencingForeignKeys, qt.DeepEquals, map[string][]schemamodel.SelfReferencingFK{
		"users": {{FieldName: "user_id", Foreign: "users(id)", ForeignKeyName: "fk_entity_user"}},
	})
	c.Assert(database.Dependencies["tenants"], qt.HasLen, 0)
	c.Assert(database.Dependencies["users"], qt.DeepEquals, []string{"tenants"})
	c.Assert(database.Dependencies["locations"], qt.DeepEquals, []string{"tenants", "users"})
	c.Assert(database.Dependencies["areas"], qt.DeepEquals, []string{"tenants", "users", "locations"})
	c.Assert(tableNames(database), qt.DeepEquals, []string{"tenants", "users", "locations", "areas"})
}

// The planner creates the tables of the chain in the order of their references
// and adds every foreign key after them, the self-reference included. It orders
// them itself, whatever order the diff lists them in.
func TestPostgresPlan_CreatesAChainInOrder(t *testing.T) {
	c := qt.New(t)
	database := tenantChain()
	diff := &difftypes.SchemaDiff{
		TablesAdded: difftypes.TableCreationsFor(database, identifier.ForDialect("postgres"), tableNames(database)...),
	}

	nodes, err := (&postgres.Planner{}).GenerateMigrationAST(t.Context(), must.Must(builtin.New()), diff)
	c.Assert(err, qt.IsNil)
	renderer, err := builtin.NewRenderer("postgresql")
	c.Assert(err, qt.IsNil)
	heads := make([]string, 0, len(nodes))
	for _, node := range nodes {
		sql, err := renderer.Render(node)
		c.Assert(err, qt.IsNil)
		statement, _, _ := strings.Cut(strings.Join(strings.Fields(legacyRenderedSQL(sql)), " "), " (")
		heads = append(heads, statement)
	}

	c.Assert(heads[:4], qt.DeepEquals, []string{
		"CREATE TABLE tenants", "CREATE TABLE users", "CREATE TABLE locations", "CREATE TABLE areas",
	})
	c.Assert(heads[4:], qt.ContentEquals, []string{
		"ALTER TABLE users ADD CONSTRAINT fk_entity_tenant FOREIGN KEY",
		"ALTER TABLE users ADD CONSTRAINT fk_entity_user FOREIGN KEY",
		"ALTER TABLE locations ADD CONSTRAINT fk_entity_tenant FOREIGN KEY",
		"ALTER TABLE locations ADD CONSTRAINT fk_entity_user FOREIGN KEY",
		"ALTER TABLE areas ADD CONSTRAINT fk_entity_tenant FOREIGN KEY",
		"ALTER TABLE areas ADD CONSTRAINT fk_entity_user FOREIGN KEY",
		"ALTER TABLE areas ADD CONSTRAINT fk_area_location FOREIGN KEY",
	})
}

func TestFinalize_RecordsSeveralSelfReferencesOfOneTable(t *testing.T) {
	c := qt.New(t)
	database := &schemamodel.Database{
		Tables: []schemamodel.Table{{Name: "nodes", StructName: "Node"}},
		Fields: []schemamodel.Field{
			{StructName: "Node", Name: "id", Type: "TEXT", Primary: true},
			{StructName: "Node", Name: "parent_id", Type: "TEXT", Foreign: "nodes(id)", ForeignKeyName: "fk_nodes_parent", Nullable: true},
			{StructName: "Node", Name: "next_sibling_id", Type: "TEXT", Foreign: "nodes(id)", ForeignKeyName: "fk_nodes_next_sibling", Nullable: true},
		},
	}

	schemamodel.Finalize(database)

	c.Assert(database.SelfReferencingForeignKeys["nodes"], qt.ContentEquals, []schemamodel.SelfReferencingFK{
		{FieldName: "parent_id", Foreign: "nodes(id)", ForeignKeyName: "fk_nodes_parent"},
		{FieldName: "next_sibling_id", Foreign: "nodes(id)", ForeignKeyName: "fk_nodes_next_sibling"},
	})
	c.Assert(database.Dependencies["nodes"], qt.HasLen, 0)
}

// A foreign key that an embedded struct brings orders the tables too, and the
// struct it embeds in turn brings the key.
func TestFinalize_OrdersByAnEmbeddedForeignKey(t *testing.T) {
	c := qt.New(t)
	database := &schemamodel.Database{
		Tables: []schemamodel.Table{
			{StructName: "User", Name: "users"},
			{StructName: "Tenant", Name: "tenants"},
		},
		Fields: []schemamodel.Field{
			{StructName: "Tenant", Name: "id", Type: "SERIAL", Primary: true},
			{StructName: "EntityID", Name: "id", Type: "SERIAL", Primary: true},
			{StructName: "TenantAwareEntityID", Name: "tenant_id", Type: "INTEGER", Foreign: "tenants(id)"},
			{StructName: "User", Name: "email", Type: "VARCHAR(255)"},
		},
		EmbeddedFields: []schemamodel.EmbeddedField{
			{StructName: "User", Mode: "inline", EmbeddedTypeName: "TenantAwareEntityID"},
			{StructName: "TenantAwareEntityID", Mode: "inline", EmbeddedTypeName: "EntityID"},
		},
	}

	schemamodel.Finalize(database)

	c.Assert(database.Dependencies["users"], qt.DeepEquals, []string{"tenants"})
	c.Assert(tableNames(database), qt.DeepEquals, []string{"tenants", "users"})
	c.Assert(columnsOf(database.Fields, "User"), qt.ContentEquals, []string{
		"id SERIAL", "tenant_id INTEGER references tenants(id)", "email VARCHAR(255)",
	})
}

func TestProcessEmbeddedFields_Modes(t *testing.T) {
	c := qt.New(t)
	fields := []schemamodel.Field{
		{StructName: "Article", Name: "title", Type: "VARCHAR(255)"},
		{StructName: "Timestamps", Name: "created_at", Type: "TIMESTAMP"},
		{StructName: "Timestamps", Name: "updated_at", Type: "TIMESTAMP"},
		{StructName: "AuditInfo", Name: "by", Type: "VARCHAR(255)"},
		{StructName: "AuditInfo", Name: "reason", Type: "TEXT"},
		{StructName: "SkippedInfo", Name: "skipped", Type: "TEXT"},
	}
	embedded := []schemamodel.EmbeddedField{
		{StructName: "Article", Mode: "inline", EmbeddedTypeName: "Timestamps"},
		{StructName: "Article", Mode: "inline", Prefix: "audit_", EmbeddedTypeName: "AuditInfo"},
		{StructName: "Article", Mode: "json", Name: "meta_data", Type: "JSONB", EmbeddedTypeName: "Metadata"},
		{StructName: "Article", Mode: "relation", Field: "author_id", Ref: "users(id)", EmbeddedTypeName: "User"},
		{StructName: "Article", Mode: "skip", EmbeddedTypeName: "SkippedInfo"},
	}

	c.Assert(columnsOf(schemamodel.ProcessEmbeddedFields(embedded, fields), "Article"), qt.ContentEquals, []string{
		"title VARCHAR(255)", "created_at TIMESTAMP", "updated_at TIMESTAMP",
		"audit_by VARCHAR(255)", "audit_reason TEXT", "meta_data JSONB",
		"author_id INTEGER references users(id)",
	})
}

// columnsOf lists the columns of one struct with their type and reference.
func columnsOf(fields []schemamodel.Field, structName string) []string {
	var columns []string
	for _, field := range fieldsOf(fields, structName) {
		column := field.Name + " " + field.Type
		if field.Foreign != "" {
			column += " references " + field.Foreign
		}
		columns = append(columns, column)
	}
	return columns
}
