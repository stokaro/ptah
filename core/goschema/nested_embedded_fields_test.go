package goschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/goschema"
	"ptah.run/core/schemamodel"
)

// The tests in this file parse the file itself, so the structs below are their
// schema. An embedded struct that embeds another one brings the fields of both.

// EntityID represents a common ID structure with primary key
type EntityID struct {
	//ptah:schema:field name="id" type="TEXT" primary="true"
	ID string `json:"id" db:"id" userinput:"false"`
}

// TenantAwareEntityID embeds EntityID and adds tenant/user references
type TenantAwareEntityID struct {
	//ptah:embedded mode="inline"
	EntityID
	//ptah:schema:field name="tenant_id" type="TEXT" not_null="true" foreign="tenants(id)" foreign_key_name="fk_entity_tenant"
	TenantID string `json:"tenant_id" db:"tenant_id" userinput:"false"`
	//ptah:schema:field name="user_id" type="TEXT" not_null="true" foreign="users(id)" foreign_key_name="fk_entity_user"
	UserID string `json:"user_id" db:"user_id" userinput:"false"`
}

// User table that embeds TenantAwareEntityID
//
//ptah:schema:table name="users"
type User struct {
	//ptah:embedded mode="inline"
	TenantAwareEntityID
	//ptah:schema:field name="email" type="TEXT" not_null="true"
	Email string `json:"email" db:"email"`
	//ptah:schema:field name="password_hash" type="TEXT" not_null="true"
	PasswordHash string `json:"password_hash" db:"password_hash"`
	//ptah:schema:field name="name" type="TEXT" not_null="true"
	Name string `json:"name" db:"name"`
	//ptah:schema:field name="role" type="TEXT" not_null="true" default="user"
	Role string `json:"role" db:"role"`
	//ptah:schema:field name="is_active" type="BOOLEAN" not_null="true" default="true"
	IsActive bool `json:"is_active" db:"is_active"`
	//ptah:schema:field name="last_login_at" type="TIMESTAMP"
	LastLoginAt *string `json:"last_login_at" db:"last_login_at"`
	//ptah:schema:field name="created_at" type="TIMESTAMP" not_null="true"
	CreatedAt string `json:"created_at" db:"created_at"`
	//ptah:schema:field name="updated_at" type="TIMESTAMP" not_null="true"
	UpdatedAt string `json:"updated_at" db:"updated_at"`
}

// Tenant table for reference
//
//ptah:schema:table name="tenants"
type Tenant struct {
	//ptah:embedded mode="inline"
	EntityID
	//ptah:schema:field name="name" type="TEXT" not_null="true"
	Name string `json:"name" db:"name"`
}

// Area table that references users
//
//ptah:schema:table name="areas"
type Area struct {
	//ptah:embedded mode="inline"
	TenantAwareEntityID
	//ptah:schema:field name="name" type="TEXT" not_null="true"
	Name string `json:"name" db:"name"`
}

func TestNestedEmbeddedFieldsComprehensive(t *testing.T) {
	c := qt.New(t)

	database, err := goschema.ParseFile(noOwners, "nested_embedded_fields_test.go")
	c.Assert(err, qt.IsNil)
	c.Assert(database.Tables, qt.HasLen, 4)

	key := embeddedColumn{Name: "id", Type: "TEXT", Primary: true}
	tests := []struct {
		structName string
		want       []embeddedColumn
	}{
		{structName: "User", want: []embeddedColumn{
			key,
			{Name: "tenant_id", Type: "TEXT"},
			{Name: "user_id", Type: "TEXT"},
			{Name: "email", Type: "TEXT"},
			{Name: "password_hash", Type: "TEXT"},
			{Name: "name", Type: "TEXT"},
			{Name: "role", Type: "TEXT"},
			{Name: "is_active", Type: "BOOLEAN"},
			{Name: "last_login_at", Type: "TIMESTAMP"},
			{Name: "created_at", Type: "TIMESTAMP"},
			{Name: "updated_at", Type: "TIMESTAMP"},
		}},
		{structName: "Tenant", want: []embeddedColumn{key, {Name: "name", Type: "TEXT"}}},
		{structName: "Area", want: []embeddedColumn{
			key,
			{Name: "tenant_id", Type: "TEXT"},
			{Name: "user_id", Type: "TEXT"},
			{Name: "name", Type: "TEXT"},
		}},
	}
	for _, tt := range tests {
		t.Run(tt.structName, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(embeddedColumnsOf(database, tt.structName), qt.ContentEquals, tt.want)
		})
	}
}

// PrefixedEntityID brings the key to a table through two prefixed embeddings.
type PrefixedEntityID struct {
	//ptah:schema:field name="id" type="TEXT" primary="true"
	ID string `json:"id" db:"id"`
}

type PrefixedTenantAware struct {
	//ptah:embedded mode="inline" prefix="entity_"
	PrefixedEntityID
	//ptah:schema:field name="tenant_id" type="TEXT" not_null="true"
	TenantID string `json:"tenant_id" db:"tenant_id"`
}

//ptah:schema:table name="prefixed_test"
type PrefixedTest struct {
	//ptah:embedded mode="inline" prefix="main_"
	PrefixedTenantAware
	//ptah:schema:field name="name" type="TEXT" not_null="true"
	Name string `json:"name" db:"name"`
}

func TestNestedEmbeddedFieldsWithPrefixes(t *testing.T) {
	c := qt.New(t)

	database, err := goschema.ParseFile(noOwners, "nested_embedded_fields_test.go")
	c.Assert(err, qt.IsNil)

	c.Assert(embeddedColumnsOf(database, "PrefixedTest"), qt.ContentEquals, []embeddedColumn{
		{Name: "main_entity_id", Type: "TEXT", Primary: true},
		{Name: "main_tenant_id", Type: "TEXT"},
		{Name: "name", Type: "TEXT"},
	})
}

// embeddedColumn is the part of a field that an embedding has to carry over.
type embeddedColumn struct {
	Name    string
	Type    string
	Primary bool
}

// embeddedColumnsOf returns the columns of one struct after the embedded
// fields are expanded. A column that arrives twice is listed twice.
func embeddedColumnsOf(database schemamodel.Database, structName string) []embeddedColumn {
	var columns []embeddedColumn
	for _, field := range schemamodel.ProcessEmbeddedFields(database.EmbeddedFields, database.Fields) {
		if field.StructName != structName {
			continue
		}
		columns = append(columns, embeddedColumn{Name: field.Name, Type: field.Type, Primary: field.Primary})
	}
	return columns
}
