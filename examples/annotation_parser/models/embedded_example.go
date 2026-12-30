package models

import (
	"fmt"
	"time"
)

// Example demonstrating embedded field functionality

// Embedded types
type Timestamps struct {
	//ptah:schema:field name="created_at" type="TIMESTAMP" not_null="true" default_expr="CURRENT_TIMESTAMP"
	CreatedAt time.Time `db:"created_at"`

	//ptah:schema:field name="updated_at" type="TIMESTAMP" not_null="true" default_expr="CURRENT_TIMESTAMP"
	UpdatedAt time.Time `db:"updated_at"`
}

type AuditInfo struct {
	//ptah:schema:field name="by" type="TEXT"
	By string `db:"by"`

	//ptah:schema:field name="reason" type="TEXT"
	Reason string `db:"reason"`
}

type Meta struct {
	Author string
	Source string
}

type SkippedMeta struct {
	Author string
	Source string
}

//ptah:schema:table name="embedded_users"
type EmbeddedUser struct {
	//ptah:schema:field name="id" type="INTEGER" primary="true" not_null="true"
	ID int `db:"id"`

	//ptah:schema:field name="email" type="VARCHAR(255)" unique="true" not_null="true"
	Email string `db:"email"`
}

// Example table demonstrating all five embedded modes
//
//ptah:schema:table name="articles"
type Article struct {
	//ptah:schema:field name="id" type="INTEGER" primary="true" not_null="true"
	ID int `db:"id"`

	//ptah:schema:field name="title" type="VARCHAR(255)" not_null="true"
	Title string `db:"title"`

	// Mode 1: inline - Injects individual fields as separate columns
	//ptah:embedded mode="inline"
	Timestamps // Results in: created_at, updated_at columns

	// Mode 2: inline with prefix - Injects fields with prefix
	//ptah:embedded mode="inline" prefix="audit_"
	AuditInfo // Results in: audit_by, audit_reason columns

	// Mode 3: json - Serializes struct into one JSON/JSONB column
	//ptah:embedded mode="json" name="meta_data" type="JSONB" platform.mysql.type="JSON" platform.mariadb.type="JSON"
	Meta // JSON on MySQL and MariaDB, JSONB on PostgreSQL.

	// Mode 4: relation - Adds foreign key field + constraint
	//ptah:embedded mode="relation" field="author_id" ref="embedded_users(id)" on_delete="CASCADE"
	Author EmbeddedUser // Results in: author_id INTEGER + FK constraint

	// Mode 5: skip - Ignores this embedded field completely
	//ptah:embedded mode="skip"
	SkippedField SkippedMeta // Results in: nothing (ignored)
}

// ExampleUsage demonstrates how to use embedded fields
// This example shows the five embedded field modes:
// 1. inline - Injects fields as separate columns
// 2. inline with prefix - Injects fields with prefix
// 3. json - Serializes to JSON/JSONB column
// 4. relation - Creates foreign key relationship
// 5. skip - Ignores the embedded field
//
// Run the example from the repository root to see the generated SQL.
// go run ./examples/annotation_parser ./examples/annotation_parser/models/embedded_example.go
func ExampleUsage() {
	fmt.Println("This is an example of embedded field usage")
}
