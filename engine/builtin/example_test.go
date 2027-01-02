package builtin_test

import (
	"context"
	"errors"
	"fmt"

	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/core/astbuilder"
	"ptah.run/core/goschema"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/renderer"
	"ptah.run/core/schemamodel"
	"ptah.run/core/yamlschema"
	"ptah.run/engine/builtin"
	"ptah.run/feature/pgextension"
	"ptah.run/internal/builtintest"
)

// ExampleRenderSQL is the one-call path: hand over the dialect and the nodes
// and get SQL back, with no renderer to hold on to. The node comes from
// core/astbuilder, the intended companion for writing AST nodes without struct
// literals.
func ExampleRenderSQL() {
	table := astbuilder.NewTable("products").
		Column("id", "SERIAL").Primary().End().
		Column("name", "VARCHAR(255)").NotNull().End().
		Build()

	sql, err := builtin.RenderSQL("postgres", table)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Print(sql)

	// Output:
	// CREATE TABLE "products" (
	//   "id" SERIAL PRIMARY KEY NOT NULL,
	//   "name" VARCHAR(255) NOT NULL
	// );
}

// ExampleSelect assembles a runtime with one feature owner, PostgreSQL
// extensions. Its Go annotations reach the schema and the SQL because the
// owner comes with its readers, its codecs and its services; a runtime without
// it would ignore the directive.
func ExampleSelect() {
	runtime, err := builtin.Select([]string{pgextension.Owner})
	if err != nil {
		fmt.Println(err)
		return
	}
	schema, err := goschema.ParseSource(runtime.Annotations(), "models.go", `package models

//ptah:schema:extension name="pg_trgm"
//ptah:schema:table name="documents"
type Document struct {
	//ptah:schema:field name="body" type="TEXT"
	Body string
}
`)
	if err != nil {
		fmt.Println(err)
		return
	}
	rendered, err := runtime.RenderSchema(context.Background(), renderer.SchemaRequest{Target: "postgres", Schema: &schema})
	if err != nil {
		fmt.Println(err)
		return
	}
	for _, statement := range rendered.Statements {
		fmt.Print(statement)
	}

	// Output:
	// CREATE EXTENSION "pg_trgm";
	// CREATE TABLE "documents" (
	//   "body" TEXT
	// );
}

// ExampleNewRenderer constructs one renderer and reuses it across several
// nodes, which is what RenderSQL recommends once there is more than one call.
// Each Render returns only the SQL for the node it was handed, so sequential
// reuse is safe; one renderer must not be shared between goroutines.
func ExampleNewRenderer() {
	r := must.Must(builtin.NewRenderer("postgres"))

	users := astbuilder.NewTable("users").
		Column("id", "BIGSERIAL").Primary().End().
		Column("email", "VARCHAR(255)").NotNull().Unique().End().
		Build()
	index := astbuilder.NewIndex("idx_users_email", "users", "email").Build()

	for _, node := range []ast.Node{users, index} {
		sql, err := r.Render(node)
		if err != nil {
			fmt.Println(err)
			return
		}
		fmt.Print(sql)
	}

	// Output:
	// CREATE TABLE "users" (
	//   "id" BIGSERIAL PRIMARY KEY NOT NULL,
	//   "email" VARCHAR(255) UNIQUE NOT NULL
	// );
	//
	// CREATE INDEX "idx_users_email" ON "users" ("email");
}

// ExampleNewRenderer_unsupportedDialect shows the error contract for a dialect
// nothing renders for: an error satisfying errors.Is with
// ptaherr.ErrUnsupportedDialect. The message is printed here to show what an
// operator sees; branch on the sentinel rather than on its wording.
func ExampleNewRenderer_unsupportedDialect() {
	_, err := builtin.NewRenderer("db2")

	fmt.Println(err)
	fmt.Println(errors.Is(err, ptaherr.ErrUnsupportedDialect))

	// Output:
	// unsupported database dialect: db2
	// true
}

// ExampleGetOrderedCreateStatements renders a whole schema with the two-phase
// foreign key guarantee visible: users and posts reference each other, so no
// table order could satisfy both keys inline, and both CREATE TABLE statements
// are emitted before the foreign keys arrive as phase-two ALTER TABLE
// statements. The schema is authored in YAML for readability; Go annotations,
// HCL, SQL, and DBML produce the same schemamodel.Database.
func ExampleGetOrderedCreateStatements() {
	document := []byte(`
tables:
  users:
    columns:
      id:
        type: SERIAL
        primary: true
      favorite_post_id:
        type: INTEGER
        foreign: posts(id)
        foreign_key_name: fk_users_favorite_post
  posts:
    columns:
      id:
        type: SERIAL
        primary: true
      user_id:
        type: INTEGER
        not_null: true
        foreign: users(id)
        foreign_key_name: fk_posts_user
`)

	db := must.Must(yamlschema.Parse(context.Background(), builtintest.Runtime().YAML(), document))
	statements, err := builtin.GetOrderedCreateStatements(db, "postgres")
	if err != nil {
		fmt.Println(err)
		return
	}
	for _, statement := range statements {
		fmt.Print(statement)
	}

	// Output:
	// CREATE TABLE "posts" (
	//   "id" SERIAL PRIMARY KEY NOT NULL,
	//   "user_id" INTEGER NOT NULL
	// );
	//
	// CREATE TABLE "users" (
	//   "id" SERIAL PRIMARY KEY NOT NULL,
	//   "favorite_post_id" INTEGER
	// );
	//
	// ALTER TABLE "posts" ADD CONSTRAINT "fk_posts_user" FOREIGN KEY ("user_id") REFERENCES "users"("id");
	//
	// ALTER TABLE "users" ADD CONSTRAINT "fk_users_favorite_post" FOREIGN KEY ("favorite_post_id") REFERENCES "posts"("id");
}

// ExampleValidateSchema fails closed without rendering: the same schema passes
// for a dialect that supports covering indexes and is refused, against the
// ptaherr.ErrUnsupportedFeature sentinel, for one that does not. It is the
// pre-flight an embedder runs to learn whether a schema is renderable on a
// target before asking for any SQL.
func ExampleValidateSchema() {
	db := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Order", Name: "orders"}},
		Fields: []schemamodel.Field{
			{StructName: "Order", Name: "id", Type: "BIGINT", Primary: true},
			{StructName: "Order", Name: "customer_id", Type: "BIGINT"},
			{StructName: "Order", Name: "total", Type: "NUMERIC(10,2)"},
		},
		Indexes: []schemamodel.Index{{
			StructName:     "Order",
			Name:           "idx_orders_customer",
			Fields:         []string{"customer_id"},
			IncludeColumns: []string{"total"},
		}},
	}

	fmt.Println(builtin.ValidateSchema(db, "postgres"))

	err := builtin.ValidateSchema(db, "mysql")
	fmt.Println(err)
	fmt.Println(errors.Is(err, ptaherr.ErrUnsupportedFeature))

	// Output:
	// <nil>
	// mysql does not support INCLUDE columns on index "idx_orders_customer"; target cockroachdb, postgres, sqlserver, or yugabytedb
	// true
}

// ExampleGetOrderedCreateStatementsReportingOmissions shows how an embedder
// asks what a target could not carry.
//
// The schema is written for MySQL, which renders its engine and collation as
// table options, and pointed at PostgreSQL, which renders neither. Before this entry point
// the render exited 0 and the loss was visible only as a comment in the SQL,
// which is not something a pipeline can branch on.
func ExampleGetOrderedCreateStatementsReportingOmissions() {
	database := &schemamodel.Database{
		Tables: []schemamodel.Table{{
			StructName: "User",
			Name:       "users",
			Engine:     "InnoDB",
			Collate:    "utf8mb4_bin",
		}},
		Fields: []schemamodel.Field{
			{StructName: "User", Name: "id", Type: "INT", Primary: true},
		},
	}

	_, omissions, err := builtin.GetOrderedCreateStatementsReportingOmissions(
		database, "postgres", capability.Postgres17())
	if err != nil {
		fmt.Println(err)
		return
	}
	for _, omission := range omissions {
		fmt.Printf("%s %q: %s\n", omission.Kind, omission.Name, omission.Message())
	}

	// Output:
	// table "users": table option COLLATE=utf8mb4_bin would be skipped
	// table "users": table option ENGINE=InnoDB would be skipped
}

// ExampleRenderSQLReportingOmissions reports a request for auto-increment
// on a text column. PostgreSQL serial types require an integer column.
func ExampleRenderSQLReportingOmissions() {
	table := &ast.CreateTableNode{
		Name: "orders",
		Columns: []*ast.ColumnNode{
			{Name: "id", Type: "text", AutoInc: true, Primary: true},
		},
	}

	_, omissions, err := builtin.RenderSQLReportingOmissions("postgres", capability.Postgres17(), table)
	if err != nil {
		fmt.Println(err)
		return
	}
	for _, omission := range omissions {
		fmt.Printf("%s %q: %s\n", omission.Kind, omission.Name, omission.Message())
		fmt.Println("remedy:", omission.Remedy)
	}

	// Output:
	// column "orders.id": auto-increment would be skipped
	// remedy: declare the column type as SERIAL or BIGSERIAL, or give it an identity clause with identity_generation
}
