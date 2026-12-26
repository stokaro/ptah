package observedchange_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/internal/observedchange"
)

func column(name, dataType, nullable string) catalog.Column {
	return catalog.Column{Name: name, DataType: dataType, IsNullable: nullable}
}

func table(schema, name string, columns ...catalog.Column) catalog.Table {
	return catalog.Table{Schema: schema, Name: name, Columns: columns}
}

// state is a read of schemas in a database whose default schema is public.
func state(schemas []string, tables []catalog.Table, indexes ...catalog.Index) observedchange.State {
	return observedchange.State{Schemas: schemas, Default: "public", Database: &catalog.Database{Tables: tables, Indexes: indexes}}
}

func public(tables []catalog.Table, indexes ...catalog.Index) observedchange.State {
	return state([]string{"public"}, tables, indexes...)
}

// TestSQL_HappyPath states the difference of two reads.
func TestSQL_HappyPath(t *testing.T) {
	users := table("", "users", column("id", "integer", "NO"), column("email", "text", "YES"))
	orders := table("", "orders", column("id", "integer", "NO"))
	unique := catalog.Index{Name: "u", TableName: "users", Columns: []string{"id", "email"}, IsUnique: true}
	value := "0"
	filled := column("n", "integer", "NO")
	filled.ColumnDefault = &value
	for _, test := range []struct {
		name, dialect string
		before, after observedchange.State
		want          []string
	}{
		{name: "nothing changed", dialect: "postgres", before: public([]catalog.Table{users}), after: public([]catalog.Table{users})},
		{name: "a table gone", dialect: "postgres", before: public([]catalog.Table{users, orders}), after: public([]catalog.Table{orders}),
			want: []string{`DROP TABLE "users"`}},
		{name: "tables gone in the order of their names", dialect: "postgres", before: public([]catalog.Table{users, orders}), after: public(nil),
			want: []string{`DROP TABLE "orders"`, `DROP TABLE "users"`}},
		{name: "a table under another name", dialect: "postgres", before: public([]catalog.Table{orders}),
			after: public([]catalog.Table{table("", "old_orders", column("id", "integer", "NO"))}), want: []string{`DROP TABLE "orders"`}},
		{name: "a new table", dialect: "postgres", before: public([]catalog.Table{orders}), after: public([]catalog.Table{orders, users}, unique)},
		{name: "a table of another schema", dialect: "postgres", before: state([]string{"public", "s"}, []catalog.Table{table("s", "users"), users}),
			after: state([]string{"public", "s"}, []catalog.Table{users}), want: []string{`DROP TABLE "s"."users"`}},
		{name: "a default schema that one read names", dialect: "postgres", before: public([]catalog.Table{table("public", "users", users.Columns...)}),
			after: public([]catalog.Table{users})},
		{name: "a schema gone with its table", dialect: "postgres", before: state([]string{"public", "s"}, []catalog.Table{table("s", "t")}),
			after: public(nil), want: []string{`DROP SCHEMA "s"`}},
		{name: "columns gone", dialect: "mysql", before: public([]catalog.Table{users}), after: public([]catalog.Table{table("", "users")}),
			want: []string{"ALTER TABLE `users` DROP COLUMN `id`, DROP COLUMN `email`"}},
		{name: "a name with a quote", dialect: "postgres", before: public([]catalog.Table{table("", `a"b`)}), after: public(nil),
			want: []string{`DROP TABLE "a""b"`}},
		{name: "a NOT NULL column without a value", dialect: "postgres", before: public([]catalog.Table{orders}),
			after: public([]catalog.Table{table("", "orders", column("id", "integer", "NO"), column("n", "integer", "NO"))}),
			want:  []string{`ALTER TABLE "orders" ADD COLUMN "n" integer NOT NULL`}},
		{name: "a NOT NULL column with a default", dialect: "postgres", before: public([]catalog.Table{orders}),
			after: public([]catalog.Table{table("", "orders", column("id", "integer", "NO"), filled)})},
		{name: "a column made NOT NULL", dialect: "postgres", before: public([]catalog.Table{users}),
			after: public([]catalog.Table{table("", "users", column("id", "integer", "NO"), column("email", "text", "NO"))}),
			want:  []string{`ALTER TABLE "users" ALTER COLUMN "email" SET NOT NULL`}},
		{name: "a column made NOT NULL on MySQL", dialect: "mysql", before: public([]catalog.Table{users}),
			after: public([]catalog.Table{table("", "users", column("id", "integer", "NO"), column("email", "text", "NO"))}),
			want:  []string{"ALTER TABLE `users` MODIFY COLUMN `email` text NOT NULL"}},
		{name: "a unique index", dialect: "postgres", before: public([]catalog.Table{users}), after: public([]catalog.Table{users}, unique),
			want: []string{`CREATE UNIQUE INDEX "u" ON "users" ("id", "email")`}},
		{name: "a unique index that was there", dialect: "postgres", before: public([]catalog.Table{users}, unique), after: public([]catalog.Table{users}, unique)},
		{name: "a plain index", dialect: "postgres", before: public([]catalog.Table{users}),
			after: public([]catalog.Table{users}, catalog.Index{Name: "i", TableName: "users", Columns: []string{"id"}})},
		{name: "the index of a primary key", dialect: "postgres", before: public([]catalog.Table{users}),
			after: public([]catalog.Table{users}, catalog.Index{Name: "p", TableName: "users", Columns: []string{"id"}, IsUnique: true, IsPrimary: true})},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(observedchange.SQL(test.dialect, test.before, test.after), qt.DeepEquals, test.want)
		})
	}
}
