package atlashcl_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/builtintest"
)

// primaryKeyDocument declares items with a primary_key block whose labels are
// header, as `primary_key "items_pk"` spells it.
func primaryKeyDocument(header string) string {
	return `schema "public" {}
table "items" {
  schema = schema.public
  column "id" {
    type = int
    null = false
  }
  primary_key ` + header + `{
    columns = [column.id]
  }
}
`
}

// TestParsePrimaryKeyLabel_HappyPath reads a primary_key label as the key's
// name, as a `check` or an `index` label is read, so it reaches the
// comparison as a written name. The pinned community binary accepts the label
// and drops it: v1.4.0 reports a PostgreSQL items_pkey synced with
// `primary_key "items_pk"` and creates the key unnamed (stokaro/ptah#7351). A
// label spelling the name MySQL gives every primary key asks for nothing the
// server loses.
func TestParsePrimaryKeyLabel_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		header  string
		want    string
	}{
		{name: "PostgreSQL", dialect: platform.Postgres, header: `"items_pk" `, want: "items_pk"},
		{name: "SQL Server", dialect: platform.SQLServer, header: `"items_pk" `, want: "items_pk"},
		{name: "SQLite", dialect: platform.SQLite, header: `"items_pk" `, want: "items_pk"},
		{name: "no dialect", dialect: "", header: `"items_pk" `, want: "items_pk"},
		{name: "no label", dialect: platform.Postgres, header: "", want: ""},
		{name: "no label on ClickHouse", dialect: platform.ClickHouse, header: "", want: ""},
		{name: "the name MySQL gives every key", dialect: platform.MySQL, header: `"PRIMARY" `, want: "PRIMARY"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			db, err := atlashcl.ParseWithOptions(t.Context(), []byte(primaryKeyDocument(test.header)), "schema.hcl",
				atlashcl.Options{HCL: builtintest.Runtime().HCL(), Dialect: test.dialect})

			c.Assert(err, qt.IsNil)
			c.Assert(db.Tables, qt.HasLen, 1)
			c.Assert(db.Tables[0].PrimaryKeyName, qt.Equals, test.want)
			c.Assert(db.Tables[0].PrimaryKey, qt.DeepEquals, []string{"id"})
		})
	}
}

// TestParsePrimaryKeyLabel_FailurePath refuses what a label cannot say. MySQL
// and MariaDB name every primary key PRIMARY whatever the statement wrote, and
// a ClickHouse primary key is a clause of the table with no name at all, so a
// label there would be dropped where the key is created; the pinned binary
// drops it without a word, and Ptah is stricter here deliberately. A key has
// one name, so a second label is refused too.
func TestParsePrimaryKeyLabel_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		header  string
		wantErr string
	}{
		{
			name: "MySQL", dialect: platform.MySQL, header: `"items_pk" `,
			wantErr: `.*primary_key label "items_pk": mysql names every primary key PRIMARY, so the key cannot carry the name; remove the label`,
		},
		{
			name: "MariaDB", dialect: platform.MariaDB, header: `"items_pk" `,
			wantErr: `.*primary_key label "items_pk": mariadb names every primary key PRIMARY, so the key cannot carry the name; remove the label`,
		},
		{
			name: "ClickHouse", dialect: platform.ClickHouse, header: `"items_pk" `,
			wantErr: `.*primary_key label "items_pk": clickhouse keeps no name for a primary key, which is a clause of ` +
				`the table, so the key cannot carry the name; remove the label`,
		},
		{
			name: "ClickHouse, the name MySQL gives every key", dialect: platform.ClickHouse, header: `"PRIMARY" `,
			wantErr: `.*primary_key label "PRIMARY": clickhouse keeps no name for a primary key, which is a clause of ` +
				`the table, so the key cannot carry the name; remove the label`,
		},
		{
			name: "two labels", dialect: platform.Postgres, header: `"items_pk" "again" `,
			wantErr: `.*primary_key block accepts at most one label`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			db, err := atlashcl.ParseWithOptions(t.Context(), []byte(primaryKeyDocument(test.header)), "schema.hcl",
				atlashcl.Options{HCL: builtintest.Runtime().HCL(), Dialect: test.dialect})

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(db, qt.IsNil)
		})
	}
}
