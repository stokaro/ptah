package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/sqlschema"
)

// columnsByName lists each table's columns under the table's own name, as the
// model spells it.
func columnsByName(database schemamodel.Database) map[string][]string {
	columns := make(map[string][]string, len(database.Tables))
	for _, table := range database.Tables {
		columns[table.Name] = make([]string, 0)
		for _, field := range database.Fields {
			if field.StructName == table.StructName {
				columns[table.Name] = append(columns[table.Name], field.Name)
			}
		}
	}
	return columns
}

// TestRead_OracleQuotedNames reads a file that creates tables on Oracle,
// where an unquoted name is stored in upper case and a quoted one as written.
// A quoted name no unquoted name reaches keeps its quotes, so the file's
// `"orders"` stays the table stored as orders, apart from ORDERS, and a key
// and an index naming its quoted column land on that column. A quoted name in
// upper case reads as the bare name it equals, and PostgreSQL, which states no
// such fold, reads every quoted name without its quotes. A bare name with a
// non-ASCII letter reads as Oracle stores it, every letter in upper case, as
// measured on Oracle Free 23.26 (stokaro/ptah#7123).
func TestRead_OracleQuotedNames(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		want    map[string][]string
		indexed []string
	}{
		{
			name:    "a quoted lower-case table beside its folded namesake",
			dialect: "oracle",
			sql: `CREATE TABLE "orders" ("id" NUMBER(10), qty NUMBER(10), CONSTRAINT "pk_orders" PRIMARY KEY ("id"));
CREATE TABLE ORDERS (ID NUMBER(10) PRIMARY KEY);
CREATE INDEX "idx_id" ON "orders" ("id");
`,
			want:    map[string][]string{`"orders"`: {`"id"`, "qty"}, "ORDERS": {"ID"}},
			indexed: []string{`"id"`},
		},
		{
			name:    "a quoted upper-case table",
			dialect: "oracle",
			sql:     `CREATE TABLE "ORDERS" ("ID" NUMBER(10) PRIMARY KEY);` + "\n",
			want:    map[string][]string{"ORDERS": {"ID"}},
		},
		{
			name:    "bare names with non-ASCII letters fold as the server stores them",
			dialect: "oracle",
			sql: `CREATE TABLE été (ıd NUMBER(10), σς NUMBER(10), straße NUMBER(10));
CREATE INDEX ix_été ON été (σς);
`,
			want:    map[string][]string{"ÉTÉ": {"ID", "ΣΣ", "STRAßE"}},
			indexed: []string{"ΣΣ"},
		},
		{
			name:    "bare names holding a number sign or a dollar sign",
			dialect: "oracle",
			sql: `CREATE TABLE a#b (c# NUMBER(10), d$e# NUMBER(10));
CREATE INDEX ix#1 ON a#b (c#);
`,
			want:    map[string][]string{"a#b": {"c#", "d$e#"}},
			indexed: []string{"c#"},
		},
		{
			name:    "a quoted name with non-ASCII letters keeps its case",
			dialect: "oracle",
			sql:     `CREATE TABLE "été" ("ıd" NUMBER(10));` + "\n",
			want:    map[string][]string{"été": {"ıd"}},
		},
		{
			name:    "a dialect that states no fold",
			dialect: "postgres",
			sql:     `CREATE TABLE "Orders" ("Id" integer PRIMARY KEY);` + "\n",
			want:    map[string][]string{"Orders": {"Id"}},
		},
		{
			name:    "a dialect that states no fold keeps a bare non-ASCII name",
			dialect: "postgres",
			sql:     `CREATE TABLE été (x integer);` + "\n",
			want:    map[string][]string{"été": {"x"}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(test.sql), test.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(columnsByName(database), qt.DeepEquals, test.want)
			indexed := make([]string, 0, len(database.Indexes))
			for _, index := range database.Indexes {
				indexed = append(indexed, index.Fields...)
			}
			c.Assert(indexed, qt.DeepEquals, append(make([]string, 0), test.indexed...))
		})
	}
}

// TestRead_OracleQuotedNames_FailurePath refuses a file whose two names Oracle
// stores as one. `été` written bare is stored as ÉTÉ, which `"ÉTÉ"` names too,
// and Oracle refuses the view with ORA-00955.
func TestRead_OracleQuotedNames_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		sql     string
		wantErr string
	}{
		{
			name: "a bare non-ASCII name beside its stored spelling",
			sql: `CREATE TABLE été (x NUMBER);
CREATE VIEW "ÉTÉ" AS SELECT 1 AS x FROM dual;
`,
			wantErr: `(?s).*view "ÉTÉ" in the default schema takes the name of table "ÉTÉ".*`,
		},
		{
			// Oracle Free 23.26.4 answers ORA-00955 for the view.
			name: "a bare name with a number sign beside its stored spelling",
			sql: `CREATE TABLE a#b (x NUMBER);
CREATE VIEW "A#B" AS SELECT 1 AS x FROM dual;
`,
			wantErr: `(?s).*view "A#B" in the default schema takes the name of table "a#b".*`,
		},
		{
			// Oracle Free 23.26.4 answers ORA-00911 for #g.
			name:    "a number sign first",
			sql:     "CREATE TABLE #g (x NUMBER);\n",
			wantErr: `(?s).*expected table name: expected identifier, got Operator.*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(test.sql), "oracle")

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(database.Tables, qt.HasLen, 0)
		})
	}
}
