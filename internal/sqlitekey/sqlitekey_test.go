package sqlitekey_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/sqlite/sqlitetable"
	"ptah.run/internal/sqlitekey"
)

// TestImpliesNotNull is the shape table measured with `pragma table_info` on
// SQLite 3.51.0, one row per shape, plus the two rows that are not key columns at
// all. Each `want` is the notnull the catalog reports for that DDL, so a row that
// disagrees with SQLite is a failing row rather than a redefinition of the rule.
func TestImpliesNotNull(t *testing.T) {
	tests := []struct {
		name       string
		table      schemamodel.Table
		keyColumns []string
		field      schemamodel.Field
		want       bool
	}{
		{
			name:       "rowid table text key is nullable",
			table:      schemamodel.Table{Name: "t"},
			keyColumns: []string{"id"},
			field:      schemamodel.Field{Name: "id", Type: "TEXT", Primary: true},
			want:       false,
		},
		{
			name:       "rowid table integer key is nullable",
			table:      schemamodel.Table{Name: "t"},
			keyColumns: []string{"id"},
			field:      schemamodel.Field{Name: "id", Type: "INTEGER", Primary: true},
			want:       false,
		},
		{
			name:       "rowid table composite key is nullable",
			table:      schemamodel.Table{Name: "t", PrimaryKey: []string{"a", "b"}},
			keyColumns: []string{"a", "b"},
			field:      schemamodel.Field{Name: "a", Type: "TEXT"},
			want:       false,
		},
		{
			name:       "without rowid text key is not null",
			table:      schemamodel.Table{Name: "t", Facets: sqliteTableFacets(false, true)},
			keyColumns: []string{"id"},
			field:      schemamodel.Field{Name: "id", Type: "TEXT", Primary: true},
			want:       true,
		},
		{
			name:       "without rowid integer key is not null",
			table:      schemamodel.Table{Name: "t", Facets: sqliteTableFacets(false, true)},
			keyColumns: []string{"id"},
			field:      schemamodel.Field{Name: "id", Type: "INTEGER", Primary: true},
			want:       true,
		},
		{
			name:       "without rowid composite key is not null",
			table:      schemamodel.Table{Name: "t", Facets: sqliteTableFacets(false, true), PrimaryKey: []string{"a", "b"}},
			keyColumns: []string{"a", "b"},
			field:      schemamodel.Field{Name: "b", Type: "TEXT"},
			want:       true,
		},
		{
			name:       "strict text key is not null",
			table:      schemamodel.Table{Name: "t", Facets: sqliteTableFacets(true, false)},
			keyColumns: []string{"id"},
			field:      schemamodel.Field{Name: "id", Type: "TEXT", Primary: true},
			want:       true,
		},
		{
			name:       "strict integer key is the rowid alias and stays nullable",
			table:      schemamodel.Table{Name: "t", Facets: sqliteTableFacets(true, false)},
			keyColumns: []string{"id"},
			field:      schemamodel.Field{Name: "id", Type: "INTEGER", Primary: true},
			want:       false,
		},
		{
			name:       "strict INT key is not the rowid alias",
			table:      schemamodel.Table{Name: "t", Facets: sqliteTableFacets(true, false)},
			keyColumns: []string{"id"},
			field:      schemamodel.Field{Name: "id", Type: "INT", Primary: true},
			want:       true,
		},
		{
			name:       "strict composite key is not null",
			table:      schemamodel.Table{Name: "t", Facets: sqliteTableFacets(true, false), PrimaryKey: []string{"a", "b"}},
			keyColumns: []string{"a", "b"},
			field:      schemamodel.Field{Name: "a", Type: "TEXT"},
			want:       true,
		},
		{
			// SQLite would answer notnull=1 here, because DESC defeats the
			// rowid alias. Ptah answers 0 on purpose: its SQLite renderer drops
			// DESC from a PRIMARY KEY, so the table it actually builds from this
			// schema does have the alias, and answering SQLite's DESC rule would
			// plan a rebuild against that table on every run. Measured:
			// `PRIMARY KEY (id DESC)` in a STRICT source is applied as
			// `PRIMARY KEY ("id")` and the catalog reports notnull=0.
			name: "strict integer key ordered DESC follows what the renderer builds",
			table: schemamodel.Table{
				Name:            "t",
				Facets:          sqliteTableFacets(true, false),
				PrimaryKeyParts: []schemamodel.PrimaryKeyPart{{Name: "id", Desc: true}},
			},
			keyColumns: []string{"id"},
			field:      schemamodel.Field{Name: "id", Type: "INTEGER"},
			want:       false,
		},
		{
			name:       "strict and without rowid together answer not null",
			table:      schemamodel.Table{Name: "t", Facets: sqliteTableFacets(true, true)},
			keyColumns: []string{"id"},
			field:      schemamodel.Field{Name: "id", Type: "INTEGER", Primary: true},
			want:       true,
		},
		{
			name:       "a column outside the key is never touched",
			table:      schemamodel.Table{Name: "t", Facets: sqliteTableFacets(true, true)},
			keyColumns: []string{"id"},
			field:      schemamodel.Field{Name: "note", Type: "TEXT", Nullable: true},
			want:       false,
		},
		{
			name:       "a table with no key at all",
			table:      schemamodel.Table{Name: "t", Facets: sqliteTableFacets(true, false)},
			keyColumns: nil,
			field:      schemamodel.Field{Name: "note", Type: "TEXT", Nullable: true},
			want:       false,
		},
		{
			name:       "key columns are matched the way SQLite compares names",
			table:      schemamodel.Table{Name: "t", Facets: sqliteTableFacets(false, true)},
			keyColumns: []string{"ID"},
			field:      schemamodel.Field{Name: "id", Type: "TEXT", Primary: true},
			want:       true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlitekey.ImpliesNotNull(test.table, test.keyColumns, test.field), qt.Equals, test.want)
		})
	}
}

// TestKeyColumns pins where the key is read from, because "is this column in the
// key" and "is the key one column" are both answers the nullability rule needs.
func TestKeyColumns(t *testing.T) {
	tests := []struct {
		name   string
		table  schemamodel.Table
		fields []schemamodel.Field
		want   []string
	}{
		{
			name:   "no key",
			table:  schemamodel.Table{Name: "t"},
			fields: []schemamodel.Field{{Name: "a"}},
			want:   nil,
		},
		{
			name:   "field level key",
			table:  schemamodel.Table{Name: "t"},
			fields: []schemamodel.Field{{Name: "a"}, {Name: "id", Primary: true}},
			want:   []string{"id"},
		},
		{
			name:   "two field level key columns are a composite key",
			table:  schemamodel.Table{Name: "t"},
			fields: []schemamodel.Field{{Name: "a", Primary: true}, {Name: "b", Primary: true}},
			want:   []string{"a", "b"},
		},
		{
			name:   "table level key",
			table:  schemamodel.Table{Name: "t", PrimaryKey: []string{"a", "b"}},
			fields: []schemamodel.Field{{Name: "a"}, {Name: "b"}},
			want:   []string{"a", "b"},
		},
		{
			name: "table level key parts win over the plain name list",
			table: schemamodel.Table{
				Name:            "t",
				PrimaryKey:      []string{"ignored"},
				PrimaryKeyParts: []schemamodel.PrimaryKeyPart{{Name: "a"}, {Name: "b", Desc: true}},
			},
			fields: []schemamodel.Field{{Name: "a"}, {Name: "b"}},
			want:   []string{"a", "b"},
		},
		{
			name:   "an empty name in the key list is not a column",
			table:  schemamodel.Table{Name: "t", PrimaryKey: []string{"a", "  "}},
			fields: []schemamodel.Field{{Name: "a"}},
			want:   []string{"a"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlitekey.KeyColumns(test.table, test.fields), qt.DeepEquals, test.want)
		})
	}
}

// TestKeyColumnIsNotNull covers the rule across engines: most engines hold a
// key column NOT NULL, SQLite decides by the table's shape, ClickHouse leaves
// the answer to its creation projection, and a column the key does not cover
// is never NOT NULL on this account.
func TestKeyColumnIsNotNull(t *testing.T) {
	tests := []struct {
		name       string
		dialect    string
		table      schemamodel.Table
		keyColumns []string
		field      schemamodel.Field
		want       bool
	}{
		{
			name:       "PostgreSQL column key",
			dialect:    "postgres",
			table:      schemamodel.Table{Name: "t"},
			keyColumns: []string{"id"},
			field:      schemamodel.Field{Name: "id", Type: "bigint", Primary: true, Nullable: true},
			want:       true,
		},
		{
			name:       "PostgreSQL table-level key column",
			dialect:    "postgres",
			table:      schemamodel.Table{Name: "t", PrimaryKey: []string{"a", "b"}},
			keyColumns: []string{"a", "b"},
			field:      schemamodel.Field{Name: "b", Type: "text", Nullable: true},
			want:       true,
		},
		{
			name:       "MySQL column key",
			dialect:    "mysql",
			table:      schemamodel.Table{Name: "t"},
			keyColumns: []string{"id"},
			field:      schemamodel.Field{Name: "id", Type: "INT", Primary: true, Nullable: true},
			want:       true,
		},
		{
			name:       "a column outside the key",
			dialect:    "postgres",
			table:      schemamodel.Table{Name: "t"},
			keyColumns: []string{"id"},
			field:      schemamodel.Field{Name: "note", Type: "text", Nullable: true},
			want:       false,
		},
		{
			name:       "SQLite rowid table key",
			dialect:    "sqlite",
			table:      schemamodel.Table{Name: "t"},
			keyColumns: []string{"id"},
			field:      schemamodel.Field{Name: "id", Type: "TEXT", Primary: true, Nullable: true},
			want:       false,
		},
		{
			name:       "ClickHouse key column",
			dialect:    "clickhouse",
			table:      schemamodel.Table{Name: "t"},
			keyColumns: []string{"d"},
			field:      schemamodel.Field{Name: "d", Type: "Date", Primary: true, Nullable: true},
			want:       false,
		},
		{
			name:       "SQLite STRICT table key",
			dialect:    "sqlite",
			table:      schemamodel.Table{Name: "t", Facets: sqliteTableFacets(true, false)},
			keyColumns: []string{"id"},
			field:      schemamodel.Field{Name: "id", Type: "TEXT", Primary: true, Nullable: true},
			want:       true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := sqlitekey.KeyColumnIsNotNull(test.dialect, test.table, test.keyColumns, test.field)

			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestIsRowidAlias names the one key column whose NOT NULL flag SQLite ignores.
// Measured on SQLite 3.51.0, each true row accepts `INSERT ... VALUES (NULL)`
// with and without a declared NOT NULL and stores the next rowid; each false
// row either holds NULL or refuses it, so its flag is a real difference.
func TestIsRowidAlias(t *testing.T) {
	tests := []struct {
		name       string
		table      schemamodel.Table
		keyColumns []string
		field      schemamodel.Field
		want       bool
	}{
		{
			name:       "an INTEGER key on a rowid table",
			table:      schemamodel.Table{Name: "t"},
			keyColumns: []string{"id"},
			field:      schemamodel.Field{Name: "id", Type: "INTEGER", Primary: true},
			want:       true,
		},
		{
			name:       "the type name read case-insensitively",
			table:      schemamodel.Table{Name: "t"},
			keyColumns: []string{"ID"},
			field:      schemamodel.Field{Name: "id", Type: "integer", Nullable: false},
			want:       true,
		},
		{
			name:       "an INTEGER key on a STRICT table",
			table:      schemamodel.Table{Name: "t", Facets: sqliteTableFacets(true, false)},
			keyColumns: []string{"id"},
			field:      schemamodel.Field{Name: "id", Type: "INTEGER", Primary: true},
			want:       true,
		},
		{
			name:       "an INTEGER key on a WITHOUT ROWID table",
			table:      schemamodel.Table{Name: "t", Facets: sqliteTableFacets(false, true)},
			keyColumns: []string{"id"},
			field:      schemamodel.Field{Name: "id", Type: "INTEGER", Primary: true},
			want:       false,
		},
		{
			name:       "a TEXT key, which holds NULL on a rowid table",
			table:      schemamodel.Table{Name: "t"},
			keyColumns: []string{"id"},
			field:      schemamodel.Field{Name: "id", Type: "TEXT", Primary: true},
			want:       false,
		},
		{
			name:       "an INT key, which SQLite does not alias",
			table:      schemamodel.Table{Name: "t"},
			keyColumns: []string{"id"},
			field:      schemamodel.Field{Name: "id", Type: "INT", Primary: true},
			want:       false,
		},
		{
			name:       "an INTEGER column of a composite key",
			table:      schemamodel.Table{Name: "t", PrimaryKey: []string{"a", "b"}},
			keyColumns: []string{"a", "b"},
			field:      schemamodel.Field{Name: "a", Type: "INTEGER"},
			want:       false,
		},
		{
			name:       "an INTEGER column outside the key",
			table:      schemamodel.Table{Name: "t"},
			keyColumns: []string{"id"},
			field:      schemamodel.Field{Name: "n", Type: "INTEGER"},
			want:       false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(sqlitekey.IsRowidAlias(tt.table, tt.keyColumns, tt.field), qt.Equals, tt.want)
		})
	}
}

// sqliteTableFacets is the facet a table declaring SQLite table options
// carries.
func sqliteTableFacets(strict, withoutRowID bool) schemaext.Facets {
	return must.Must(schemaext.NewFacets(&sqlitetable.DesiredTable{Options: sqlitetable.Options{Strict: strict, WithoutRowID: withoutRowID}}))
}
