package atlasfilter_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlasfilter"
)

// flaggedKeyTable is a read of the table T whose primary key (B, A) stands in the
// flags of its columns alone.
func flaggedKeyTable() *catalog.Database {
	return &catalog.Database{StoredNames: true, Tables: []catalog.Table{{Name: "T", Columns: []catalog.Column{
		{Name: "A", IsNullable: "NO", IsPrimaryKey: true, PrimaryKeyPosition: 2},
		{Name: "B", IsNullable: "NO", IsPrimaryKey: true, PrimaryKeyPosition: 1},
		{Name: "C", IsNullable: "YES"},
	}}}}
}

// A key that Oracle named itself leaves whole with one of its columns. ClickHouse
// flags the columns of the sorting key, which is no constraint and keeps its
// other columns.
func TestExcludeAColumnOfAFlaggedKey_HappyPath(t *testing.T) {
	tests := []struct {
		name, dialect, exclude string
		want                   []string
	}{
		{name: "a column of the key on Oracle", dialect: "oracle", exclude: "T.B[type=column]"},
		{name: "another column on Oracle", dialect: "oracle", exclude: "T.C[type=column]", want: []string{"B", "A"}},
		{name: "a column of the key on ClickHouse", dialect: "clickhouse", exclude: "T.B[type=column]", want: []string{"A"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			kept, _, err := atlasfilter.ExcludeDatabaseScopeReport(flaggedKeyTable(), atlasfilter.Scope{
				Selections: ownerSelections(), Exclude: []string{test.exclude}, Dialect: test.dialect,
			})

			c.Assert(err, qt.IsNil)
			c.Assert(kept.Tables[0].FlaggedPrimaryKey(), qt.DeepEquals, test.want)
		})
	}
}

// flaggedKeyDeclaration declares the table t with the primary key key.
func flaggedKeyDeclaration(table string, key ...string) *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{Name: table, StructName: "T", PrimaryKey: key}},
		Fields: []schemamodel.Field{
			{StructName: "T", Name: "a", Type: "NUMBER(10)", Nullable: true},
			{StructName: "T", Name: "b", Type: "NUMBER(10)", Nullable: true},
			{StructName: "T", Name: "c", Type: "NUMBER(10)", Nullable: true},
		},
	}
}

// The database holds a key over (B, A) that loses B to the exclusion, so the
// server keeps the key, and the declaration asks for no other one on the table.
// The declared names are bare, and the read has the stored ones.
func TestExcludeAColumnOfTheDatabasesKey_HappyPath(t *testing.T) {
	named := flaggedKeyTable()
	named.Tables[0].Columns[0].PrimaryKeyPosition, named.Tables[0].Columns[1].PrimaryKeyPosition = 0, 0
	named.Constraints = []catalog.Constraint{{TableName: "T", Name: "T_PK", Type: "PRIMARY KEY", ColumnNames: []string{"B", "A"}}}
	namesake := flaggedKeyTable()
	namesake.Tables[0].Name = "t"
	tests := []struct {
		name    string
		live    *catalog.Database
		desired *schemamodel.Database
		wantKey []string
		// wantNotNull are the columns the declaration keeps NOT NULL, as the
		// server's key holds them.
		wantNotNull []string
	}{
		{name: "the key without the column", live: flaggedKeyTable(), desired: flaggedKeyDeclaration("t", "a"), wantNotNull: []string{"a"}},
		{name: "a key over another column", live: flaggedKeyTable(), desired: flaggedKeyDeclaration("t", "c"), wantNotNull: []string{"a", "c"}},
		{name: "a key with a name", live: named, desired: flaggedKeyDeclaration("t", "a"), wantNotNull: []string{"a"}},
		{name: "no key", live: flaggedKeyTable(), desired: flaggedKeyDeclaration("t"), wantNotNull: []string{"a"}},
		{name: "a table of the name in quotes", live: namesake, desired: flaggedKeyDeclaration(`"t"`, "a"), wantNotNull: []string{"a"}},
		{name: "another table whose name differs in case", live: namesake, desired: flaggedKeyDeclaration("t", "a"), wantKey: []string{"a"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			kept, _, err := atlasfilter.ExcludeGeneratedScopeReport(test.desired, atlasfilter.Scope{
				Selections: ownerSelections(), Exclude: []string{"*.B[type=column]"}, Dialect: "oracle", LiveKeys: atlasfilter.KeysOf(test.live),
			})

			c.Assert(err, qt.IsNil)
			c.Assert(kept.Tables[0].PrimaryKey, qt.DeepEquals, test.wantKey)
			c.Assert(notNullColumns(kept), qt.DeepEquals, test.wantNotNull)
		})
	}
}

// notNullColumns is the names of the declared columns that hold no NULL.
func notNullColumns(declared *schemamodel.Database) []string {
	var names []string
	for _, field := range declared.Fields {
		names = append(names, map[bool][]string{false: {field.Name}}[field.Nullable]...)
	}
	return names
}
