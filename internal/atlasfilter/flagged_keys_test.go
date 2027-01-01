package atlasfilter_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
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
