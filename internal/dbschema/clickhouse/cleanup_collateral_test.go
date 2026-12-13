package clickhouse_test

import (
	"errors"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbreset"
	"ptah.run/internal/dbschema/clickhouse"
)

// TestWriterCleanupCollateral_HappyPath pins which table the server drops
// with a materialized view a cleanup drops: on 24.10, the table under the
// former name of the view's storage, ".inner_id.<the view's UUID>", once the
// storage was moved to another database. A storage still in the database,
// under any name, is dropped first, and DROP VIEW then leaves that table; a
// view created with TO <table> owns no storage; and a database that gives
// every object the UUID of zeros names the storage by the view's name.
func TestWriterCleanupCollateral_HappyPath(t *testing.T) {
	tests := []struct {
		name  string
		rows  []catalogRow
		views []string
		want  []dbreset.Dependent
	}{
		{
			name:  "a storage moved to another database",
			rows:  movedStorageRows(),
			views: []string{"mv", "src"},
			want:  []dbreset.Dependent{{Source: "mv", Name: ".inner_id.u1", Kind: "table"}},
		},
		{
			name:  "a storage moved away, its view not dropped",
			rows:  movedStorageRows(),
			views: []string{"src", ".inner_id.u1"},
		},
		{
			name:  "a storage renamed in the database",
			rows:  renamedStorageRows(),
			views: []string{"mv"},
		},
		{
			name: "a TO target named after the view's UUID",
			rows: []catalogRow{
				withUUID(cleanupRow(".inner_id.u3", "MergeTree", "CREATE TABLE ptah_test.`.inner_id.u3` (`x` UInt64) ENGINE = MergeTree ORDER BY x"), "u5"),
				withUUID(cleanupRow("mvc", "MaterializedView", "CREATE MATERIALIZED VIEW ptah_test.mvc TO ptah_test.`.inner_id.u3` (`x` UInt64) AS SELECT x FROM ptah_test.src"), "u3"),
			},
			views: []string{"mvc"},
		},
		{
			name:  "a database that gives every object the UUID of zeros",
			rows:  ordinaryViewRows(),
			views: []string{"mvo", "mvt"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			queries := []sqlMockQuery{storageQuery("ptah_test", test.rows...)}
			db := openClickHouseSQLMock(t, c, queries, nil)

			got, err := clickhouse.NewClickHouseWriter(db.SQL, "ptah_test").CleanupCollateral(t.Context(), db.SQL, "ptah_test", test.views)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, test.want)
			assertClickHouseSQLMockComplete(c, db, queries, nil)
		})
	}
}

// TestWriterCleanupCollateral_FailurePath returns the server's refusal of the
// read, which a cleanup reports rather than drop without the answer.
func TestWriterCleanupCollateral_FailurePath(t *testing.T) {
	c := qt.New(t)
	refused := storageQuery("")
	refused.err = errors.New("code 497: not enough privileges")
	queries := []sqlMockQuery{refused}
	db := openClickHouseSQLMock(t, c, queries, nil)

	got, err := clickhouse.NewClickHouseWriter(db.SQL, "ptah_test").CleanupCollateral(t.Context(), db.SQL, "", []string{"mv"})

	c.Assert(err, qt.ErrorMatches, `clickhouse: read the storage of materialized views: code 497: not enough privileges`)
	c.Assert(got, qt.IsNil)
	assertClickHouseSQLMockComplete(c, db, queries, nil)
}
