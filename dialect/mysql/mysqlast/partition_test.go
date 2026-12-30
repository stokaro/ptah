package mysqlast_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/dialect/mysql/mysqlast"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/internal/mysqlpartition"
)

// The statements a partitioning change needs: none where the server's
// spelling of a bound or the order of a LIST partition's values is all that
// differs, and the narrowest statement where a partition really changes.
func TestPartitionChanges(t *testing.T) {
	rows := []struct {
		name, before, after string
		want                []string
	}{
		{name: "a range bound with leading zeros", before: "RANGE (id) (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN MAXVALUE)",
			after: "RANGE (id) (PARTITION p0 VALUES LESS THAN (010), PARTITION p1 VALUES LESS THAN MAXVALUE)"},
		{name: "list values in another order", before: "LIST (id) (PARTITION a VALUES IN (3,1,2), PARTITION b VALUES IN (4))",
			after: "LIST (id) (PARTITION a VALUES IN (1, 2, 3), PARTITION b VALUES IN (4))"},
		{name: "a list value moved", before: "LIST (id) (PARTITION a VALUES IN (3,1,2), PARTITION b VALUES IN (4))",
			after: "LIST (id) (PARTITION a VALUES IN (1, 2), PARTITION b VALUES IN (03, 4))",
			want:  []string{"REORGANIZE PARTITION `a`, `b` INTO (PARTITION `a` VALUES IN (1, 2), PARTITION `b` VALUES IN (03, 4))"}},
		{name: "a list partition renamed", before: "LIST (id) (PARTITION a VALUES IN (1, 2), PARTITION b VALUES IN (3))",
			after: "LIST (id) (PARTITION a_new VALUES IN (02, 1), PARTITION b VALUES IN (3))",
			want:  []string{"REORGANIZE PARTITION `a` INTO (PARTITION `a_new` VALUES IN (02, 1))"}},
		{name: "list partitions merged", before: "LIST (id) (PARTITION a VALUES IN (1, 2), PARTITION b VALUES IN (3))",
			after: "LIST (id) (PARTITION b VALUES IN (1, 2, 3))",
			want:  []string{"REORGANIZE PARTITION `a`, `b` INTO (PARTITION `b` VALUES IN (1, 2, 3))"}},
		{name: "all list columns partitions renamed", before: "LIST COLUMNS (id, tag) (PARTITION a VALUES IN ((1,'a,b')), PARTITION b VALUES IN ((2,'c')))",
			after: "LIST COLUMNS (id, tag) (PARTITION x VALUES IN ((01,'a,b')), PARTITION y VALUES IN ((2,'c')))",
			want:  []string{"REORGANIZE PARTITION `a`, `b` INTO (PARTITION `x` VALUES IN ((01,'a,b')), PARTITION `y` VALUES IN ((2,'c')))"}},
		{name: "a list partition partially retained", before: "LIST (id) (PARTITION a VALUES IN (1,2), PARTITION b VALUES IN (3))",
			after: "LIST (id) (PARTITION b VALUES IN (1, 3))",
			want:  []string{"PARTITION BY LIST (id) (PARTITION `b` VALUES IN (1, 3))"}},
		{name: "replace a list partition with disjoint values", before: "LIST (id) (PARTITION a VALUES IN (1,2))",
			after: "LIST (id) (PARTITION b VALUES IN (3))",
			want:  []string{"ADD PARTITION (PARTITION `b` VALUES IN (3))", "DROP PARTITION `a`"}},
		{name: "a range partition added after zero-padded ones", before: "RANGE (id) (PARTITION p0 VALUES LESS THAN (10))",
			after: "RANGE (id) (PARTITION p0 VALUES LESS THAN (0010), PARTITION p1 VALUES LESS THAN (20))",
			want:  []string{"ADD PARTITION (PARTITION `p1` VALUES LESS THAN (20))"}},
		{name: "a range bound that differs", before: "RANGE (id) (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN MAXVALUE)",
			after: "RANGE (id) (PARTITION p0 VALUES LESS THAN (100), PARTITION p1 VALUES LESS THAN MAXVALUE)",
			want:  []string{"REORGANIZE PARTITION `p0` INTO (PARTITION `p0` VALUES LESS THAN (100))"}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			before := mysqlschema.Partitioning(must.Must(mysqlpartition.Parse(row.before)))
			after := mysqlschema.Partitioning(must.Must(mysqlpartition.Parse(row.after)))

			var got []string
			for _, operation := range mysqlast.PartitionChanges(&before, &after) {
				got = append(got, operation.SQL())
			}

			c.Assert(got, qt.DeepEquals, row.want)
		})
	}
}

func TestAlterPartitioning_InvalidSQL(t *testing.T) {
	for _, op := range []*mysqlast.AlterPartitioning{{Action: "drop-partition", Names: []string{"p0"}}, {Action: mysqlast.AddPartition}} {
		t.Run(op.Action, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(op.SQL(), qt.Equals, "")
		})
	}
}
