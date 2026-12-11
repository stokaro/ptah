package scratchdb

// White-box testing required: dropDatabaseStatement is the drop a scratch
// database gets on an engine with no removal of its own, and the package sends
// it only to a live server, after Close or a failed provisioning, where the
// statement itself cannot be read back.

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
)

// The drop ends as the engine's cleanup ends every drop: bare on MySQL and
// MariaDB, and with SYNC and the drop settings on ClickHouse, whose server
// configuration can limit the size of a dropped table.
func TestDropDatabaseStatement(t *testing.T) {
	tests := []struct {
		dialect string
		want    string
	}{
		{dialect: platform.MySQL, want: "DROP DATABASE ptah_scratch_0"},
		{dialect: platform.MariaDB, want: "DROP DATABASE ptah_scratch_0"},
		{
			dialect: platform.ClickHouse,
			want:    "DROP DATABASE ptah_scratch_0 SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0",
		},
	}

	for _, test := range tests {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)

			got := dropDatabaseStatement(test.dialect, "ptah_scratch_0")

			c.Assert(got, qt.Equals, test.want)
		})
	}
}
