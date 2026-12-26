package flywayfile_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/flywayfile"
)

// The names were run by Flyway 13.15.0 against H2: each file created a table, and
// the tables `flyway migrate` left behind are the rows with migrate set.
func TestCallbacks(t *testing.T) {
	tests := []struct {
		name     string
		callback bool
		migrate  bool
	}{
		{name: "beforeMigrate.sql", callback: true, migrate: true},
		{name: "beforeMigrate__in_sub.sql", callback: true, migrate: true},
		{name: "afterMigrate__a__b.SQL", callback: true, migrate: true},
		{name: "afterVersioned.sql", callback: true, migrate: true},
		{name: "createSchema.sql", callback: true, migrate: true},
		{name: "afterConnect.sql", callback: true, migrate: true},
		{name: "beforeInfo.sql", callback: true},
		{name: "afterClean__x.sql", callback: true},
		{name: "beforeUndo.sql", callback: true},
		{name: "afterMigrateFoo.sql"},
		{name: "BeforeMigrate.sql"},
		{name: "beforeMigrate_x.sql"},
		{name: "beforeMigrate.txt"},
		{name: "V1__a.sql"},
		{name: "sql"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(flywayfile.IsCallback(test.name), qt.Equals, test.callback)
			c.Assert(flywayfile.CallbackRunsOnMigrate(test.name), qt.Equals, test.migrate)
		})
	}
}
