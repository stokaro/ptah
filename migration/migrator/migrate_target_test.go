package migrator_test

import (
	"context"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/migration/migrator"
)

// targetMigrations are the versions 1, 2 and 10, each creating one table.
var targetMigrations = fstest.MapFS{
	"0000000001_a.up.sql":   {Data: []byte("CREATE TABLE t1 (id INTEGER);\n")},
	"0000000001_a.down.sql": {Data: []byte("DROP TABLE t1;\n")},
	"0000000002_b.up.sql":   {Data: []byte("CREATE TABLE t2 (id INTEGER);\n")},
	"0000000002_b.down.sql": {Data: []byte("DROP TABLE t2;\n")},
	"0000000010_c.up.sql":   {Data: []byte("CREATE TABLE t10 (id INTEGER);\n")},
	"0000000010_c.down.sql": {Data: []byte("DROP TABLE t10;\n")},
}

// newTargetMigrator opens an empty database and a migrator over
// targetMigrations, with the migrations up to applied applied.
func newTargetMigrator(c *qt.C, applied int64) (*dbschema.DatabaseConnection, *migrator.Migrator) {
	c.Helper()
	conn := sqliteConnection(c, "target.db")
	mig, err := migrator.NewFSMigrator(conn, targetMigrations)
	c.Assert(err, qt.IsNil)
	c.Assert(mig.MigrateUpWithOptions(c.Context(), migrator.MigrateUpOptions{TargetVersion: applied}), qt.IsNil)
	return conn, mig
}

// createdTables lists the tables the migrations created.
func createdTables(c *qt.C, conn *dbschema.DatabaseConnection) []string {
	c.Helper()
	rows, err := conn.QueryContext(c.Context(),
		"SELECT name FROM sqlite_master WHERE type = 'table' AND name GLOB 't[0-9]*' ORDER BY rowid")
	c.Assert(err, qt.IsNil)
	defer func() { _ = rows.Close() }()
	var tables []string
	for rows.Next() {
		var name string
		c.Assert(rows.Scan(&name), qt.IsNil)
		tables = append(tables, name)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return tables
}

// moveTo is a call that takes the database to a target version.
type moveTo func(mig *migrator.Migrator, ctx context.Context, target int64) error

func downWithPreflight(mig *migrator.Migrator, ctx context.Context, target int64) error {
	return mig.MigrateDownToWithPreflight(ctx, target, nil)
}

// A target that names no state the call can reach is refused before anything
// changes. A negative one would otherwise be below every migration, and roll
// all of them back.
func TestMigrateTarget_FailurePath(t *testing.T) {
	all := []string{"t1", "t2", "t10"}
	tests := []struct {
		name    string
		applied int64
		move    moveTo
		target  int64
		wantErr string
		want    []string
	}{
		{
			name: "MigrateTo, negative", applied: 10, move: (*migrator.Migrator).MigrateTo, target: -1,
			wantErr: `target version must be greater than or equal to zero`, want: all,
		},
		{
			name: "MigrateDownTo, negative", applied: 10, move: (*migrator.Migrator).MigrateDownTo, target: -1,
			wantErr: `target version must be greater than or equal to zero`, want: all,
		},
		{
			name: "MigrateDownToWithPreflight, negative", applied: 10, move: downWithPreflight, target: -1,
			wantErr: `target version must be greater than or equal to zero`, want: all,
		},
		{
			name: "MigrateTo, above the newest migration", applied: 10, move: (*migrator.Migrator).MigrateTo, target: 77,
			wantErr: `target version 77 was not found in the migration provider`, want: all,
		},
		{
			name: "MigrateTo, above the newest one with pending ones", applied: 1, move: (*migrator.Migrator).MigrateTo, target: 77,
			wantErr: `target version 77 was not found in the migration provider`, want: []string{"t1"},
		},
		{
			name: "MigrateTo, between two pending migrations", applied: 1, move: (*migrator.Migrator).MigrateTo, target: 5,
			wantErr: `target version 5 was not found in the migration provider`, want: []string{"t1"},
		},
		{
			name: "MigrateTo, between two applied migrations", applied: 10, move: (*migrator.Migrator).MigrateTo, target: 5,
			wantErr: `target version 5 is below current version 10 but is not applied`, want: all,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn, mig := newTargetMigrator(c, test.applied)

			err := test.move(mig, c.Context(), test.target)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(createdTables(c, conn), qt.DeepEquals, test.want)
		})
	}
}

func TestMigrateTarget_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		applied int64
		move    moveTo
		target  int64
		want    []string
	}{
		{name: "MigrateTo, up", applied: 1, move: (*migrator.Migrator).MigrateTo, target: 2, want: []string{"t1", "t2"}},
		{name: "MigrateTo, down", applied: 10, move: (*migrator.Migrator).MigrateTo, target: 1, want: []string{"t1"}},
		{name: "MigrateTo, down to nothing", applied: 10, move: (*migrator.Migrator).MigrateTo, target: 0},
		{name: "MigrateDownTo, down to nothing", applied: 10, move: (*migrator.Migrator).MigrateDownTo, target: 0},
		{
			name: "MigrateDownTo, a version no migration carries", applied: 10,
			move: (*migrator.Migrator).MigrateDownTo, target: 5, want: []string{"t1", "t2"},
		},
		{
			name: "MigrateDownTo, above the current version", applied: 1,
			move: (*migrator.Migrator).MigrateDownTo, target: 77, want: []string{"t1"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn, mig := newTargetMigrator(c, test.applied)

			err := test.move(mig, c.Context(), test.target)

			c.Assert(err, qt.IsNil)
			c.Assert(createdTables(c, conn), qt.DeepEquals, test.want)
		})
	}
}
