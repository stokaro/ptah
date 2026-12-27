package migrationfile_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/migrationfile"
)

func TestParseAtlasTxtar(t *testing.T) {
	c := qt.New(t)

	parsed, ok, err := migrationfile.ParseAtlasTxtar("20240305171146_seed.sql", `-- atlas:txtar

-- migration.sql --
INSERT INTO users (id, name) VALUES (1, 'Alice');

-- down.sql --
DELETE FROM users WHERE id = 1;
`)
	c.Assert(err, qt.IsNil)
	c.Assert(ok, qt.IsTrue)
	c.Assert(parsed.HasDown, qt.IsTrue)
	c.Assert(parsed.MigrationSQL, qt.Contains, "INSERT INTO users")
	c.Assert(parsed.DownSQL, qt.Contains, "DELETE FROM users")
}

func TestParseAtlasTxtarWithoutDown(t *testing.T) {
	c := qt.New(t)

	parsed, ok, err := migrationfile.ParseAtlasTxtar("20240305171146_seed.sql", `-- atlas:txtar

-- migration.sql --
INSERT INTO users (id, name) VALUES (1, 'Alice');
`)
	c.Assert(err, qt.IsNil)
	c.Assert(ok, qt.IsTrue)
	c.Assert(parsed.HasDown, qt.IsFalse)
	c.Assert(parsed.MigrationSQL, qt.Contains, "INSERT INTO users")
	c.Assert(parsed.DownSQL, qt.Equals, "")
}

func TestParseAtlasTxtarRequiresMigrationSection(t *testing.T) {
	c := qt.New(t)

	_, ok, err := migrationfile.ParseAtlasTxtar("20240305171146_seed.sql", `-- atlas:txtar

-- down.sql --
DELETE FROM users WHERE id = 1;
`)
	c.Assert(ok, qt.IsTrue)
	c.Assert(err, qt.ErrorMatches, `invalid Atlas txtar migration 20240305171146_seed.sql: missing migration.sql section`)
}

func TestParseAtlasTxtarRejectsSQLBeforeSection(t *testing.T) {
	c := qt.New(t)

	_, ok, err := migrationfile.ParseAtlasTxtar("20240305171146_seed.sql", `-- atlas:txtar
INSERT INTO users (id, name) VALUES (1, 'Alice');

-- migration.sql --
SELECT 1;
`)
	c.Assert(ok, qt.IsTrue)
	c.Assert(err, qt.ErrorMatches, `invalid Atlas txtar migration 20240305171146_seed.sql: SQL appears before the first txtar section`)
}

func TestParseAtlasTxtarIgnoresUnknownCommentMarkers(t *testing.T) {
	c := qt.New(t)

	parsed, ok, err := migrationfile.ParseAtlasTxtar("20240305171146_seed.sql", `-- atlas:txtar

-- migration.sql --
-- keep this comment --
INSERT INTO users (id, name) VALUES (1, 'Alice');

-- down.sql --
DELETE FROM users WHERE id = 1;
`)
	c.Assert(err, qt.IsNil)
	c.Assert(ok, qt.IsTrue)
	c.Assert(parsed.MigrationSQL, qt.Contains, "-- keep this comment --")
	c.Assert(parsed.MigrationSQL, qt.Contains, "INSERT INTO users")
	c.Assert(parsed.HasDown, qt.IsTrue)
}

func TestParseAtlasTxtarRejectsUnknownFileSections(t *testing.T) {
	for _, name := range []string{"schema.sql", "check.sql", "app.orders"} {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			sql := "-- atlas:txtar\n-- migration.sql --\nSELECT 1;\n-- " + name + " --\nSELECT 2;"
			_, ok, err := migrationfile.ParseAtlasTxtar("1_seed.sql", sql)
			c.Assert(ok, qt.IsTrue)
			c.Assert(err, qt.ErrorMatches, ".*unknown section .*"+name+".*migration.sql.*down.sql.*checks.sql.*checks/.*")
		})
	}
}

func TestParseAtlasTxtarRejectsHeaderDirectives(t *testing.T) {
	for _, line := range []string{"-- atlas:txmode none", "-- atlas:txmode bogus", "-- +ptah no_transaction=banana", "-- +ptah lock_timeout=5s"} {
		t.Run(line, func(t *testing.T) {
			c := qt.New(t)
			sql := "-- atlas:txtar\n-- An ordinary comment\n" + line + "\n-- migration.sql --\nSELECT 1;"
			_, ok, err := migrationfile.ParseAtlasTxtar("1_seed.sql", sql)
			c.Assert(ok, qt.IsTrue)
			c.Assert(err, qt.ErrorMatches, ".*1_seed.sql.*move .*migration.sql.*")
		})
	}
}
