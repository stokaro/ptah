//go:build integration

package integration_test

import (
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/dbtarget"
)

func TestPostgreSQLHCLTypeAliasesCompareAndApplyE2E(t *testing.T) {
	c := qt.New(t)
	description := writeDescription(c, "types.hcl", `
schema "public" {}
table "measurements" {
  schema = schema.public
  column "label" { type = character_varying(10) }
  column "measure" { type = double_precision }
  column "flags" { type = bit_varying(4) }
  column "duration" { type = day_to_second(4) }
}`)
	matching := databaseBuiltFrom(c, `
CREATE TABLE measurements (
  label varchar(10) NOT NULL,
  measure double precision NOT NULL,
  flags bit varying(4) NOT NULL,
  duration interval day to second(4) NOT NULL
);`)
	compared := runPtahIn(c, "schema", "compare", "--db-url", matching, "--schema-file", description, "--exit-code")
	c.Assert(compared.ExitCode, qt.Equals, 0, historyComment(compared))

	empty, _ := scratchReplayDatabase(c)
	applied := runPtahIn(c, "schema", "apply", "--db-url", empty, "--schema-file", description, "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	const storedTypes = `SELECT format_type(a.atttypid, a.atttypmod)
FROM pg_catalog.pg_attribute a WHERE a.attrelid = 'measurements'::regclass AND a.attnum > 0`
	c.Assert(catalogReadBack(c, empty, []string{storedTypes}), qt.DeepEquals, catalogReadBack(c, matching, []string{storedTypes}))
}

func TestSQLiteHCLTypeAliasesApplyE2E(t *testing.T) {
	c := qt.New(t)
	target := "sqlite://" + filepath.Join(c.TempDir(), "types.db")
	description := writeDescription(c, "types.hcl", `
table "measurements" {
  column "label" { type = varying_character(10) }
  column "measure" { type = double_precision }
}`)
	applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", description, "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	const storedTypes = `SELECT lower(type) FROM pragma_table_info('measurements')`
	c.Assert(catalogReadBack(c, target, []string{storedTypes}), qt.DeepEquals, [][]string{{"double precision", "varying character(10)"}})
}

func TestClickHouseHCLTypeStringsApplyE2E(t *testing.T) {
	c := qt.New(t)
	target := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
	description := writeDescription(c, "types.hcl", `
table "measurements" {
  column "id" { type = UInt64 }
  column "label" { type = Enum("a", "O'Reilly") }
  column "recorded" { type = DateTime64(3, "UTC") }
  primary_key { columns = [column.id] }
}`)
	applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", description, "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	applyEngineFile(c, target, platform.ClickHouse, `INSERT INTO measurements VALUES (1, 'O''Reilly', '2026-10-10 00:00:00.123');`)
	const storedValues = `SELECT concat(toString(label), ' / ', toString(recorded, 'UTC')) FROM measurements`
	c.Assert(catalogReadBack(c, target, []string{storedValues}), qt.DeepEquals, [][]string{{"O'Reilly / 2026-10-10 00:00:00.123"}})
	compared := runPtahIn(c, "schema", "compare", "--db-url", target, "--schema-file", description, "--exit-code")
	c.Assert(compared.ExitCode, qt.Equals, 0, historyComment(compared))
}
