//go:build integration

package valuerounding_test

import (
	"os"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
)

// A rollback derived with --plan runs no down file, so no check a generated
// down file carries reaches it. The derived ALTER that narrows a widened
// column back runs over the rows written since the widening, and the command
// reads them before it runs, as `schema apply` reads them.

const (
	// derivedRead reads the column's type and its values, in id order.
	derivedRead = "SELECT format_type(atttypid, atttypmod) || '|' || " +
		"(SELECT string_agg(amount::text, ',' ORDER BY id) FROM prices) " +
		"FROM pg_attribute WHERE attrelid = 'prices'::regclass AND attname = 'amount'"
	// derivedLaterRows hold a value the target version's scale has no room for.
	derivedLaterRows = "INSERT INTO prices VALUES (1, 1.234), (2, 1.5)"
	// derivedFittingRows hold only values the target version's scale keeps.
	derivedFittingRows = "INSERT INTO prices VALUES (1, 1.200), (2, 1.5)"
)

// derivedSurface is a shipped path that derives a rollback with --plan.
type derivedSurface struct {
	rollbackSurface
	plan []string
}

// derivedSurfaces are the native command and the compatibility command, which
// forwards --plan to it. The compatibility command refuses --plan with
// --format, so that path derives nothing.
var derivedSurfaces = []derivedSurface{
	{rollbackSurface: rollbackSurfaces[0], plan: []string{"--plan", "--shadow-db", "{shadow}"}},
	{rollbackSurface: rollbackSurfaces[1], plan: []string{"--plan", "--dev-url", "{shadow}"}},
}

// widenedHistory writes an Atlas-format directory that creates prices with
// one digit after the point and then widens the column to three, with no down
// file, applies it on a database of its own through the surface, and inserts
// rows. It returns the target and the directory.
func widenedHistory(c *qt.C, surface derivedSurface, rows string) (target, dir string) {
	c.Helper()
	dir = c.TempDir()
	root, err := os.OpenRoot(dir)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(root.Close(), qt.IsNil) })
	c.Assert(root.WriteFile("20240101000001_create_prices.sql", []byte(rollbackNarrowTable), 0o600), qt.IsNil)
	c.Assert(root.WriteFile("20240101000002_widen_prices.sql",
		[]byte("ALTER TABLE prices ALTER COLUMN amount TYPE numeric(8,3);\n"), 0o600), qt.IsNil)
	hashRollbackDirectory(c, dir)
	target = postgresServer.scratch(c)
	applied := surface.run(c, target, dir, "", surface.apply, nil)
	c.Assert(applied.ExitCode, qt.Equals, 0, outcome(applied))
	run(c, target, rows)
	return target, dir
}

// TestMigrationsDownPlanRefusesValuesInsertedAfterWideningE2E derives the
// rollback of the widening over a row written after it. The command refuses
// before any statement runs, names the column and the request, and the column
// keeps its type and the row its digits.
func TestMigrationsDownPlanRefusesValuesInsertedAfterWideningE2E(t *testing.T) {
	for _, surface := range derivedSurfaces {
		t.Run(surface.name, func(t *testing.T) {
			c := qt.New(t)
			target, dir := widenedHistory(c, surface, derivedLaterRows)
			shadow := postgresServer.scratch(c)

			result := surface.run(c, target, dir, shadow, slices.Concat(surface.rollbackSurface.down, surface.plan), nil)

			c.Assert(result.ExitCode, qt.Equals, surface.failure, outcome(result))
			c.Assert(result.Stderr, qt.Contains, refusal)
			c.Assert(result.Stderr, qt.Contains, `column "amount" of table "public.prices" from numeric(8,3) to NUMERIC(8,1), where 1 row holds a value`)
			c.Assert(result.Stderr, qt.Contains, "or ask for the change with "+surface.request)
			c.Assert(result.Stdout, qt.Not(qt.Contains), "Derived rollback plan")
			c.Assert(read(c, target, derivedRead), qt.Equals, "numeric(8,3)|1.234,1.500")
		})
	}
}

// TestMigrationsDownPlanKeepsFittingValuesE2E is the control: every row holds
// a value the target version's scale keeps, so the derived rollback runs and
// the values read back unchanged under the narrower type.
func TestMigrationsDownPlanKeepsFittingValuesE2E(t *testing.T) {
	for _, surface := range derivedSurfaces {
		t.Run(surface.name, func(t *testing.T) {
			c := qt.New(t)
			target, dir := widenedHistory(c, surface, derivedFittingRows)
			shadow := postgresServer.scratch(c)

			result := surface.run(c, target, dir, shadow, slices.Concat(surface.rollbackSurface.down, surface.plan), nil)

			c.Assert(result.ExitCode, qt.Equals, 0, outcome(result))
			c.Assert(result.Stdout, qt.Contains, `ALTER TABLE "public"."prices" ALTER COLUMN "amount" TYPE NUMERIC(8,1)`)
			c.Assert(result.Stderr, qt.Not(qt.Contains), "without a scan of the values")
			c.Assert(read(c, target, derivedRead), qt.Equals, "numeric(8,1)|1.2,1.5")
		})
	}
}

// TestMigrationsDownPlanRoundsValuesOnRequestE2E asks for the change with the
// surface's request. The run warns of the column, applies the derived
// rollback, and the value reads back as PostgreSQL rounded it.
func TestMigrationsDownPlanRoundsValuesOnRequestE2E(t *testing.T) {
	for _, surface := range derivedSurfaces {
		t.Run(surface.name, func(t *testing.T) {
			c := qt.New(t)
			target, dir := widenedHistory(c, surface, derivedLaterRows)
			shadow := postgresServer.scratch(c)

			result := surface.run(c, target, dir, shadow,
				slices.Concat(surface.rollbackSurface.down, surface.plan, surface.allow), surface.env)

			c.Assert(result.ExitCode, qt.Equals, 0, outcome(result))
			c.Assert(result.Stderr, qt.Contains, `column "amount" of table "public.prices" changes from numeric(8,3) to NUMERIC(8,1), `+
				"which keeps fewer digits after the point, without a scan of the values the table holds")
			c.Assert(read(c, target, derivedRead), qt.Equals, "numeric(8,1)|1.2,1.5")
		})
	}
}

// derivedZonedRead reads the column's type and its value at UTC.
const derivedZonedRead = "SELECT format_type(atttypid, atttypmod) || '|' || " +
	"(SELECT to_char(at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') FROM events) " +
	"FROM pg_attribute WHERE attrelid = 'events'::regclass AND attname = 'at'"

// zonedHistory writes an Atlas-format directory that creates events with a
// timestamp and then turns it into a timestamptz, with no down file, applies
// it through the surface, and stores a value written with a non-UTC offset.
// It returns the target and the directory.
func zonedHistory(c *qt.C, surface derivedSurface) (target, dir string) {
	c.Helper()
	dir = c.TempDir()
	root, err := os.OpenRoot(dir)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(root.Close(), qt.IsNil) })
	c.Assert(root.WriteFile("20240101000001_create_events.sql",
		[]byte("CREATE TABLE events (id int PRIMARY KEY, at timestamp(0));\n"), 0o600), qt.IsNil)
	c.Assert(root.WriteFile("20240101000002_zone_events.sql",
		[]byte("ALTER TABLE events ALTER COLUMN at TYPE timestamptz(0);\n"), 0o600), qt.IsNil)
	hashRollbackDirectory(c, dir)
	target = postgresServer.scratch(c)
	applied := surface.run(c, target, dir, "", surface.apply, nil)
	c.Assert(applied.ExitCode, qt.Equals, 0, outcome(applied))
	run(c, target, "INSERT INTO events VALUES (1, '2024-11-03 05:30:00+02')")
	return target, dir
}

// TestMigrationsDownPlanRefusesDroppingAZoneE2E derives the rollback of a
// timestamp turned into a timestamptz over a row stored since. The derived
// ALTER would drop each value's offset, so the command refuses before any
// statement runs, and the column keeps its zone and the row its instant.
func TestMigrationsDownPlanRefusesDroppingAZoneE2E(t *testing.T) {
	for _, surface := range derivedSurfaces {
		t.Run(surface.name, func(t *testing.T) {
			c := qt.New(t)
			target, dir := zonedHistory(c, surface)
			shadow := postgresServer.scratch(c)

			result := surface.run(c, target, dir, shadow, slices.Concat(surface.rollbackSurface.down, surface.plan), nil)

			c.Assert(result.ExitCode, qt.Equals, surface.failure, outcome(result))
			c.Assert(result.Stderr, qt.Contains, `column "at" of table "public.events" from timestamptz(0) to `)
			c.Assert(result.Stderr, qt.Contains, "where 1 row holds a value whose time zone or offset the new type removes")
			c.Assert(result.Stdout, qt.Not(qt.Contains), "Derived rollback plan")
			c.Assert(read(c, target, derivedZonedRead), qt.Equals, "timestamp(0) with time zone|2024-11-03 03:30:00")
		})
	}
}
