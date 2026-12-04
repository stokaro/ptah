package planner_test

import (
	"regexp"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// nullSafeCurrent is the ClickHouse table the storage-plan rows change.
const nullSafeCurrent = "CREATE TABLE t (id Int32, n Nullable(Int32), d UInt8, e Date) ENGINE = MergeTree ORDER BY id;"

// nullSafeChanges each give the existing table a clause that stores the
// null-safe comparison, so the plan is an ALTER rather than a CREATE.
var nullSafeChanges = []struct {
	name, desired, subject string
}{
	{
		name:    "a column added",
		desired: "CREATE TABLE t (id Int32, n Nullable(Int32), d UInt8, e Date, m UInt8 MATERIALIZED n <=> 0) ENGINE = MergeTree ORDER BY id;",
		subject: `the MATERIALIZED expression of column "m"`,
	},
	{
		name:    "a default set",
		desired: "CREATE TABLE t (id Int32, n Nullable(Int32), d UInt8 DEFAULT n <=> 0, e Date) ENGINE = MergeTree ORDER BY id;",
		subject: `the DEFAULT expression of column "d"`,
	},
	{
		name:    "an index added",
		desired: "CREATE TABLE t (id Int32, n Nullable(Int32), d UInt8, e Date, INDEX i n <=> 0 TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY id;",
		subject: `the key of index "i" on table "t"`,
	},
	{
		name:    "a TTL set",
		desired: "CREATE TABLE t (id Int32, n Nullable(Int32), d UInt8, e Date) ENGINE = MergeTree ORDER BY id TTL e + INTERVAL 1 DAY WHERE n <=> 0;",
		subject: `the TTL of table "t"`,
	},
	{
		name:    "a CHECK added",
		desired: "CREATE TABLE t (id Int32, n Nullable(Int32), d UInt8, e Date, CONSTRAINT c CHECK n <=> n) ENGINE = MergeTree ORDER BY id;",
		subject: `the CHECK "c" of table "t"`,
	},
}

// nullSafeSchema reads a ClickHouse SQL schema.
func nullSafeSchema(c *qt.C, source string) *schemamodel.Database {
	c.Helper()
	database, _, err := sqlschema.ReadWith(c.Context(), []byte(source), platform.ClickHouse, nil,
		sqlschema.Options{Owners: builtintest.Runtime().SQL()})
	c.Assert(err, qt.IsNil)
	return &database
}

// planNullSafe plans the change from nullSafeCurrent to desired under caps.
func planNullSafe(c *qt.C, desired string, caps capability.Capabilities) ([]string, error) {
	c.Helper()
	engine := must.Must(builtin.New())
	diff, err := schemadiff.CompareSchemas(c.Context(), nullSafeSchema(c, desired), nullSafeSchema(c, nullSafeCurrent), platform.ClickHouse, engine)
	c.Assert(err, qt.IsNil)
	return planner.GenerateSchemaDiffSQLStatementsWithOptions(c.Context(), engine, diff, platform.ClickHouse,
		planext.Options{Capabilities: caps})
}

// TestPlanStoredNullSafeComparison_HappyPath plans each change on
// ClickHouse2510 with the comparison as written.
func TestPlanStoredNullSafeComparison_HappyPath(t *testing.T) {
	for _, change := range nullSafeChanges {
		t.Run(change.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := planNullSafe(c, change.desired, capability.ClickHouse2510())

			c.Assert(err, qt.IsNil)
			c.Assert(strings.Join(statements, "\n"), qt.Contains, "<=>")
		})
	}
}

// TestPlanStoredNullSafeComparison_FailurePath refuses each change on the
// presets below 25.10. A live apply plans with the capabilities of the
// server's version, so a 24.10 or 25.8 server reaches this refusal before any
// statement runs.
func TestPlanStoredNullSafeComparison_FailurePath(t *testing.T) {
	presets := []struct {
		name string
		caps capability.Capabilities
	}{
		{name: "ClickHouse24", caps: capability.ClickHouse24()},
		{name: "ClickHouse2411", caps: capability.ClickHouse2411()},
	}
	for _, preset := range presets {
		for _, change := range nullSafeChanges {
			t.Run(preset.name+"/"+change.name, func(t *testing.T) {
				c := qt.New(t)

				statements, err := planNullSafe(c, change.desired, preset.caps)

				c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
				c.Assert(err, qt.ErrorMatches, `(?s).*`+regexp.QuoteMeta("ClickHouse: "+change.subject+" holds the null-safe comparison <=>")+`.*`)
				c.Assert(statements, qt.IsNil)
			})
		}
	}
}
