package roundingscan_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/roundingrules"
	"ptah.run/internal/roundingscan"
)

// providerEngine is an engine the process registry does not describe, as an
// executable provider's engine is not, whose provider declares the rounding
// conditions providerRules for the life of one test.
const providerEngine = "provider-rounding-engine"

var providerRules = descriptor.Rounding{
	Decimal:   "{column} <> CAST({column} AS {type})",
	RoundTrip: "{column} <> CAST(CAST({column} AS {type}) AS {held})",
}

// declareProviderRules declares providerRules for providerEngine until the
// test ends.
func declareProviderRules(c *qt.C) {
	release, err := roundingrules.Declare(providerRules, providerEngine)
	c.Assert(err, qt.IsNil)
	c.Cleanup(release)
}

// TestProviderRules_HappyPath reads a change on a provider's engine with the
// conditions its provider declares, as a built-in engine's change is read with
// its descriptor's: the change is listed, the record holds, the assertion a
// migration file carries asks the declared condition, and nothing refuses the
// change unread.
func TestProviderRules_HappyPath(t *testing.T) {
	c := qt.New(t)
	declareProviderRules(c)
	decimal := roundingscan.Change{Table: "prices", Column: "amount", HeldType: "decimal(10,3)", DeclaredType: "decimal(10,1)"}
	float := roundingscan.Change{Table: "prices", Column: "ratio", HeldType: "DOUBLE", DeclaredType: "INTEGER"}
	diff := &difftypes.SchemaDiff{TablesModified: []difftypes.TableDiff{{TableName: "prices", ColumnsModified: []difftypes.ColumnDiff{
		{ColumnName: "amount", Rounding: &difftypes.Rounding{HeldType: decimal.HeldType, DeclaredType: decimal.DeclaredType}},
		{ColumnName: "ratio", Rounding: &difftypes.Rounding{HeldType: float.HeldType, DeclaredType: float.DeclaredType}},
	}}}}

	c.Assert(roundingscan.Changes(diff, providerEngine), qt.DeepEquals, []roundingscan.Change{decimal, float})
	c.Assert(roundingscan.Check(providerEngine, decimal), qt.IsNil)
	c.Assert(roundingscan.Check(providerEngine, float), qt.IsNil)
	c.Assert(roundingscan.Unread(providerEngine, []roundingscan.Change{decimal}, "--allow-value-rounding"), qt.IsNil)
	got, err := roundingscan.Assertion(providerEngine, decimal)
	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.Equals, `SELECT CASE WHEN EXISTS (SELECT 1 FROM "prices" WHERE "amount" <> CAST("amount" AS decimal(10,1))) THEN 0 ELSE 1 END`)
	got, err = roundingscan.Assertion(providerEngine, float)
	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.Equals, `SELECT CASE WHEN EXISTS (SELECT 1 FROM "prices" WHERE "ratio" <> CAST(CAST("ratio" AS INTEGER) AS DOUBLE)) THEN 0 ELSE 1 END`)
}

// TestProviderRules_FailurePath refuses what the declared conditions do not
// read: a temporal change where the provider states no temporal condition, as
// a built-in engine's is refused, and every change once the declaration ends,
// as on the engine of a provider that declares none.
func TestProviderRules_FailurePath(t *testing.T) {
	temporal := roundingscan.Change{Table: "events", Column: "at", HeldType: "timestamp(6)", DeclaredType: "timestamp(0)", Temporal: true}
	decimal := roundingscan.Change{Table: "prices", Column: "amount", HeldType: "decimal(10,3)", DeclaredType: "decimal(10,1)"}
	t.Run("a kind no condition reads", func(t *testing.T) {
		c := qt.New(t)
		declareProviderRules(c)

		c.Assert(roundingscan.Check(providerEngine, temporal), qt.ErrorMatches,
			`dialect "provider-rounding-engine" reads no value of such a change`)
		got, err := roundingscan.Assertion(providerEngine, temporal)
		c.Assert(err, qt.ErrorMatches, `read the values of column "at" of table "events": dialect "provider-rounding-engine" reads no value of such a change`)
		c.Assert(got, qt.Equals, "")
	})
	t.Run("no declaration", func(t *testing.T) {
		c := qt.New(t)

		c.Assert(roundingscan.Check(providerEngine, decimal), qt.ErrorMatches,
			`dialect "provider-rounding-engine" has no descriptor, and its provider states no rounding conditions, so this build reads no value of such a change on it`)
		c.Assert(roundingscan.Unread(providerEngine, []roundingscan.Change{decimal}, "--allow-value-rounding"), qt.ErrorMatches,
			`refusing a type change that can round or cut a value or remove a time zone on provider-rounding-engine, an engine whose values Ptah cannot read: .*`)
	})
}
