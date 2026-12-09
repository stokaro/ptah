package roundingscan_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/roundingrules"
	"ptah.run/internal/roundingscan"
	"ptah.run/internal/typechange"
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

// TestProviderRulesReadUndescribedTypes_HappyPath reads the changes a
// provider's engine has no descriptor to classify by: YDB's unsigned integer
// made narrower, which a round trip reads, and a plain numeric under bigint,
// which the decimal condition reads because nothing states that the numeric
// holds no fraction. A record of either holds, and the assertion a migration
// file carries asks the declared condition.
func TestProviderRulesReadUndescribedTypes_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		change roundingscan.Change
		want   string
	}{
		{name: "a narrower unsigned integer",
			change: roundingscan.Change{Table: "stock", Column: "units", HeldType: "Uint64", DeclaredType: "Uint32"},
			want:   `SELECT CASE WHEN EXISTS (SELECT 1 FROM "stock" WHERE "units" <> CAST(CAST("units" AS Uint32) AS Uint64)) THEN 0 ELSE 1 END`},
		{name: "a plain numeric under bigint",
			change: roundingscan.Change{Table: "prices", Column: "amount", HeldType: "numeric", DeclaredType: "bigint"},
			want:   `SELECT CASE WHEN EXISTS (SELECT 1 FROM "prices" WHERE "amount" <> CAST("amount" AS bigint)) THEN 0 ELSE 1 END`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			declareProviderRules(c)

			c.Assert(roundingscan.Check(providerEngine, test.change), qt.IsNil)
			got, err := roundingscan.Assertion(providerEngine, test.change)
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, test.want)
		})
	}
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

// TestProviderRulesStatementType_HappyPath reads the type a plan converts a
// column to on a provider's engine as the type the comparison declares,
// whatever form the provider renders the conversion in: a form the generic
// parser reads, one it does not, and a rebuild of the table with no ALTER at
// all. A saved plan's record is then held to that type.
func TestProviderRulesStatementType_HappyPath(t *testing.T) {
	change := roundingscan.Change{Table: "prices", Column: "amount", HeldType: "decimal(10,3)", DeclaredType: "decimal(10,1)"}
	tests := []struct {
		name       string
		statements []string
	}{
		{name: "an ALTER the generic parser reads", statements: []string{`ALTER TABLE prices ALTER COLUMN amount SET DATA TYPE Decimal(10,2)`}},
		{name: "a MODIFY the generic parser does not read", statements: []string{"ALTER TABLE `prices` MODIFY COLUMN `amount` Decimal(10,1)"}},
		{name: "a rebuild of the table", statements: []string{
			`CREATE TABLE prices_new (amount decimal(10,1))`,
			`INSERT INTO prices_new SELECT CAST(amount AS decimal(10,1)) FROM prices`,
			`DROP TABLE prices`,
			`ALTER TABLE prices_new RENAME TO prices`,
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			declareProviderRules(c)

			got, err := roundingscan.StatementType(providerEngine, test.statements, change, typechange.Domains{})
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, "decimal(10,1)")
			c.Assert(roundingscan.CheckStatements(providerEngine, test.statements, change), qt.IsNil)
		})
	}
}

// TestProviderRulesStatementType_FailurePath refuses a change on a provider's
// engine whose comparison declares no type: there is nothing to read the
// values against.
func TestProviderRulesStatementType_FailurePath(t *testing.T) {
	c := qt.New(t)
	declareProviderRules(c)
	change := roundingscan.Change{Table: "prices", Column: "amount", HeldType: "decimal(10,3)"}
	statements := []string{"ALTER TABLE `prices` MODIFY COLUMN `amount` Decimal(10,1)"}

	got, err := roundingscan.StatementType(providerEngine, statements, change, typechange.Domains{})
	c.Assert(err, qt.ErrorMatches, `the comparison declares no type for column "amount" of table "prices"`)
	c.Assert(got, qt.Equals, "")
	c.Assert(roundingscan.CheckStatements(providerEngine, statements, change), qt.ErrorMatches,
		`the comparison declares no type for column "amount" of table "prices"`)
}

// readingEngine is an engine whose provider declares readingRules: YDB's
// conditions, each a round trip in the type the column holds, and the
// readings of its Float, Double, Timestamp and Datetime.
const readingEngine = "provider-reading-engine"

var readingRules = descriptor.Rounding{
	Decimal:   "{column} IS DISTINCT FROM CAST(CAST({column} AS {type}) AS {held})",
	Temporal:  "{column} IS DISTINCT FROM CAST(CAST({column} AS {type}) AS {held})",
	RoundTrip: "{column} IS DISTINCT FROM CAST(CAST({column} AS {type}) AS {held})",
	Domains:   map[string]string{"decimal": "Decimal{args}"},
	Readings:  map[string]string{"float": "float4", "double": "float8", "timestamp": "timestamp(6)", "datetime": "timestamp(0)"},
}

// TestProviderRulesReadings_HappyPath holds a record to the readings its
// provider declares: Double under Float keeps fewer significant digits, and
// Timestamp under Datetime drops the fraction of a second, a Datetime and an
// integer convert a time and a number, read with the round trip, and Datetime
// under Float counts every value, since no round trip reads it. The check a
// migration file carries converts with the engine's own types, never with a
// reading, and names the loss the reading shows.
func TestProviderRulesReadings_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		change   roundingscan.Change
		want     string
		wantLoss string
	}{
		{name: "a double under a 32-bit float",
			change: roundingscan.Change{Table: "prices", Column: "ratio", HeldType: "Double", DeclaredType: "Float"},
			want: `SELECT CASE WHEN EXISTS (SELECT 1 FROM "prices" WHERE "ratio" IS DISTINCT FROM CAST(CAST("ratio" AS Float) AS Double)) ` +
				`THEN 0 ELSE 1 END`,
			wantLoss: "keeps fewer significant digits"},
		{name: "a timestamp under a datetime of whole seconds",
			change: roundingscan.Change{Table: "events", Column: "at", HeldType: "Timestamp", DeclaredType: "Datetime", Temporal: true},
			want: `SELECT CASE WHEN EXISTS (SELECT 1 FROM "events" WHERE "at" IS DISTINCT FROM CAST(CAST("at" AS Datetime) AS Timestamp)) ` +
				`THEN 0 ELSE 1 END`,
			wantLoss: "keeps fewer digits after the point"},
		{name: "a datetime under an integer, read with the round trip",
			change: roundingscan.Change{Table: "events", Column: "at", HeldType: "Datetime", DeclaredType: "Int32", Temporal: true},
			want: `SELECT CASE WHEN EXISTS (SELECT 1 FROM "events" WHERE "at" IS DISTINCT FROM CAST(CAST("at" AS Int32) AS Datetime)) ` +
				`THEN 0 ELSE 1 END`,
			wantLoss: "converts a time to a number"},
		{name: "an integer under a datetime, read with the round trip",
			change: roundingscan.Change{Table: "events", Column: "at", HeldType: "Int64", DeclaredType: "Datetime", Temporal: true},
			want: `SELECT CASE WHEN EXISTS (SELECT 1 FROM "events" WHERE "at" IS DISTINCT FROM CAST(CAST("at" AS Datetime) AS Int64)) ` +
				`THEN 0 ELSE 1 END`,
			wantLoss: "converts a number to a time"},
		{name: "a datetime under a float, which no round trip reads, so every value counts",
			change:   roundingscan.Change{Table: "events", Column: "at", HeldType: "Datetime", DeclaredType: "Float", Unread: true},
			want:     `SELECT CASE WHEN EXISTS (SELECT 1 FROM "events" WHERE "at" IS NOT NULL) THEN 0 ELSE 1 END`,
			wantLoss: "converts from or to a type Ptah reads no values of"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			release, err := roundingrules.Declare(readingRules, readingEngine)
			c.Assert(err, qt.IsNil)
			c.Cleanup(release)

			c.Assert(roundingscan.Check(readingEngine, test.change), qt.IsNil)
			got, err := roundingscan.Assertion(readingEngine, test.change)
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, test.want)
			c.Assert(roundingscan.WordingOf(readingEngine, test.change).Loss, qt.Equals, test.wantLoss)
		})
	}
}

// TestProviderRulesReadings_FailurePath refuses the same records on the
// engine of a provider that states the conditions without the readings. Read
// as spelled, Double and Float are floats of no size Ptah knows, and Datetime
// holds the digits Timestamp does, so neither change alters a stored value.
func TestProviderRulesReadings_FailurePath(t *testing.T) {
	tests := []struct {
		name   string
		change roundingscan.Change
		want   string
	}{
		{name: "a double under a float",
			change: roundingscan.Change{Table: "prices", Column: "ratio", HeldType: "Double", DeclaredType: "Float"},
			want:   `Double under Float is not a change that alters a stored value without an error`},
		{name: "a timestamp under a datetime",
			change: roundingscan.Change{Table: "events", Column: "at", HeldType: "Timestamp", DeclaredType: "Datetime", Temporal: true},
			want:   `Timestamp under Datetime is not a change that alters a stored value without an error`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			unread := readingRules
			unread.Readings = nil
			release, err := roundingrules.Declare(unread, readingEngine)
			c.Assert(err, qt.IsNil)
			c.Cleanup(release)

			c.Assert(roundingscan.Check(readingEngine, test.change), qt.ErrorMatches, test.want)
		})
	}
}
