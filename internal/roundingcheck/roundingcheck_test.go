package roundingcheck_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/roundingcheck"
	"ptah.run/internal/roundingscan"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

var (
	prices = roundingscan.Change{Table: "public.prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"}
	// events names its column with a directive in it, which a comment must not
	// carry as one.
	events = roundingscan.Change{
		Table: "events", Column: "at +ptah no_transaction", HeldType: "timestamp(6)", DeclaredType: "timestamp(0)", Temporal: true,
	}
)

// TestChecked_HappyPath writes, for each change, the comment and the check a migration
// file carries, in the order of the changes.
func TestChecked_HappyPath(t *testing.T) {
	c := qt.New(t)

	block, err := roundingcheck.Checked("postgres", []roundingscan.Change{prices, events})

	c.Assert(err, qt.IsNil)
	c.Assert(block, qt.Equals, `-- column "amount" of table "public.prices" goes from numeric(8,3) to numeric(8,1), `+
		`which keeps fewer digits after the point; the check refuses the migration while a row holds a value the server `+
		`would round or cut
-- +ptah check kind=rounded-values name="public.prices.amount" assert="SELECT CASE WHEN EXISTS (SELECT 1 FROM `+
		`""public"".""prices"" WHERE CAST(""amount"" AS numeric) IS DISTINCT FROM CAST(""amount"" AS numeric(8,1))) `+
		`THEN 0 ELSE 1 END"
-- column "at + ptah no_transaction" of table "events" goes from timestamp(6) to timestamp(0), which keeps fewer `+
		`digits after the point; the check refuses the migration while a row holds a value the server would round or cut
-- +ptah check kind=rounded-values name="events.at +ptah no_transaction" assert="SELECT CASE WHEN EXISTS (SELECT 1 `+
		`FROM ""events"" WHERE CAST(""at +ptah no_transaction"" AS timestamp) IS DISTINCT FROM `+
		`CAST(""at +ptah no_transaction"" AS timestamp(0))) THEN 0 ELSE 1 END"
`)
}

// TestChecked_NamesWhatTheChangeTakes writes, for each kind of loss, the comment
// that names it and the kind of check that guards it: a float keeps fewer
// significant digits, a float under a decimal keeps fewer digits after the point,
// a date removes the time of day, and an array that removes a zone is a
// time-zone-loss check like a scalar one.
func TestChecked_NamesWhatTheChangeTakes(t *testing.T) {
	tests := []struct {
		name   string
		change roundingscan.Change
		want   string
	}{
		{"a decimal under a float",
			roundingscan.Change{Table: "prices", Column: "ratio", HeldType: "numeric(20,9)", DeclaredType: "double precision"},
			`-- column "ratio" of table "prices" goes from numeric(20,9) to double precision, which keeps fewer significant ` +
				`digits; the check refuses the migration while a row holds a value the server would round
-- +ptah check kind=rounded-values name="prices.ratio" assert="SELECT CASE WHEN EXISTS (SELECT 1 FROM ""prices"" ` +
				`WHERE CAST(""ratio"" AS numeric) IS DISTINCT FROM CAST(CAST(""ratio"" AS double precision) AS numeric)) ` +
				`THEN 0 ELSE 1 END"
`},
		{"a float under a decimal",
			roundingscan.Change{Table: "prices", Column: "ratio", HeldType: "double precision", DeclaredType: "numeric(20,9)"},
			`-- column "ratio" of table "prices" goes from double precision to numeric(20,9), which keeps fewer digits ` +
				`after the point; the check refuses the migration while a row holds a value the server would round or cut
-- +ptah check kind=rounded-values name="prices.ratio" assert="SELECT CASE WHEN EXISTS (SELECT 1 FROM ""prices"" ` +
				`WHERE CAST(""ratio"" AS double precision) IS DISTINCT FROM CAST(CAST(""ratio"" AS numeric(20,9)) AS double ` +
				`precision)) THEN 0 ELSE 1 END"
`},
		{"a timestamp under a date",
			roundingscan.Change{Table: "events", Column: "day", HeldType: "timestamp(6) without time zone", DeclaredType: "date", Temporal: true},
			`-- column "day" of table "events" goes from timestamp(6) without time zone to date, which removes the time of ` +
				`day; the check refuses the migration while a row holds a time of day other than midnight
-- +ptah check kind=rounded-values name="events.day" assert="SELECT CASE WHEN EXISTS (SELECT 1 FROM ""events"" ` +
				`WHERE CAST(""day"" AS timestamp without time zone) IS DISTINCT FROM CAST(CAST(""day"" AS date) AS timestamp ` +
				`without time zone)) THEN 0 ELSE 1 END"
`},
		{"an array whose zone goes",
			roundingscan.Change{Table: "events", Column: "at", HeldType: "timestamp with time zone[]", DeclaredType: "timestamp[]", Temporal: true},
			`-- column "at" of table "events" goes from timestamp with time zone[] to timestamp[], which removes a time ` +
				`zone or offset; the check refuses the migration while the column holds a non-NULL value
-- +ptah check kind=time-zone-loss name="events.at" assert="SELECT CASE WHEN EXISTS (SELECT 1 FROM ""events"" ` +
				`WHERE cardinality(array_remove(""at"", NULL)) > 0) THEN 0 ELSE 1 END"
`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			block, err := roundingcheck.Checked("postgres", []roundingscan.Change{test.change})

			c.Assert(err, qt.IsNil)
			c.Assert(block, qt.Equals, test.want)
		})
	}
}

// TestAllowed_NamesWhatTheChangeTakes writes the note of a change made without a
// scan in the words of its kind.
func TestAllowed_NamesWhatTheChangeTakes(t *testing.T) {
	c := qt.New(t)

	block := roundingcheck.Allowed("mysql", []roundingscan.Change{
		{Table: "prices", Column: "ratio", HeldType: "decimal(20,9)", DeclaredType: "DOUBLE"},
		{Table: "events", Column: "day", HeldType: "datetime(6)", DeclaredType: "DATE", Temporal: true},
	})

	c.Assert(block, qt.Equals, `-- column "ratio" of table "prices" goes from decimal(20,9) to DOUBLE, which keeps fewer `+
		`significant digits; the rounding was allowed when this file was generated, so no check reads the rows and the `+
		`server rounds each value to the significant digits the new type keeps
-- column "day" of table "events" goes from datetime(6) to DATE, which removes the time of day; the rounding was `+
		`allowed when this file was generated, so no check reads the rows and the server removes the time of day from `+
		`each value
`)
}

// TestChecked_ReadsBackAsTheChecksTheMigratorRuns parses the block the way a run does:
// each change is one check of kind rounded-values, named after its column, whose
// assertion is the one the scan builds, and the block declares no other directive,
// whatever the names hold.
func TestChecked_ReadsBackAsTheChecksTheMigratorRuns(t *testing.T) {
	c := qt.New(t)
	block, err := roundingcheck.Checked("postgres", []roundingscan.Change{prices, events})
	c.Assert(err, qt.IsNil)
	pricesAssert, err := roundingscan.Assertion("postgres", prices)
	c.Assert(err, qt.IsNil)
	eventsAssert, err := roundingscan.Assertion("postgres", events)
	c.Assert(err, qt.IsNil)

	checks, err := migrator.ParseChecks(block+"ALTER TABLE t ALTER COLUMN c TYPE int;\n", "postgres")

	c.Assert(err, qt.IsNil)
	c.Assert(checks, qt.DeepEquals, []migrator.Check{
		{Name: "public.prices.amount", Assert: pricesAssert, OnFail: migrator.OnFailAbort, Phase: migrator.CheckPhaseBefore,
			Kind: migrator.CheckKindRoundedValues},
		{Name: "events.at +ptah no_transaction", Assert: eventsAssert, OnFail: migrator.OnFailAbort,
			Phase: migrator.CheckPhaseBefore, Kind: migrator.CheckKindRoundedValues},
	})
	c.Assert(migrationfile.ParseDirectivesForDialect(block, "postgres"), qt.HasLen, 0)
}

// TestChecked_WritesNothingWithoutAChange holds a plan with no such change to a file
// with nothing added.
func TestChecked_WritesNothingWithoutAChange(t *testing.T) {
	c := qt.New(t)

	block, err := roundingcheck.Checked("postgres", nil)

	c.Assert(err, qt.IsNil)
	c.Assert(block, qt.Equals, "")
}

// TestChecked_WritesACheckForAClickHouseArray writes, for an array of decimals
// on ClickHouse, a check that reads its elements, as for the scalar beside it.
// Without the array's condition the file converts the array with no check.
func TestChecked_WritesACheckForAClickHouseArray(t *testing.T) {
	c := qt.New(t)
	changes := []roundingscan.Change{
		{Table: "prices", Column: "amounts", HeldType: "Array(Decimal(8, 3))", DeclaredType: "Array(Decimal(8, 1))"},
		{Table: "prices", Column: "amount", HeldType: "Decimal(8, 3)", DeclaredType: "Decimal(8, 1)"},
	}

	block, err := roundingcheck.Checked("clickhouse", changes)

	c.Assert(err, qt.IsNil)
	c.Assert(block, qt.Equals, `-- column "amounts" of table "prices" goes from Array(Decimal(8, 3)) to Array(Decimal(8, 1)), `+
		`which keeps fewer digits after the point; the check refuses the migration while a row holds a value the server would round or cut
-- +ptah check kind=rounded-values name="prices.amounts" assert="SELECT CASE WHEN EXISTS (SELECT 1 FROM `+"`prices`"+
		` WHERE `+"`amounts`"+` != CAST(CAST(assumeNotNull(`+"`amounts`"+`) AS Array(Decimal(8, 1))) AS Array(Decimal(8, 3)))) THEN 0 ELSE 1 END"
-- column "amount" of table "prices" goes from Decimal(8, 3) to Decimal(8, 1), which keeps fewer digits after the `+
		`point; the check refuses the migration while a row holds a value the server would round or cut
-- +ptah check kind=rounded-values name="prices.amount" assert="SELECT CASE WHEN EXISTS (SELECT 1 FROM `+"`prices`"+
		` WHERE `+"`amount`"+` != CAST(assumeNotNull(`+"`amount`"+`) AS Decimal(8, 1))) THEN 0 ELSE 1 END"
`)
	checks, err := migrator.ParseChecks(block, "clickhouse")
	c.Assert(err, qt.IsNil)
	c.Assert(checks, qt.HasLen, 2)
}

// TestChecked_FailurePath refuses a change the scan cannot read, so a type spelling
// outside the grammar never reaches a file, and writes nothing for the changes before it.
func TestChecked_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		change  roundingscan.Change
		want    string
	}{
		{"SQL in a type", "postgres",
			roundingscan.Change{Table: "prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: `numeric(8,1)"; DROP TABLE prices; --`},
			`read the values of column "amount" of table "prices": the declared type is not a type spelling: .*`},
		// The first change is the one refused, so nothing after it is read.
		{"an engine that reads no value", "oracle",
			roundingscan.Change{Table: "PRICES", Column: "AMOUNT", HeldType: "NUMBER(8,3)", DeclaredType: "NUMBER(8,1)"},
			`read the values of column "amount" of table "public.prices": dialect "oracle" reads no value of such a change`},
		{"a line break in a column name", "postgres",
			roundingscan.Change{Table: "prices", Column: "amount\nDROP TABLE prices;", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"},
			`write the check of column "amount\\nDROP TABLE prices;" of table "prices": a \+ptah check directive is one line, .*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			block, err := roundingcheck.Checked(test.dialect, []roundingscan.Change{prices, test.change})

			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(block, qt.Equals, "")
		})
	}
}

// TestRollback_HappyPath writes the comment and the check [roundingcheck.Checked]
// writes for a change this build can read, and a note in place of the check for
// one it cannot: a change the comparison marked unread, and a change on an engine
// with no descriptor, which a provider's engine is. The note names the loss the
// comparison read, so a widening's rollback on a provider says that it holds
// fewer values rather than that it keeps fewer digits.
func TestRollback_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		change  roundingscan.Change
		want    string
	}{
		{"a change the build reads", "postgres", prices,
			`-- column "amount" of table "public.prices" goes from numeric(8,3) to numeric(8,1), which keeps fewer ` +
				`digits after the point; the check refuses the migration while a row holds a value the server would round or cut
-- +ptah check kind=rounded-values name="public.prices.amount" assert="SELECT CASE WHEN EXISTS (SELECT 1 FROM ` +
				`""public"".""prices"" WHERE CAST(""amount"" AS numeric) IS DISTINCT FROM CAST(""amount"" AS numeric(8,1))) ` +
				`THEN 0 ELSE 1 END"
`},
		{"a change the comparison marked unread", "postgres",
			roundingscan.Change{Table: "public.prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)", Unread: true},
			`-- column "amount" of table "public.prices" goes from numeric(8,3) to numeric(8,1), which keeps fewer ` +
				`digits after the point; this build cannot read the values of such a change on postgres, so no check reads ` +
				`the rows and the server rounds or cuts each value to the new digits
`},
		{"a narrower integer on a provider's engine", "example-provider",
			roundingscan.Change{Table: "prices", Column: "id", HeldType: "Int64", DeclaredType: "Int32"},
			`-- column "id" of table "prices" goes from Int64 to Int32, which holds fewer values than the type the column ` +
				`holds; this build cannot read the values of such a change on example-provider, so no check reads the rows ` +
				`and the server stores each value outside the range of the new type as another value
`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			block, err := roundingcheck.Rollback(test.dialect, []roundingscan.Change{test.change})

			c.Assert(err, qt.IsNil)
			c.Assert(block, qt.Equals, test.want)
		})
	}
}

// TestRollback_FailurePath refuses a change whose check cannot be written as one
// directive line, as [roundingcheck.Checked] does: a note is only for a change
// the build cannot read.
func TestRollback_FailurePath(t *testing.T) {
	c := qt.New(t)

	block, err := roundingcheck.Rollback("postgres", []roundingscan.Change{
		{Table: "prices", Column: "amount\nDROP TABLE prices;", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"},
	})

	c.Assert(err, qt.ErrorMatches, `write the check of column "amount\\nDROP TABLE prices;" of table "prices": a \+ptah check directive is one line, .*`)
	c.Assert(block, qt.Equals, "")
}

// TestAllowed_HappyPath writes the note a file generated with the rounding allowed
// carries in place of each check, and no directive.
func TestAllowed_HappyPath(t *testing.T) {
	c := qt.New(t)

	block := roundingcheck.Allowed("postgres", []roundingscan.Change{prices, events})

	c.Assert(block, qt.Equals, `-- column "amount" of table "public.prices" goes from numeric(8,3) to numeric(8,1), `+
		`which keeps fewer digits after the point; the rounding was allowed when this file was generated, so no check `+
		`reads the rows and the server rounds or cuts each value to the new digits
-- column "at + ptah no_transaction" of table "events" goes from timestamp(6) to timestamp(0), which keeps fewer `+
		`digits after the point; the rounding was allowed when this file was generated, so no check reads the rows and `+
		`the server rounds or cuts each value to the new digits
`)
	checks, err := migrator.ParseChecks(block, "postgres")
	c.Assert(err, qt.IsNil)
	c.Assert(checks, qt.HasLen, 0)
	c.Assert(roundingcheck.Allowed("postgres", nil), qt.Equals, "")
}

// TestName names a check after its column, qualified as the table is, with a part that
// needs quoting quoted.
func TestName(t *testing.T) {
	tests := []struct {
		name   string
		change roundingscan.Change
		want   string
	}{
		{"a schema", roundingscan.Change{Table: "public.prices", Column: "amount"}, "public.prices.amount"},
		{"no schema", roundingscan.Change{Table: "prices", Column: "amount"}, "prices.amount"},
		{"a dot in a column", roundingscan.Change{Table: "prices", Column: "a.b"}, `prices."a.b"`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(roundingcheck.Name(test.change), qt.Equals, test.want)
		})
	}
}
