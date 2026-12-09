//go:build integration

package providercli_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	// The test writes and reads the fixture's rows through a driver of its
	// own, so what it reads back does not depend on the provider under test.
	_ "modernc.org/sqlite"

	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/engine"
	"ptah.run/internal/planrefusal"
	"ptah.run/internal/roundingcheck"
	"ptah.run/internal/roundingscan"
	"ptah.run/internal/testutils"
	"ptah.run/migration/schemadiff"
)

// roundedAmount is the column type change the tests plan: prices.amount held
// as DOUBLE and declared INTEGER, which cuts the digits after the point.
var roundedAmount = roundingscan.Change{Table: "prices", Column: "amount", HeldType: "DOUBLE", DeclaredType: "INTEGER"}

// roundingFixture serves the rounding fixture, stating SQLite's rounding
// conditions where rounding is "stated" or "raising", over a database whose
// table prices holds amount as a DOUBLE with value, and a desired schema that
// declares amount INTEGER.
func roundingFixture(c *qt.C, rounding string, value float64) providerCLI {
	c.Helper()
	return roundingFixtureOf(c, rounding, "DOUBLE", "INTEGER", value)
}

// roundingFixtureOf is roundingFixture over a table prices that holds amount
// as held, and a desired schema that declares it declared.
func roundingFixtureOf(c *qt.C, rounding, held, declared string, value float64) providerCLI {
	c.Helper()
	spec := fixtureReleaseSpec(c, "rounding", testutils.FixtureRelease{})
	spec.Environment = []string{"FIXTURE_ROUNDING=" + rounding}
	f := newProviderCLI(c, spec)
	db, err := sql.Open("sqlite", f.databasePath)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(db.Close(), qt.IsNil) })
	_, err = db.ExecContext(c.Context(), `CREATE TABLE "prices" ("id" INTEGER NOT NULL PRIMARY KEY, "amount" `+held+`)`)
	c.Assert(err, qt.IsNil)
	_, err = db.ExecContext(c.Context(), `INSERT INTO "prices" ("id", "amount") VALUES (1, ?)`, value)
	c.Assert(err, qt.IsNil)
	schema := "tables:\n  prices:\n    columns:\n      id: {type: INTEGER, primary: true, not_null: true}\n      amount: {type: " + declared + "}\n"
	c.Assert(os.WriteFile(f.schemaPath, []byte(schema), 0o600), qt.IsNil)
	return f
}

// setAmount stores value in the one row of prices, through the test's own
// driver.
func setAmount(c *qt.C, f providerCLI, value float64) {
	c.Helper()
	db, err := sql.Open("sqlite", f.databasePath)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(db.Close(), qt.IsNil) }()
	_, err = db.ExecContext(c.Context(), `UPDATE "prices" SET "amount" = ? WHERE "id" = 1`, value)
	c.Assert(err, qt.IsNil)
}

// storedAmount reads the one value of prices back through the test's own
// driver.
func storedAmount(c *qt.C, f providerCLI) float64 {
	c.Helper()
	db, err := sql.Open("sqlite", f.databasePath)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(db.Close(), qt.IsNil) }()
	var value float64
	c.Assert(db.QueryRowContext(c.Context(), `SELECT "amount" FROM "prices" WHERE "id" = 1`).Scan(&value), qt.IsNil)
	return value
}

// roundingConnection starts the fixture as the CLI does, with environment, and
// connects to the fixture's database through the provider.
func roundingConnection(c *qt.C, f providerCLI, environment []string) *dbschema.DatabaseConnection {
	c.Helper()
	host, _ := yamlProviderEnvironment(c, "rounding", environment)
	ctx, err := dbschema.WithNativeConnections(c.Context(), host.Connections())
	c.Assert(err, qt.IsNil)
	connection, err := dbschema.ConnectToDatabase(ctx, f.address)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(connection.Close(), qt.IsNil) })
	return connection
}

// TestProviderRoundingGenerate_FailurePath runs migrations generate for a
// change that cuts a value the table holds. Where the provider states its
// engine's rounding conditions, the host reads the rows with them on the
// provider's database and refuses by the row SQLite counts; where it states
// none, the host reads nothing and refuses the change as one whose values it
// cannot read. Neither writes a file, and the value stays as it was.
func TestProviderRoundingGenerate_FailurePath(t *testing.T) {
	tests := []struct {
		name, rounding string
		want           string
	}{
		{name: "a provider that states its conditions", rounding: "stated",
			want: `refusing a type change that keeps fewer digits after the point while the table holds values it would change: ` +
				`column "amount" of table "prices" from DOUBLE to INTEGER, where 1 row holds a value with more digits, which the ` +
				`server rounds or cuts without an error. Nothing was changed; store values the new type keeps, or ask for the ` +
				`change with --allow-value-rounding`},
		{name: "a provider that states none", rounding: "none",
			want: `refusing a type change that can round or cut a value or remove a time zone on fixture, an engine whose values ` +
				`Ptah cannot read: column "amount" of table "prices" from DOUBLE to INTEGER.`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			f := roundingFixture(c, test.rounding, 2.5)

			_, diagnostics, code, dir := f.generateMigration(c)

			c.Assert(code, qt.Not(qt.Equals), 0)
			c.Assert(diagnostics, qt.Contains, test.want)
			files, err := filepath.Glob(filepath.Join(dir, "*.sql"))
			c.Assert(err, qt.IsNil)
			c.Assert(strings.Join(files, "\n"), qt.Equals, "")
			c.Assert(storedAmount(c, f), qt.Equals, 2.5)
		})
	}
}

// assertionResult runs assertion on connection as the migrator runs a
// migration file's check: on the provider's read-only statement handle.
func assertionResult(c *qt.C, connection *dbschema.DatabaseConnection, assertion string) int {
	c.Helper()
	var holds int
	err := connection.WithIsolatedQuerySession(c.Context(), nil, func(queryer dbschema.IsolatedQueryer) error {
		rows, err := queryer.QueryContext(c.Context(), assertion)
		if err != nil {
			return err
		}
		defer rows.Close()
		c.Assert(rows.Next(), qt.IsTrue)
		c.Assert(rows.Scan(&holds), qt.IsNil)
		return rows.Err()
	})
	c.Assert(err, qt.IsNil)
	return holds
}

// TestProviderRoundingCheck_HappyPath writes the check a migration file carries
// for the change on a provider's engine whose provider states its conditions,
// and runs its assertion on the provider's database: it answers 0 while the
// row holds 2.5, which the change would cut, and 1 once it holds 2, which the
// change keeps. The scan that generation runs first passes then too.
func TestProviderRoundingCheck_HappyPath(t *testing.T) {
	c := qt.New(t)
	f := roundingFixture(c, "stated", 2.5)
	connection := roundingConnection(c, f, []string{"FIXTURE_ROUNDING=stated"})
	dialect := connection.Info().Dialect

	block, err := roundingcheck.Checked(dialect, []roundingscan.Change{roundedAmount})

	c.Assert(err, qt.IsNil)
	assertion := `SELECT CASE WHEN EXISTS (SELECT 1 FROM "prices" WHERE "amount" <> CAST(CAST("amount" AS INTEGER) AS DOUBLE)) ` +
		`THEN 0 ELSE 1 END`
	c.Assert(block, qt.Contains, `-- +ptah check kind=rounded-values name="prices.amount" assert="`+
		strings.ReplaceAll(assertion, `"`, `""`)+`"`)
	c.Assert(assertionResult(c, connection, assertion), qt.Equals, 0)
	setAmount(c, f, 2)
	c.Assert(assertionResult(c, connection, assertion), qt.Equals, 1)
	read, err := roundingscan.Policy{Request: "--allow-value-rounding"}.Review(c.Context(), connection, []roundingscan.Change{roundedAmount})
	c.Assert(err, qt.IsNil)
	c.Assert(read, qt.DeepEquals, []roundingscan.Change{roundedAmount})
}

// TestProviderRoundingCheck_FailurePath writes no check for the same change on
// the engine of a provider that states no conditions: the host has nothing to
// read the rows with, so it refuses the file and the scan, marking the column
// unread.
func TestProviderRoundingCheck_FailurePath(t *testing.T) {
	c := qt.New(t)
	f := roundingFixture(c, "none", 2.5)
	connection := roundingConnection(c, f, []string{"FIXTURE_ROUNDING=none"})
	dialect := connection.Info().Dialect

	block, err := roundingcheck.Checked(dialect, []roundingscan.Change{roundedAmount})

	c.Assert(err, qt.ErrorMatches, `read the values of column "amount" of table "prices": dialect "fixture" has no descriptor, `+
		`and its provider states no rounding conditions, so this build reads no value of such a change on it`)
	c.Assert(block, qt.Equals, "")
	read, err := roundingscan.Policy{Request: "--allow-value-rounding"}.Review(c.Context(), connection, []roundingscan.Change{roundedAmount})
	var refused *planrefusal.RoundedValuesError
	c.Assert(err, qt.ErrorAs, &refused)
	c.Assert(refused.Columns, qt.DeepEquals, []planrefusal.RoundedValue{
		{Table: "prices", Column: "amount", HeldType: "DOUBLE", DeclaredType: "INTEGER", Unread: true},
	})
	c.Assert(read, qt.IsNil)
}

// TestProviderRoundingPlainNumeric_FailurePath runs migrations generate for a
// plain NUMERIC column declared BIGINT on a provider's engine. No descriptor
// says what the engine's plain NUMERIC holds, so the host reads it as a
// decimal that may hold any fraction, reads the rows with the provider's
// decimal condition and refuses by the row SQLite counts. No file is written,
// and the value stays as it was.
func TestProviderRoundingPlainNumeric_FailurePath(t *testing.T) {
	c := qt.New(t)
	f := roundingFixtureOf(c, "stated", "NUMERIC", "BIGINT", 2.5)

	_, diagnostics, code, dir := f.generateMigration(c)

	c.Assert(code, qt.Not(qt.Equals), 0)
	c.Assert(diagnostics, qt.Contains, `refusing a type change that keeps fewer digits after the point while the table holds values it `+
		`would change: column "amount" of table "prices" from NUMERIC to BIGINT, where 1 row holds a value with more digits`)
	files, err := filepath.Glob(filepath.Join(dir, "*.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(strings.Join(files, "\n"), qt.Equals, "")
	c.Assert(storedAmount(c, f), qt.Equals, 2.5)
}

// TestProviderRoundingStoredValue_FailurePath reads the rows of a change on
// the engine of a provider whose condition fails on a stored value outside
// the range of the declared type, as Spanner's CAST fails with "int64 out of
// range". The host refuses the column as one whose value the server cannot
// convert, with the server's words, rather than reporting a failed read.
func TestProviderRoundingStoredValue_FailurePath(t *testing.T) {
	c := qt.New(t)
	f := roundingFixture(c, "raising", -1e19)
	connection := roundingConnection(c, f, []string{"FIXTURE_ROUNDING=raising"})

	read, err := roundingscan.Policy{Request: "--allow-value-rounding"}.Review(c.Context(), connection, []roundingscan.Change{roundedAmount})

	var refused *planrefusal.RoundedValuesError
	c.Assert(err, qt.ErrorAs, &refused)
	c.Assert(refused.Columns, qt.DeepEquals, []planrefusal.RoundedValue{{Table: "prices", Column: "amount", HeldType: "DOUBLE",
		DeclaredType: "INTEGER", Unconvertible: "SQL logic error: integer overflow (1)"}})
	c.Assert(err, qt.ErrorMatches, `refusing a type change that keeps fewer digits after the point while the table holds values it `+
		`would change: column "amount" of table "prices" from DOUBLE to INTEGER, where the server cannot convert a stored value to `+
		`the new type: SQL logic error: integer overflow \(1\)\. Nothing was changed; store values the new type keeps`)
	c.Assert(read, qt.IsNil)
	c.Assert(storedAmount(c, f), qt.Equals, -1e19)
}

// TestProviderRoundingRefusedCondition_FailurePath keeps the read error of a
// condition the engine refuses whatever the rows hold, here one that calls a
// function SQLite does not have: the count fails over no row as well, so the
// failure is not a stored value's, and the host reports the read as failed.
func TestProviderRoundingRefusedCondition_FailurePath(t *testing.T) {
	c := qt.New(t)
	f := roundingFixture(c, "refused", 2.5)
	connection := roundingConnection(c, f, []string{"FIXTURE_ROUNDING=refused"})

	read, err := roundingscan.Policy{Request: "--allow-value-rounding"}.Review(c.Context(), connection, []roundingscan.Change{roundedAmount})

	var refused *planrefusal.RoundedValuesError
	c.Assert(err, qt.Not(qt.ErrorAs), &refused)
	c.Assert(err, qt.ErrorMatches, `read the values of column "amount" of table "prices": .*no such function: fixture_absent.*`)
	c.Assert(read, qt.IsNil)
}

// TestProviderRoundingReadings_HappyPath compares a column on the engine of a
// provider that states readings of its type names, as YDB's does, and reads
// the rows of what the comparison records. Read as a 32-bit float, FLOAT under
// a DOUBLE column keeps fewer significant digits: the comparison records the
// change, the scan reads the row and finds a value the change keeps, and the
// check a migration file carries converts with the engine's own types. Read as
// text, UTF8 under an INTEGER column keeps every value: nothing is recorded.
func TestProviderRoundingReadings_HappyPath(t *testing.T) {
	tests := []struct {
		name, held, declared string
		value                float64
		want                 []roundingscan.Change
		check                string
	}{
		{name: "a change the readings show rounds", held: "DOUBLE", declared: "FLOAT", value: 2.5,
			want: []roundingscan.Change{{Table: "prices", Column: "amount", HeldType: "DOUBLE", DeclaredType: "FLOAT"}},
			check: `-- +ptah check kind=rounded-values name="prices.amount" assert="SELECT CASE WHEN EXISTS (SELECT 1 FROM ""prices"" ` +
				`WHERE ""amount"" <> CAST(CAST(""amount"" AS FLOAT) AS DOUBLE)) THEN 0 ELSE 1 END"`},
		{name: "a change the readings show keeps every value", held: "INTEGER", declared: "UTF8", value: 7},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			f := roundingFixtureOf(c, "read", test.held, test.declared, test.value)
			connection, runtime := readingConnection(c, f)
			current, err := connection.Reader().ReadSchema()
			c.Assert(err, qt.IsNil)
			desired := &schemamodel.Database{Tables: []schemamodel.Table{{Name: "prices", StructName: "Price", PrimaryKey: []string{"id"}}},
				Fields: []schemamodel.Field{
					{Name: "id", StructName: "Price", Type: "INTEGER", Primary: true},
					{Name: "amount", StructName: "Price", Type: test.declared, Nullable: true},
				}}
			dialect := connection.Info().Dialect

			diff, err := schemadiff.CompareWithDialect(c.Context(), desired, current, dialect, runtime)

			c.Assert(err, qt.IsNil)
			c.Assert(diff.TablesModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified[0].Changes["type"], qt.Equals, test.held+" -> "+test.declared)
			changes := roundingscan.Changes(diff, dialect)
			c.Assert(changes, qt.DeepEquals, test.want)
			read, err := roundingscan.Policy{Request: "--allow-value-rounding"}.Review(c.Context(), connection, changes)
			c.Assert(err, qt.IsNil)
			c.Assert(read, qt.DeepEquals, test.want)
			block, err := roundingcheck.Checked(dialect, changes)
			c.Assert(err, qt.IsNil)
			c.Assert(block, qt.Contains, test.check)
			c.Assert(storedAmount(c, f), qt.Equals, test.value)
		})
	}
}

// readingConnection starts the rounding fixture with its readings stated and
// connects to the fixture's database through it, returning the connection and
// the runtime a comparison reads the provider's engine with.
func readingConnection(c *qt.C, f providerCLI) (*dbschema.DatabaseConnection, *engine.Runtime) {
	c.Helper()
	host, runtime := yamlProviderEnvironment(c, "rounding", []string{"FIXTURE_ROUNDING=read"})
	ctx, err := dbschema.WithNativeConnections(c.Context(), host.Connections())
	c.Assert(err, qt.IsNil)
	connection, err := dbschema.ConnectToDatabase(ctx, f.address)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(connection.Close(), qt.IsNil) })
	return connection, runtime
}

// TestProviderRoundingReadings_FailurePath runs migrations generate for a
// change the host cannot read. On the engine of a provider that states its
// conditions without readings, FLOAT and UTF8 are names Ptah reads no values
// of, so a change to either counts every value the column holds and is
// refused over one; with the readings, a name they leave out is counted the
// same way. No file is written, and the value stays as it was.
func TestProviderRoundingReadings_FailurePath(t *testing.T) {
	tests := []struct {
		name, rounding, held, declared string
		value                          float64
		want                           string
	}{
		{name: "a double under a float, without readings", rounding: "stated", held: "DOUBLE", declared: "FLOAT", value: 2.5,
			want: `refusing a type change that converts from or to a type Ptah reads no values of while the table holds values it would change: column "amount" of table "prices" from DOUBLE to FLOAT, where 1 row holds a value that Ptah cannot tell the new type keeps.`},
		{name: "an integer under text, without readings", rounding: "stated", held: "INTEGER", declared: "UTF8", value: 7,
			want: `refusing a type change that converts from or to a type Ptah reads no values of while the table holds values it would change: column "amount" of table "prices" from INTEGER to UTF8, where 1 row holds a value that Ptah cannot tell the new type keeps.`},
		{name: "an integer under a name the readings leave out", rounding: "read", held: "INTEGER", declared: "JSON", value: 7,
			want: `refusing a type change that converts from or to a type Ptah reads no values of while the table holds values it would change: column "amount" of table "prices" from INTEGER to JSON, where 1 row holds a value that Ptah cannot tell the new type keeps.`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			f := roundingFixtureOf(c, test.rounding, test.held, test.declared, test.value)

			_, diagnostics, code, dir := f.generateMigration(c)

			c.Assert(code, qt.Not(qt.Equals), 0)
			c.Assert(diagnostics, qt.Contains, test.want)
			files, err := filepath.Glob(filepath.Join(dir, "*.sql"))
			c.Assert(err, qt.IsNil)
			c.Assert(strings.Join(files, "\n"), qt.Equals, "")
			c.Assert(storedAmount(c, f), qt.Equals, test.value)
		})
	}
}
