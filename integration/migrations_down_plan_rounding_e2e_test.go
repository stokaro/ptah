//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// A rollback derived with --plan reads the rows of each column it narrows
// before the prompt, and again once the answer comes, under the migration lock.
// A row written while the prompt waits is the case only the second read sees.

// widenedPricesRead reads the column's type and its values, in id order.
const widenedPricesRead = "SELECT format_type(atttypid, atttypmod) || '|' || " +
	"(SELECT string_agg(amount::text, ',' ORDER BY id) FROM prices) " +
	"FROM pg_attribute WHERE attrelid = 'prices'::regclass AND attname = 'amount'"

// newWidenedPricesRun is a PostgreSQL target at version 2 of a directory that
// creates prices with one digit after the point and then widens the column to
// three, with a row that fits the narrower type, and an empty dev database.
// The down bodies are never read: --plan derives the rollback instead.
func newWidenedPricesRun(c *qt.C) downPlanTargetRun {
	c.Helper()
	migrations := filepath.Join(c.TempDir(), "migrations")
	c.Assert(os.MkdirAll(migrations, 0o755), qt.IsNil)
	for name, body := range map[string]string{
		"0000000000001_create_prices.up.sql":   "CREATE TABLE prices (id int PRIMARY KEY, amount numeric(8,1));\n",
		"0000000000001_create_prices.down.sql": "DROP TABLE prices;\n",
		"0000000000002_widen_prices.up.sql":    "ALTER TABLE prices ALTER COLUMN amount TYPE numeric(8,3);\n",
		"0000000000002_widen_prices.down.sql":  "-- +ptah empty_rollback\n",
	} {
		c.Assert(os.WriteFile(filepath.Join(migrations, name), []byte(body), 0o600), qt.IsNil)
	}
	run := downPlanTargetRun{
		migrationsDir: migrations,
		target:        postgresScratchDevURL(c, "ptah_downround_target"),
		dev:           postgresScratchDevURL(c, "ptah_downround_dev"),
	}
	run.up(c)
	execPostgresFamilySQL(c, c.Context(), run.target, "INSERT INTO prices VALUES (2, 1.5)")
	return run
}

// readWidenedPrices answers widenedPricesRead on the target.
func (r downPlanTargetRun) readWidenedPrices(c *qt.C) string {
	c.Helper()
	var got string
	c.Assert(openReadScopeDatabase(c, r.target).QueryRowContext(c.Context(), widenedPricesRead).Scan(&got), qt.IsNil)
	return got
}

// TestMigrationsDownPlanRefusesARowWrittenWhileThePromptWaitsE2E_FailurePath
// derives the rollback over a row that fits, so the plan is shown and the
// prompt waits. A row with more digits is written then. Once answered, the run
// reads the rows again under the migration lock and refuses before the ALTER
// runs: the column keeps its type, the row its digits, and version 2 stays
// applied.
func TestMigrationsDownPlanRefusesARowWrittenWhileThePromptWaitsE2E_FailurePath(t *testing.T) {
	c := qt.New(t)
	run := newWidenedPricesRun(c)
	prompted := run.startPromptedDown(c)

	execPostgresFamilySQL(c, c.Context(), run.target, "INSERT INTO prices VALUES (1, 1.234)")
	code := prompted.answer(c)

	c.Assert(code, qt.Equals, 2, prompted.comment())
	c.Assert(prompted.stdout.String(), qt.Contains, `ALTER TABLE "public"."prices" ALTER COLUMN "amount" TYPE NUMERIC(8,1)`, prompted.comment())
	c.Assert(stderrErrors(prompted.stderr.String()), qt.DeepEquals, []string{`error: error running down migrations: ` +
		`refusing a type change that keeps fewer digits after the point while the table holds values it would change: ` +
		`column "amount" of table "public.prices" from numeric(8,3) to NUMERIC(8,1), where 1 row holds a value with ` +
		`more digits, which the server rounds or cuts without an error. Nothing was changed; store values the new type ` +
		`keeps, or ask for the change with --allow-value-rounding. ` +
		`The rollback found no such value when it was derived; a row written since holds one`}, prompted.comment())
	c.Assert(run.readWidenedPrices(c), qt.Equals, "numeric(8,3)|1.234,1.500")
	c.Assert(run.appliedVersions(c), qt.DeepEquals, []int64{1, 2})
}

// TestMigrationsDownPlanRunsWhenNoRowCameToHoldDigitsE2E_HappyPath is the
// control: the row written while the prompt waits fits the narrower type, so
// the run reads the rows again, runs the ALTER it showed, and moves the
// version back.
func TestMigrationsDownPlanRunsWhenNoRowCameToHoldDigitsE2E_HappyPath(t *testing.T) {
	c := qt.New(t)
	run := newWidenedPricesRun(c)
	prompted := run.startPromptedDown(c)

	execPostgresFamilySQL(c, c.Context(), run.target, "INSERT INTO prices VALUES (1, 1.200)")
	code := prompted.answer(c)

	c.Assert(code, qt.Equals, 0, prompted.comment())
	c.Assert(run.readWidenedPrices(c), qt.Equals, "numeric(8,1)|1.2,1.5")
	c.Assert(run.appliedVersions(c), qt.DeepEquals, []int64{1})
}
