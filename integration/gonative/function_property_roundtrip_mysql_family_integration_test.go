//go:build integration

package gonative_test

import (
	"cmp"
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"
	mysqldriver "github.com/go-sql-driver/mysql"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/dbschema/mysql"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// propertyRoundTripDatabase is the database this file owns outright. Like
// roundTripDatabase it must match the `ptah_rt_%` pattern the CI grant scopes
// ptah_user to, and it must never be the shared ptah_test: applyPropertySQL
// below executes every statement the planner emits, and the planner is told the
// desired schema is the whole truth about the connected database, so a desired
// schema declaring one function and no tables plans a DROP for every table it
// finds. It is a different name from roundTripDatabase so that the two files
// cannot delete each other's objects if they ever run concurrently.
const propertyRoundTripDatabase = "ptah_rt_fnprops"

func newPropertyDatabase(c *qt.C, dsn string) *sql.DB {
	c.Helper()

	admin, err := sql.Open("mysql", dsn)
	c.Assert(err, qt.IsNil)
	defer admin.Close()

	// Heal a database an earlier crashed run may have left behind.
	_, err = admin.Exec("DROP DATABASE IF EXISTS " + propertyRoundTripDatabase)
	c.Assert(err, qt.IsNil)
	_, err = admin.Exec("CREATE DATABASE " + propertyRoundTripDatabase)
	c.Assert(err, qt.IsNil)

	config, err := mysqldriver.ParseDSN(dsn)
	c.Assert(err, qt.IsNil)
	config.DBName = propertyRoundTripDatabase
	db, err := sql.Open("mysql", config.FormatDSN())
	c.Assert(err, qt.IsNil)

	// Registered first so it runs LAST: c.Cleanup is LIFO, and the drop
	// registered below must still have a usable connection.
	c.Cleanup(func() { _ = db.Close() })
	c.Cleanup(func() { dropPropertyDatabase(c, dsn) })

	return db
}

// dropPropertyDatabase removes the owned database and verifies the server
// agrees it is gone. The verification is the point: a cleanup whose error is
// discarded is indistinguishable from one that worked, and it runs on the
// failure path too, where leaks actually happen.
func dropPropertyDatabase(c *qt.C, dsn string) {
	c.Helper()

	admin, err := sql.Open("mysql", dsn)
	c.Assert(err, qt.IsNil)
	defer admin.Close()

	_, err = admin.Exec("DROP DATABASE IF EXISTS " + propertyRoundTripDatabase)
	c.Check(err, qt.IsNil)

	var remaining int
	c.Check(admin.QueryRow(
		"SELECT COUNT(*) FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = ?",
		propertyRoundTripDatabase,
	).Scan(&remaining), qt.IsNil)
	c.Check(remaining, qt.Equals, 0,
		qt.Commentf("database %s survived cleanup", propertyRoundTripDatabase))

	var routines int
	c.Check(admin.QueryRow(
		"SELECT COUNT(*) FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA = ?",
		propertyRoundTripDatabase,
	).Scan(&routines), qt.IsNil)
	c.Check(routines, qt.Equals, 0,
		qt.Commentf("routines survived in %s", propertyRoundTripDatabase))
}

func propertyFunction(fn schemamodel.Function) *schemamodel.Database {
	return &schemamodel.Database{Functions: []schemamodel.Function{fn}}
}

func applyPropertySQL(c *qt.C, db *sql.DB, dialect string, desired *schemamodel.Database) []string {
	c.Helper()

	reader := mysql.NewMySQLReader(db, "")
	live, err := reader.ReadSchemaContext(c.Context())
	c.Assert(err, qt.IsNil)

	// CompareWithDialect, not Compare: the dialect is what tells the comparator
	// that `integer` and `int` are one type and that two spellings of a routine
	// name are one routine. Production reaches the same place through
	// CompareWithDatabase, which sets opts.Dialect from the live connection.
	diff := must.Must(schemadiff.CompareWithDialect(c.Context(), desired, live, dialect, must.Must(builtin.New())))
	statements, err := planner.GenerateSchemaDiffSQLStatements(
		context.Background(), must.Must(builtin.New()),
		diff, dialect,
	)
	c.Assert(err, qt.IsNil)

	for _, statement := range statements {
		_, execErr := db.Exec(statement)
		c.Assert(execErr, qt.IsNil, qt.Commentf("statement: %s", statement))
	}
	return statements
}

func propertyDiff(c *qt.C, db *sql.DB, dialect string, desired *schemamodel.Database) *difftypes.SchemaDiff {
	c.Helper()

	reader := mysql.NewMySQLReader(db, "")
	live, err := reader.ReadSchemaContext(c.Context())
	c.Assert(err, qt.IsNil)
	return must.Must(schemadiff.CompareWithDialect(c.Context(), desired, live, dialect, must.Must(builtin.New())))
}

// mysqlFamilyTargets is the pair every test in this file runs against. MariaDB
// is not a copy of the MySQL case: the two engines report different catalog
// spellings for the same declaration, and MariaDB's image ships with binary
// logging off while MySQL's ships with it on, so the two are different
// deployments of the same rules.
var mysqlFamilyTargets = []struct {
	name    string
	dialect string
	dsn     func(*testing.T) string
}{
	{name: "mysql", dialect: platform.MySQL, dsn: skipIfNoMySQL},
	{name: "mariadb", dialect: platform.MariaDB, dsn: skipIfNoMariaDB},
}

// TestFunctionPropertyRoundTrip_MySQLFamily_Integration is the acceptance for
// the whole "a property the renderer writes cannot be read back" class.
//
// Rendering proves nothing here. Each case declares a function, applies the
// plan to a live server, reads the catalog back through the production reader
// and diffs against the SAME desired state. An empty diff is the only evidence
// that the property survived the round trip. The second apply is what separates
// a real fix from a coincidence: before this change, a declared STABLE function
// reported `volatility: VOLATILE -> STABLE` after the first apply AND after the
// second, so the schema planned the same destructive DROP-then-CREATE forever.
//
// The `changed` half is the other direction and it is equally load-bearing: a
// comparator that reported nothing would also produce an empty diff, so each
// case then changes exactly that property and requires exactly one change,
// named.
func TestFunctionPropertyRoundTrip_MySQLFamily_Integration(t *testing.T) {
	base := schemamodel.Function{
		Name: "ptah_prop_fn", Parameters: "a INT", Returns: "int",
		Language: "sql", Volatility: "IMMUTABLE", Security: "INVOKER", Body: "RETURN a + 1",
	}

	withVolatility := func(v string) schemamodel.Function {
		fn := base
		fn.Volatility = v
		return fn
	}
	withSecurity := func(s string) schemamodel.Function {
		fn := base
		fn.Security = s
		return fn
	}

	tests := []struct {
		name     string
		declared schemamodel.Function
		changed  schemamodel.Function
		property string
		// call probes the created routine. It is per-row because not every
		// signature under test takes an integer; an empty value uses the
		// default probe below.
		call string
	}{
		{
			name:     "volatility immutable to stable",
			declared: withVolatility("IMMUTABLE"),
			changed:  withVolatility("STABLE"),
			property: "volatility",
		},
		{
			name:     "volatility stable to volatile",
			declared: withVolatility("STABLE"),
			changed:  withVolatility("VOLATILE"),
			property: "volatility",
		},
		{
			name:     "volatility volatile to immutable",
			declared: withVolatility("VOLATILE"),
			changed:  withVolatility("IMMUTABLE"),
			property: "volatility",
		},
		{
			name:     "security invoker to definer",
			declared: withSecurity("INVOKER"),
			changed:  withSecurity("DEFINER"),
			property: "security",
		},
		{
			name:     "security definer to invoker",
			declared: withSecurity("DEFINER"),
			changed:  withSecurity("INVOKER"),
			property: "security",
		},
		{
			// A comma inside an ENUM member is not a parameter separator.
			// Splitting on every comma reassembled `ENUM('x,y')` as
			// `enum('x, y')`, which made it normalize identically to
			// `ENUM('x','y')` -- two genuinely different member sets that both
			// catalogs report distinctly -- so changing one to the other
			// produced no modification at all.
			name: "enum member containing a comma",
			declared: schemamodel.Function{
				Name: "ptah_prop_fn", Parameters: "p ENUM('x,y')", Returns: "int",
				Language: "sql", Volatility: "IMMUTABLE", Security: "INVOKER", Body: "RETURN 42",
			},
			changed: schemamodel.Function{
				Name: "ptah_prop_fn", Parameters: "p ENUM('x','y')", Returns: "int",
				Language: "sql", Volatility: "IMMUTABLE", Security: "INVOKER", Body: "RETURN 42",
			},
			property: "parameters",
			// The signature takes an enum, so the probe call passes a member.
			call: "SELECT ptah_prop_fn('x,y')",
		},
		{
			// Under ZEROFILL the parenthesized argument is the padding target
			// rather than a display width, and both engines report it. Dropping
			// it collapsed INT(5) and INT(10) ZEROFILL onto one type, so the
			// authored change was silently ignored.
			name: "zerofill width is meaning",
			declared: schemamodel.Function{
				Name: "ptah_prop_fn", Parameters: "a INT(5) ZEROFILL", Returns: "int",
				Language: "sql", Volatility: "IMMUTABLE", Security: "INVOKER", Body: "RETURN 42",
			},
			changed: schemamodel.Function{
				Name: "ptah_prop_fn", Parameters: "a INT(10) ZEROFILL", Returns: "int",
				Language: "sql", Volatility: "IMMUTABLE", Security: "INVOKER", Body: "RETURN 42",
			},
			property: "parameters",
			call:     "SELECT ptah_prop_fn(1)",
		},
		{
			// The desired side canonicalizes INTEGER to `integer` while both
			// catalogs report the base type `int`. Comparing those exactly
			// reported `parameters, returns` drift on a function that already
			// matched, on every inspection.
			name: "type alias INTEGER against the catalog's int",
			declared: schemamodel.Function{
				Name: "ptah_prop_fn", Parameters: "a INTEGER", Returns: "INTEGER",
				Language: "sql", Volatility: "IMMUTABLE", Security: "INVOKER", Body: "RETURN a + 1",
			},
			changed: schemamodel.Function{
				Name: "ptah_prop_fn", Parameters: "a INTEGER", Returns: "INTEGER",
				Language: "sql", Volatility: "IMMUTABLE", Security: "INVOKER", Body: "RETURN a + 2",
			},
			property: "body",
		},
	}

	for _, target := range mysqlFamilyTargets {
		for _, test := range tests {
			t.Run(target.name+"/"+test.name, func(t *testing.T) {
				dsn := target.dsn(t)
				c := qt.New(t)
				db := newPropertyDatabase(c, dsn)

				desired := propertyFunction(test.declared)

				// 1. The plan carries the function.
				created := applyPropertySQL(c, db, target.dialect, desired)
				c.Assert(created, qt.Not(qt.HasLen), 0)

				// 2. The server really hosts it: the catalog answering, not
				//    Ptah's rendered text.
				var value int
				call := cmp.Or(test.call, "SELECT ptah_prop_fn(41)")
				c.Assert(db.QueryRow(call).Scan(&value), qt.IsNil)
				c.Check(value, qt.Equals, 42)

				// 3. Round trip: reading it back and diffing yields nothing.
				c.Check(propertyDiff(c, db, target.dialect, desired).HasChanges(), qt.IsFalse)

				// 4. And it still yields nothing after a second apply. This is
				//    the row that fails when a property cannot survive a read:
				//    the diff is not merely non-empty, it is PERMANENT.
				applyPropertySQL(c, db, target.dialect, desired)
				c.Check(propertyDiff(c, db, target.dialect, desired).HasChanges(), qt.IsFalse)

				// 5. Changing exactly that property is exactly one change,
				//    named. A comparator that reported nothing would pass 3
				//    and 4 and fail here.
				changedDiff := propertyDiff(c, db, target.dialect, propertyFunction(test.changed))
				c.Assert(changedDiff.FunctionsModified, qt.HasLen, 1)
				c.Check(changedDiff.FunctionsModified[0].FunctionName, qt.Equals, "ptah_prop_fn")
				c.Check(changedDiff.FunctionsModified[0].Changes, qt.HasLen, 1)
				c.Check(changedDiff.FunctionsModified[0].Changes[test.property], qt.Not(qt.Equals), "")
				c.Check(changedDiff.FunctionsAdded, qt.HasLen, 0)
				c.Check(changedDiff.FunctionsRemoved, qt.HasLen, 0)

				// 6. Planning that change converges again.
				applyPropertySQL(c, db, target.dialect, propertyFunction(test.changed))
				c.Check(propertyDiff(c, db, target.dialect, propertyFunction(test.changed)).HasChanges(), qt.IsFalse)
			})
		}
	}
}

// TestFunctionOrderedCreateStatements_ExecuteOneByOne_Integration is the
// acceptance for the compatibility dev-database path.
//
// It executes every element of GetOrderedCreateStatements through the writer
// dbschema.ConnectToDatabase builds, unchanged, which is exactly what
// materializeOnDev does. convertMySQLURL does not enable go-sql-driver's
// multiStatements option, so an element holding two statements is refused:
// before this change the single element was
//
//	DROP FUNCTION IF EXISTS `p_fn`;
//	CREATE FUNCTION `p_fn`(a INT) RETURNS int DETERMINISTIC ...
//
// and both engines answered Error 1064 at line 2. The planner integration test
// could not see it because GenerateSchemaDiffSQLStatements splits its output
// before executing.
func TestFunctionOrderedCreateStatements_ExecuteOneByOne_Integration(t *testing.T) {
	for _, target := range mysqlFamilyTargets {
		t.Run(target.name, func(t *testing.T) {
			dsn := target.dsn(t)
			c := qt.New(t)
			newPropertyDatabase(c, dsn)

			desired := propertyFunction(schemamodel.Function{
				Name: "ptah_prop_fn", Parameters: "a INT", Returns: "int",
				Language: "sql", Volatility: "IMMUTABLE", Security: "INVOKER", Body: "RETURN a + 1",
			})

			statements, err := builtin.GetOrderedCreateStatements(desired, target.dialect)
			c.Assert(err, qt.IsNil)
			c.Assert(statements, qt.Not(qt.HasLen), 0)

			config, err := mysqldriver.ParseDSN(dsn)
			c.Assert(err, qt.IsNil)
			config.DBName = propertyRoundTripDatabase
			url := fmt.Sprintf("%s://%s", target.dialect, config.FormatDSN())

			conn, err := dbschema.ConnectToDatabase(context.Background(), url)
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() { _ = conn.Close() })

			for i, statement := range statements {
				c.Check(conn.Writer().ExecuteSQL(context.Background(), statement), qt.IsNil,
					qt.Commentf("element %d/%d: %s", i+1, len(statements), statement))
			}

			// The function is really there, so the loop above was not vacuous:
			// a renderer that emitted nothing would also pass every ExecuteSQL.
			c.Assert(queryRoutineCount(c, dsn, "ptah_prop_fn"), qt.Equals, 1)
		})
	}
}

func queryRoutineCount(c *qt.C, dsn, name string) int {
	c.Helper()

	admin, err := sql.Open("mysql", dsn)
	c.Assert(err, qt.IsNil)
	defer admin.Close()

	var count int
	c.Assert(admin.QueryRow(
		"SELECT COUNT(*) FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA = ? AND ROUTINE_NAME = ? AND ROUTINE_TYPE = 'FUNCTION'",
		propertyRoundTripDatabase, name,
	).Scan(&count), qt.IsNil)
	return count
}

// TestFunctionCaseOnlySpelling_MySQLFamily_Integration is the acceptance for
// routine-name case folding.
//
// Stored-routine names are case-insensitive on both engines -- measured on
// MySQL 26.7.0, with `foo` in the catalog `SELECT Foo(1)` resolves to it and
// `CREATE FUNCTION BAR` is Error 1304 while `bar` exists -- but the diff keyed
// them by exact spelling. Live `ptah_case_fn` against desired `Ptah_Case_Fn`
// therefore produced BOTH an addition and a removal; the planner created the
// new spelling and then executed `DROP FUNCTION IF EXISTS` on the old one,
// which resolves to the same routine, and a SUCCESSFUL apply left the database
// with no function at all.
//
// The count after the apply is the assertion that matters: it was 0.
//
// Both directions are exercised, and that is not symmetry for its own sake.
// Folding is needed on BOTH sides of the comparison, and a fix that folded only
// one side would still converge whenever the unfolded side happened to be
// lowercase already. A first version of this test created the function as
// `ptah_case_fn` and desired `Ptah_Case_Fn`; a mutant that folded only the
// desired side survived it, because folding `Ptah_Case_Fn` reaches the exact
// key the catalog already had. The mixed-case LIVE row is what makes the
// database-side fold load-bearing.
func TestFunctionCaseOnlySpelling_MySQLFamily_Integration(t *testing.T) {
	makeFunction := func(name string) *schemamodel.Database {
		return propertyFunction(schemamodel.Function{
			Name: name, Parameters: "a INT", Returns: "int",
			Language: "sql", Volatility: "IMMUTABLE", Security: "INVOKER", Body: "RETURN a + 1",
		})
	}

	tests := []struct {
		name    string
		live    string
		desired string
	}{
		{
			// Exercises the DATABASE-side fold: the catalog spelling is mixed
			// case, so an unfolded database key never meets the desired one.
			name: "live mixed case against desired lower case",
			live: "Ptah_Case_Fn", desired: "ptah_case_fn",
		},
		{
			// Exercises the DESIRED-side fold, the other half of the same rule.
			name: "live lower case against desired mixed case",
			live: "ptah_case_fn", desired: "Ptah_Case_Fn",
		},
	}

	for _, target := range mysqlFamilyTargets {
		for _, test := range tests {
			t.Run(target.name+"/"+test.name, func(t *testing.T) {
				dsn := target.dsn(t)
				c := qt.New(t)
				db := newPropertyDatabase(c, dsn)

				applyPropertySQL(c, db, target.dialect, makeFunction(test.live))
				c.Assert(queryRoutineCount(c, dsn, test.live), qt.Equals, 1)

				// The two spellings are one routine, so there is nothing to do.
				caseDiff := propertyDiff(c, db, target.dialect, makeFunction(test.desired))
				c.Check(caseDiff.FunctionsAdded, qt.HasLen, 0)
				c.Check(caseDiff.FunctionsRemoved, qt.HasLen, 0)
				c.Check(caseDiff.FunctionsModified, qt.HasLen, 0)

				// And applying it plans nothing and destroys nothing.
				applied := applyPropertySQL(c, db, target.dialect, makeFunction(test.desired))
				c.Check(applied, qt.HasLen, 0)
				c.Check(queryRoutineCount(c, dsn, test.live), qt.Equals, 1,
					qt.Commentf("a successful apply left no function of that name"))

				var value int
				c.Assert(db.QueryRow("SELECT ptah_case_fn(41)").Scan(&value), qt.IsNil)
				c.Check(value, qt.Equals, 42)
			})
		}
	}
}

// TestFunctionParametersIgnoreASameNamedProcedure_Integration is the acceptance
// for restricting the parameter read to functions.
//
// Both engines let one schema hold a procedure and a function of the same name,
// and information_schema.PARAMETERS keys both by SPECIFIC_NAME. Measured on
// MySQL 26.7.0, `dual_name(a INT) RETURNS int` beside
// `dual_name(IN p_x VARCHAR(50), IN p_y DECIMAL(10,2))` returned three rows for
// that name under a query filtered only by schema and ordinal, and the
// function's reconstructed signature became
// `a int, p_x varchar(50), p_y decimal(10,2)` -- parameter drift no apply could
// ever resolve.
//
// The procedure is created directly rather than through Ptah because what is
// under test is the FUNCTION's signature, not the procedure. Ptah models
// procedures, and the reader returns this one, so the collision the parameter
// map has to survive is reachable rather than prevented by a filter.
func TestFunctionParametersIgnoreASameNamedProcedure_Integration(t *testing.T) {
	for _, target := range mysqlFamilyTargets {
		t.Run(target.name, func(t *testing.T) {
			dsn := target.dsn(t)
			c := qt.New(t)
			db := newPropertyDatabase(c, dsn)

			desired := propertyFunction(schemamodel.Function{
				Name: "ptah_prop_fn", Parameters: "a INT", Returns: "int",
				Language: "sql", Volatility: "IMMUTABLE", Security: "INVOKER", Body: "RETURN a + 1",
			})
			applyPropertySQL(c, db, target.dialect, desired)
			c.Check(propertyDiff(c, db, target.dialect, desired).HasChanges(), qt.IsFalse)

			_, err := db.Exec(
				"CREATE PROCEDURE ptah_prop_fn(IN p_x VARCHAR(50), IN p_y DECIMAL(10,2)) SELECT 1",
			)
			c.Assert(err, qt.IsNil)

			// The procedure's arguments must not reach the function's signature.
			// Both routines come back now, keyed apart by kind: information_schema
			// .PARAMETERS keys both by SPECIFIC_NAME, so a map keyed by name alone
			// would hand one routine the other's arguments.
			reader := mysql.NewMySQLReader(db, "")
			live, err := reader.ReadSchemaContext(t.Context())
			c.Assert(err, qt.IsNil)
			c.Assert(live.Functions, qt.HasLen, 2)

			function := liveRoutineOfKind(c, live.Functions, schemamodel.FunctionKindFunction)
			c.Check(function.Parameters, qt.Equals, "a int")
			c.Check(function.Parameters, qt.Not(qt.Contains), "p_x")
			c.Check(function.Parameters, qt.Not(qt.Contains), "p_y")

			procedure := liveRoutineOfKind(c, live.Functions, schemamodel.FunctionKindProcedure)
			c.Check(procedure.Parameters, qt.Contains, "p_x")
			c.Check(procedure.Parameters, qt.Not(qt.Contains), "a int")

			// The function itself still converges: what the comparison now
			// reports is the undeclared PROCEDURE, as a removal, exactly as it
			// would report an undeclared function. That is what modeling the
			// kind means, and it is the one behavior change here.
			diff := propertyDiff(c, db, target.dialect, desired)
			c.Check(diff.FunctionsAdded, qt.HasLen, 0)
			c.Check(diff.FunctionsModified, qt.HasLen, 0)
			c.Check(diff.FunctionsRemoved, qt.HasLen, 0)
			c.Check(diff.ProceduresRemoved, qt.HasLen, 1)

			// The procedure is this test's own object; take it away explicitly
			// so the owned-database drop is not the only thing standing between
			// it and a leak.
			c.Cleanup(func() {
				_, dropErr := db.Exec("DROP PROCEDURE IF EXISTS ptah_prop_fn")
				c.Check(dropErr, qt.IsNil)
			})
		})
	}
}

// liveRoutineOfKind picks the one routine whose kind is kind, failing when the
// read holds none or more than one.
func liveRoutineOfKind(c *qt.C, routines []catalog.Function, kind string) catalog.Function {
	c.Helper()
	var found []catalog.Function
	for _, routine := range routines {
		if strings.EqualFold(strings.TrimSpace(routine.Kind), kind) {
			found = append(found, routine)
		}
	}
	c.Assert(found, qt.HasLen, 1)
	return found[0]
}

// TestFunctionSkippedLanguageNeverDropsTheLiveRoutine_Integration is the
// acceptance for the one outcome that must never ship: a drop whose paired
// create is skipped.
//
// A function exists on the server, and the desired declaration states
// `language="plpgsql"`. The comparator sees `language: sql -> plpgsql` and
// reports a MODIFICATION, the planner emits DROP + CREATE for it, and the
// renderer answers the CREATE with a skip comment because neither engine runs
// plpgsql. Applying that plan executes the drop and creates nothing: the
// operator asked for a change and got a deletion.
//
// The regression was introduced by splitting the drop out of the CREATE
// visitor. While the visitor emitted its own leading drop, the language skip
// suppressed BOTH halves together, so nothing was lost; once the drop became a
// separate node it stopped being covered by that skip. The two halves have to
// travel together, which is what this asserts.
//
// The count is read from the catalog after a SUCCESSFUL apply, because that is
// the failure mode: the migration reports success.
func TestFunctionSkippedLanguageNeverDropsTheLiveRoutine_Integration(t *testing.T) {
	tests := []struct {
		name     string
		language string
	}{
		{
			name:     "explicit plpgsql",
			language: "plpgsql",
		},
	}

	for _, target := range mysqlFamilyTargets {
		for _, test := range tests {
			t.Run(target.name+"/"+test.name, func(t *testing.T) {
				dsn := target.dsn(t)
				c := qt.New(t)
				db := newPropertyDatabase(c, dsn)

				live := propertyFunction(schemamodel.Function{
					Name: "ptah_prop_fn", Parameters: "a INT", Returns: "int",
					Language: "sql", Volatility: "IMMUTABLE", Security: "INVOKER",
					Body: "RETURN a + 1",
				})
				applyPropertySQL(c, db, target.dialect, live)
				c.Assert(queryRoutineCount(c, dsn, "ptah_prop_fn"), qt.Equals, 1)

				// Same function, but declared in a language this target cannot
				// run.
				desired := propertyFunction(schemamodel.Function{
					Name: "ptah_prop_fn", Parameters: "a INT", Returns: "int",
					Language: test.language, Volatility: "IMMUTABLE", Security: "INVOKER",
					Body: "RETURN a + 2",
				})

				statements := applyPropertySQL(c, db, target.dialect, desired)

				// Nothing executable may be planned for a replacement whose
				// CREATE half cannot render.
				for _, statement := range statements {
					c.Check(statement, qt.Not(qt.Contains), "DROP FUNCTION",
						qt.Commentf("a drop was planned for a create that is skipped: %s", statement))
				}

				// The live routine is still there, and still works.
				c.Check(queryRoutineCount(c, dsn, "ptah_prop_fn"), qt.Equals, 1,
					qt.Commentf("the apply succeeded and deleted the live function"))
				var value int
				c.Assert(db.QueryRow("SELECT ptah_prop_fn(41)").Scan(&value), qt.IsNil)
				c.Check(value, qt.Equals, 42)
			})
		}
	}
}

// TestFunctionWithoutALanguageIsTheTargetsOwn_Integration pins that a function
// declaring no language is in the target's, SQL, and is replaced like any
// other.
//
// The model filled an omitted language in as plpgsql, so the declaration below
// compared as `language: sql -> plpgsql`, and the renderer skipped its CREATE
// as a language this target does not run: the change was never applied, and
// the next plan asked for it again.
func TestFunctionWithoutALanguageIsTheTargetsOwn_Integration(t *testing.T) {
	for _, target := range mysqlFamilyTargets {
		t.Run(target.name, func(t *testing.T) {
			dsn := target.dsn(t)
			c := qt.New(t)
			db := newPropertyDatabase(c, dsn)
			applyPropertySQL(c, db, target.dialect, propertyFunction(schemamodel.Function{
				Name: "ptah_prop_fn", Parameters: "a INT", Returns: "int",
				Language: "sql", Volatility: "IMMUTABLE", Security: "INVOKER",
				Body: "RETURN a + 1",
			}))
			desired := propertyFunction(schemamodel.Function{
				Name: "ptah_prop_fn", Parameters: "a INT", Returns: "int",
				Volatility: "IMMUTABLE", Security: "INVOKER", Body: "RETURN a + 2",
			})

			applyPropertySQL(c, db, target.dialect, desired)

			var value int
			c.Assert(db.QueryRow("SELECT ptah_prop_fn(41)").Scan(&value), qt.IsNil)
			c.Assert(value, qt.Equals, 43)
			c.Assert(propertyDiff(c, db, target.dialect, desired).FunctionsModified, qt.HasLen, 0)
		})
	}
}

// TestFunctionCaseCollidingDeclarationsAreRefused_Integration pins that two
// declarations the target cannot tell apart are refused rather than silently
// reduced to one.
//
// This is the same shape as the skipped-drop defect one layer up. Routine
// identity is case-folded for COMPARISON, because the engines fold it; the
// duplicate-declaration check keys on the exact spelling. Two names that differ
// only by case therefore passed validation as two objects and collapsed to one
// in the comparator's map, so an apply against an empty database created ONE
// function and reported success. A declared object vanished with no diagnostic.
//
// The count against an empty database is the assertion that matters: two
// declarations must not become one routine.
func TestFunctionCaseCollidingDeclarationsAreRefused_Integration(t *testing.T) {
	for _, target := range mysqlFamilyTargets {
		t.Run(target.name, func(t *testing.T) {
			dsn := target.dsn(t)
			c := qt.New(t)
			db := newPropertyDatabase(c, dsn)

			colliding := &schemamodel.Database{Functions: []schemamodel.Function{
				{
					Name: "Ptah_Dup_Fn", Parameters: "a INT", Returns: "int",
					Language: "sql", Volatility: "IMMUTABLE", Security: "INVOKER",
					Body: "RETURN a + 1",
				},
				{
					Name: "ptah_dup_fn", Parameters: "a INT", Returns: "int",
					Language: "sql", Volatility: "IMMUTABLE", Security: "INVOKER",
					Body: "RETURN a + 2",
				},
			}}

			reader := mysql.NewMySQLReader(db, "")
			live, err := reader.ReadSchemaContext(t.Context())
			c.Assert(err, qt.IsNil)
			// The comparison must refuse, naming both spellings, rather than
			// producing a diff for whichever declaration survived the map.
			// Whether two names are one object is a question about the whole
			// declaration, so it is answered where the whole declaration is
			// supplied rather than in a plan that reads only the diff
			// (stokaro/ptah#2315).
			_, planErr := schemadiff.CompareWithDatabaseInfo(
				t.Context(), colliding, live, catalog.ServerInfo{Dialect: target.dialect}, nil, must.Must(builtin.New()),
			)
			c.Assert(planErr, qt.IsNotNil)
			c.Check(planErr.Error(), qt.Contains, "Ptah_Dup_Fn")
			c.Check(planErr.Error(), qt.Contains, "ptah_dup_fn")

			// Nothing was created, because nothing was planned.
			c.Check(queryRoutineCount(c, dsn, "ptah_dup_fn"), qt.Equals, 0)

			// The control: the SAME two bodies under names that do not collide
			// still plan and apply as two separate functions, so the refusal is
			// about the collision and not about declaring two functions.
			distinct := &schemamodel.Database{Functions: []schemamodel.Function{
				{
					Name: "ptah_dup_one", Parameters: "a INT", Returns: "int",
					Language: "sql", Volatility: "IMMUTABLE", Security: "INVOKER",
					Body: "RETURN a + 1",
				},
				{
					Name: "ptah_dup_two", Parameters: "a INT", Returns: "int",
					Language: "sql", Volatility: "IMMUTABLE", Security: "INVOKER",
					Body: "RETURN a + 2",
				},
			}}
			applyPropertySQL(c, db, target.dialect, distinct)
			c.Check(queryRoutineCount(c, dsn, "ptah_dup_one"), qt.Equals, 1)
			c.Check(queryRoutineCount(c, dsn, "ptah_dup_two"), qt.Equals, 1)
		})
	}
}

// TestFunctionReplacementDropsInAStatementOfItsOwn_Integration pins that the
// drop a replacement needs is planned, as its own statement.
//
// Without the drop the CREATE alone is Error 1304 "FUNCTION ... already
// exists" on both engines. This runs a real modification against a live
// server and requires both halves. The function created again keeps the
// sql_mode the server holds for it, so its CREATE runs between the statements
// that set that mode and restore the session's.
func TestFunctionReplacementDropsInAStatementOfItsOwn_Integration(t *testing.T) {
	for _, target := range mysqlFamilyTargets {
		t.Run(target.name, func(t *testing.T) {
			dsn := target.dsn(t)
			c := qt.New(t)
			db := newPropertyDatabase(c, dsn)

			first := propertyFunction(schemamodel.Function{
				Name: "ptah_prop_fn", Parameters: "a INT", Returns: "int",
				Language: "sql", Volatility: "IMMUTABLE", Security: "INVOKER", Body: "RETURN a + 1",
			})
			created := applyPropertySQL(c, db, target.dialect, first)
			// An ADDED function needs no drop: nothing of that name is there.
			c.Assert(created, qt.HasLen, 1)
			c.Check(created[0], qt.Contains, "CREATE FUNCTION")
			c.Check(created[0], qt.Not(qt.Contains), "DROP FUNCTION")

			second := propertyFunction(schemamodel.Function{
				Name: "ptah_prop_fn", Parameters: "a INT", Returns: "int",
				Language: "sql", Volatility: "IMMUTABLE", Security: "INVOKER", Body: "RETURN a + 2",
			})
			replaced := applyPropertySQL(c, db, target.dialect, second)
			c.Assert(replaced, qt.HasLen, 5)
			c.Check(replaced[0], qt.Contains, "DROP FUNCTION IF EXISTS")
			c.Check(replaced[1], qt.Contains, "SET @ptah_sql_mode = @@SESSION.sql_mode")
			c.Check(replaced[2], qt.Matches, `SET SESSION sql_mode = '[A-Z_,]+'`)
			c.Check(replaced[3], qt.Contains, "CREATE FUNCTION")
			c.Check(replaced[4], qt.Equals, "SET SESSION sql_mode = @ptah_sql_mode")
			// Each statement stands alone: no element carries a second one.
			for i, statement := range replaced {
				c.Check(strings.Count(statement, ";"), qt.Equals, 0,
					qt.Commentf("element %d ends without a terminator: %s", i+1, statement))
			}

			c.Check(propertyDiff(c, db, target.dialect, second).HasChanges(), qt.IsFalse)
			var value int
			c.Assert(db.QueryRow("SELECT ptah_prop_fn(40)").Scan(&value), qt.IsNil)
			c.Check(value, qt.Equals, 42)
		})
	}
}
