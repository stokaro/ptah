//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/enumrebuild"
)

// swapOrder gives the enum of orderedTable the order of heldOrder, as somebody
// does by hand after the migrations ran.
var swapOrder = []string{
	"ALTER TYPE st RENAME TO st_old", strings.TrimSuffix(heldOrder, "; "),
	"ALTER TABLE t ALTER COLUMN s TYPE st USING s::text::st", "DROP TYPE st_old",
}

// orderEntities is a Go package that declares orderedTable. The enum of a field
// has a name of its own.
const orderEntities = `package models

//ptah:schema:table name="t"
type T struct {
	//ptah:schema:field name="id" type="INTEGER" primary="true"
	ID int
	//ptah:schema:field name="s" type="ENUM" enum="low,medium,high" not_null="true"
	S string
}
`

// orderPrograms are the two command trees.
var orderPrograms = map[string]func(args ...string) (string, error){"ptah": runPtahNativeOutcome, "ptah-compat": runCompatVerb}

// orderGates are the commands whose exit code says whether two schemas are equal.
// Each compares a database whose enum has the order of heldOrder with one that
// has the order of declaredOrder and nothing else to tell apart. They share the
// databases, so the ones that write to a database come after the ones that read
// it.
var orderGates = []struct {
	name, program string
	// args are the command line; see [orderGatePlaces] for the names in braces.
	args []string
	// says is what the command prints when it does not count the order.
	says string
}{
	{name: "schema drift", program: "ptah", args: []string{"schema", "drift", "--db-url", "{target}", "--schema-file", "{schema}"},
		says: "No schema drift found, but an enum has its values in another order."},
	{name: "schema drift as JSON", program: "ptah", args: []string{"schema", "drift", "--db-url", "{target}", "--schema-file", "{schema}", "--format", "json"},
		says: `"not_planned": [`},
	{name: "schema drift for a workflow", program: "ptah", args: []string{"schema", "drift", "--db-url", "{target}", "--schema-file", "{schema}", "--format", "github-actions"},
		says: "::notice title=Ptah enum order not planned::"},
	{name: "schema compare", program: "ptah", args: []string{"schema", "compare", "--db-url", "{target}", "--schema-file", "{schema}", "--exit-code"},
		says: "Not planned (1):"},
	{name: "migrations baseline with entities", program: "ptah", args: []string{"migrations", "baseline", "--db-url", "{entitydb}", "--migrations-dir", "{dir}", "--root-dir", "{entities}"},
		says: "warning: Not planned: "},
	{name: "migrations drift", program: "ptah", args: []string{"migrations", "drift", "--db-url", "{history}", "--migrations-dir", "{dir}", "--shadow-db", "{dev}"},
		says: "No drift to correct: the database matches the schema its 1 applied migration produces, except for the order of enum values."},
	{name: "migrations drift as JSON", program: "ptah", args: []string{"migrations", "drift", "--db-url", "{history}", "--migrations-dir", "{dir}", "--shadow-db", "{dev}", "--format=json"},
		says: `"not_planned": [`},
	{name: "migrate drift", program: "ptah-compat", args: []string{"migrate", "drift", "--url", "{applied}", "--dir", "file://{project}/migrations", "--dev-url", "{dev}"},
		says: "No drift to correct: the database matches the schema its 1 applied migration produces, except for the order of enum values."},
	{name: "migrations baseline with a shadow database", program: "ptah", args: []string{"migrations", "baseline", "--db-url", "{target}", "--migrations-dir", "{dir}", "--shadow-db", "{dev}"},
		says: "warning: Not planned: "},
	{name: "migrations up", program: "ptah", args: []string{"migrations", "up", "--db-url", "{history}", "--migrations-dir", "{pending}", "--check-drift", "--shadow-db", "{dev}"},
		says: "Drift check: the database matches the schema its 1 applied migration produces, except for the order of enum values"},
	{name: "migrate apply with a drift check", program: "ptah-compat", args: []string{"migrate", "apply", "--env", "local", "-c", "file://{project}/atlas.hcl"},
		says: "Drift check: the database matches the schema its 1 applied migration produces, except for the order of enum values"},
}

// orderGatePlaces builds what the command lines of orderGates name.
func orderGatePlaces(c *qt.C) *strings.Replacer {
	c.Helper()
	files := map[string]string{"0000000001_init.up.sql": declaredOrder + orderedTable + ");\n", "0000000001_init.down.sql": "DROP TABLE t; DROP TYPE st;\n"}
	dir := directoryOf(c, files)
	files["0000000002_later.up.sql"], files["0000000002_later.down.sql"] = "ALTER TABLE t ADD COLUMN later int;\n", "ALTER TABLE t DROP COLUMN later;\n"
	history, _ := scratchReplayDatabase(c)
	runPtahNative(c, "migrations", "up", "--db-url", history, "--migrations-dir", dir)
	execOnDatabase(c, c.Context(), history, swapOrder...)

	project := c.TempDir()
	migrations := filepath.Join(project, "migrations")
	c.Assert(os.MkdirAll(migrations, 0o750), qt.IsNil)
	applied, _ := scratchReplayDatabase(c)
	dev, _ := scratchReplayDatabase(c)
	hash := func(name, content string) {
		c.Assert(os.WriteFile(filepath.Join(migrations, name), []byte(content), 0o600), qt.IsNil)
		_, err := runCompatVerb("migrate", "hash", "--dir", "file://"+filepath.ToSlash(migrations))
		c.Assert(err, qt.IsNil)
	}
	hash("1_init.sql", declaredOrder+orderedTable+");\n")
	out, err := runCompatVerb("migrate", "apply", "--url", applied, "--dir", "file://"+filepath.ToSlash(migrations))
	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	execOnDatabase(c, c.Context(), applied, swapOrder...)
	hash("2_later.sql", "ALTER TABLE t ADD COLUMN later int;\n")
	c.Assert(os.WriteFile(filepath.Join(project, "atlas.hcl"), []byte("env \"local\" {\n  url = "+strconv.Quote(applied)+"\n  dev = "+strconv.Quote(dev)+
		"\n  migration {\n    dir = \"file://"+filepath.ToSlash(migrations)+"\"\n  }\n"+compatDriftBlock+"}\n"), 0o600), qt.IsNil)

	return strings.NewReplacer(
		"{target}", heldOrderDatabase(c), "{schema}", writeSchemaSQL(c, declaredOrder+orderedTable+");"), "{dev}", dev,
		"{dir}", dir, "{pending}", directoryOf(c, files), "{history}", history,
		"{project}", filepath.ToSlash(project), "{applied}", applied,
		"{entities}", directoryOf(c, map[string]string{"models.go": orderEntities}),
		"{entitydb}", databaseBuiltFrom(c, "CREATE TYPE enum_t_s AS ENUM ('low','high','medium'); CREATE TABLE t (id integer PRIMARY KEY, s enum_t_s NOT NULL);"),
	)
}

// TestGatesPassTheOrderOfAnEnumE2E pins the answer to an order nobody asked to
// change. The exit code of a gate says whether there is something to do, and an
// apply leaves such an order alone: a gate that failed on it would fail after
// every apply. Each gate still names the enum with both orders.
func TestGatesPassTheOrderOfAnEnumE2E(t *testing.T) {
	t.Setenv("PTAH_ATLAS_MIGRATE_DRIFT", "1")
	places := orderGatePlaces(qt.New(t))
	for _, gate := range orderGates {
		t.Run(gate.name, func(t *testing.T) {
			c := qt.New(t)

			out, err := orderPrograms[gate.program](strings.Split(places.Replace(strings.Join(gate.args, "\x00")), "\x00")...)

			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			c.Assert(out, qt.Contains, gate.says)
			c.Assert(strings.Count(out, "has its values in the order ('low', 'high', 'medium'), and the schema declares ('low', 'medium', 'high')"), qt.Equals, 1, qt.Commentf("%s", out))
			c.Assert(out, qt.Contains, "Set PTAH_POSTGRES_ENUM_REORDER=1 to plan it")
		})
	}
}

// TestGatesCountTheOrderOfAnEnumOnRequestE2E is the other half: a run that asks
// for the order counts it as any other difference, and an apply corrects it.
func TestGatesCountTheOrderOfAnEnumOnRequestE2E(t *testing.T) {
	t.Setenv("PTAH_ATLAS_MIGRATE_DRIFT", "1")
	t.Setenv(enumrebuild.ReorderEnvVar, "1")
	places := orderGatePlaces(qt.New(t))
	for _, gate := range orderGates {
		t.Run(gate.name, func(t *testing.T) {
			c := qt.New(t)

			out, err := orderPrograms[gate.program](strings.Split(places.Replace(strings.Join(gate.args, "\x00")), "\x00")...)

			c.Assert(err, qt.IsNotNil, qt.Commentf("%s", out))
			c.Assert(out, qt.Not(qt.Contains), gate.says)
			c.Assert(out, qt.Not(qt.Contains), "PTAH_POSTGRES_ENUM_REORDER")
		})
	}
}

// TestGatesRefuseAMalformedReorderRequestE2E gives each gate a value that is no
// boolean. None of them reads it as no request.
func TestGatesRefuseAMalformedReorderRequestE2E(t *testing.T) {
	t.Setenv("PTAH_ATLAS_MIGRATE_DRIFT", "1")
	places := orderGatePlaces(qt.New(t))
	t.Setenv(enumrebuild.ReorderEnvVar, "yes")
	for _, gate := range orderGates {
		t.Run(gate.name, func(t *testing.T) {
			c := qt.New(t)

			out, err := orderPrograms[gate.program](strings.Split(places.Replace(strings.Join(gate.args, "\x00")), "\x00")...)

			c.Assert(err, qt.IsNotNil, qt.Commentf("%s", out))
			c.Assert(out+err.Error(), qt.Contains, `invalid boolean value "yes" for PTAH_POSTGRES_ENUM_REORDER`)
		})
	}
}

// TestMigrationsDriftBringsTheOrderOfAnEnumBackE2E asks for the order and reads
// the statements the report prints. Nothing runs them.
func TestMigrationsDriftBringsTheOrderOfAnEnumBackE2E(t *testing.T) {
	t.Setenv(enumrebuild.ReorderEnvVar, "1")
	c := qt.New(t)
	places := orderGatePlaces(c)
	history := places.Replace("{history}")

	out, err := runPtahNativeOutcome("migrations", "drift", "--db-url", history, "--migrations-dir", places.Replace("{dir}"), "--shadow-db", places.Replace("{dev}"))

	c.Assert(err, qt.IsNotNil)
	c.Assert(out, qt.Contains, "enum values in another order st")
	c.Assert(out, qt.Contains, "CREATE TYPE \"st\" AS ENUM ('low', 'medium', 'high');")
	c.Assert(readStrings(c, history, enumValuesQuery), qt.DeepEquals, []string{"st low,high,medium"})
}

// orderTestRun is a `migrations test` run whose case migrates a new database and
// applies the entities, where the migrations leave the enum in another order.
// objects are created beside the table.
func orderTestRun(c *qt.C, objects string) (string, error) {
	c.Helper()
	migrations := directoryOf(c, map[string]string{
		"0000000001_init.up.sql":   "CREATE TYPE enum_t_s AS ENUM ('low','high','medium'); CREATE TABLE t (id integer PRIMARY KEY, s enum_t_s NOT NULL); " + objects + "\n",
		"0000000001_init.down.sql": "SELECT 1;\n",
	})
	cases := directoryOf(c, map[string]string{"order.yaml": `cases:
  - name: apply after migrate
    steps:
      - migrate_to: latest
      - apply_schema: true
      - assert:
          query: "SELECT string_agg(enumlabel, ',' ORDER BY enumsortorder) FROM pg_enum"
          scalar: "low,high,medium"
`})
	target, _ := scratchReplayDatabase(c)
	return runPtahNativeOutcome("migrations", "test", "--db-url", target, "--dir", cases, "--migrations-dir", migrations,
		"--root-dir", directoryOf(c, map[string]string{"models.go": orderEntities}))
}

// TestApplySchemaStepLeavesTheOrderOfAnEnumE2E runs an apply_schema step over a
// database with another order. The step follows the rule of `schema apply`: it
// leaves the order and names it, also where a function that uses the enum would
// refuse the type created again.
func TestApplySchemaStepLeavesTheOrderOfAnEnumE2E(t *testing.T) {
	c := qt.New(t)

	out, err := orderTestRun(c, "CREATE FUNCTION rank(v enum_t_s) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT 1';")

	c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
	c.Assert(out, qt.Contains, "desired schema already applied; not planned: enum enum_t_s has its values in the order ('low', 'high', 'medium')")
}

// TestApplySchemaStepChangesTheOrderOfAnEnumOnRequestE2E asks for the order, so
// the assertion of the case, which reads the held one, fails.
func TestApplySchemaStepChangesTheOrderOfAnEnumOnRequestE2E(t *testing.T) {
	c := qt.New(t)
	t.Setenv(enumrebuild.ReorderEnvVar, "1")

	out, err := orderTestRun(c, "")

	c.Assert(err, qt.IsNotNil)
	c.Assert(out, qt.Contains, "desired schema applied")
	c.Assert(out, qt.Contains, "low,medium,high")
	c.Assert(out, qt.Not(qt.Contains), "not planned")
}
