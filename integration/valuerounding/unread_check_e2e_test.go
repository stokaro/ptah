//go:build integration

package valuerounding_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// unreadCheck is the condition the up file asks of a column of text declared
// as a number: no pair of types says which digits the text holds, so the check
// refuses the file while the column holds any value that is not NULL.
const unreadCheck = "IS NOT NULL) THEN 0 ELSE 1 END"

// generatedOverNoValue runs `migrations generate` from target, whose column
// holds no value, to the desired schema of engine, and returns the directory
// and the text of its up file.
func generatedOverNoValue(c *qt.C, target, desired string) (dir, text string) {
	c.Helper()
	dir = filepath.Join(c.TempDir(), "migrations")
	c.Assert(os.Mkdir(dir, 0o750), qt.IsNil)
	result := ptah(c, "migrations", "generate", "--db-url", target, "--schema-file", schemaFile(c, desired),
		"--migrations-dir", dir, "--name", "text_to_number")
	c.Assert(result.ExitCode, qt.Equals, 0, outcome(result))
	return dir, upFile(c, dir)
}

// TestMigrationsUpRefusesTextUnderANumberOverAValueE2E generates the change of
// a column of text to a number while its only row holds NULL, then stores a
// value before applying the file. The file carries a check that the column
// holds no value that is not NULL, so the run refuses and names the flag that
// asks for the change, and the text reads back unchanged.
func TestMigrationsUpRefusesTextUnderANumberOverAValueE2E(t *testing.T) {
	for _, engine := range textUnderNumberEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			target := engine.server.scratch(c, engine.table, engine.empty)
			dir, text := generatedOverNoValue(c, target, engine.desired)
			run(c, target, "TRUNCATE TABLE prices")
			run(c, target, engine.row)

			applied := up(c, target, dir)

			c.Assert(text, qt.Contains, roundingCheck)
			c.Assert(text, qt.Contains, unreadCheck)
			c.Assert(applied.ExitCode, qt.Equals, 2, outcome(applied))
			c.Assert(applied.Stderr, qt.Contains, checkRefusal)
			c.Assert(applied.Stderr, qt.Contains, "or ask for the change with --allow-value-rounding")
			c.Assert(read(c, target, engine.read), qt.Equals, engine.held)
		})
	}
}

// TestMigrationsUpConvertsTextUnderANumberOverNoValueE2E is the control: the
// same file over a column that still holds only NULL applies without the
// flag, and the column takes the number type.
func TestMigrationsUpConvertsTextUnderANumberOverNoValueE2E(t *testing.T) {
	for _, engine := range textUnderNumberEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			target := engine.server.scratch(c, engine.table, engine.empty)
			dir, _ := generatedOverNoValue(c, target, engine.desired)

			applied := up(c, target, dir)

			c.Assert(applied.ExitCode, qt.Equals, 0, outcome(applied))
			c.Assert(read(c, target, engine.readType), qt.Equals, engine.converted)
		})
	}
}
