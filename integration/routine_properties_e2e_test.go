//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

func TestRoutinePropertiesRoundTripE2E(t *testing.T) {
	for _, engine := range storedValueEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			_, target := scratch.builtOnOneSession(c, "routine_settings")
			applyRoutineProperties(c, target, engine.name, "settings", `//ptah:schema:function name="fn" params="a INT" returns="INT" language="sql" settings="search_path=public" body="RETURN a"`)
		})
	}
	t.Run("postgres", func(t *testing.T) {
		c := qt.New(t)
		target := postgresScratchDevURL(c, "ptah_routine_properties")
		applyRoutineProperties(c, target, "postgres", "data_access", `//ptah:schema:function name="fn1" params="a INT" returns="INT" language="sql" volatility="IMMUTABLE" data_access="NO SQL" body="SELECT a"
//ptah:schema:function name="fn2" params="a INT" returns="INT" language="sql" volatility="STABLE" data_access="READS SQL DATA" body="SELECT a"
//ptah:schema:function name="fn3" params="a INT" returns="INT" language="sql" volatility="IMMUTABLE" data_access="MODIFIES SQL DATA" body="SELECT a"
//ptah:schema:procedure name="p1" language="sql" data_access="MODIFIES SQL DATA" body="SELECT 1"
//ptah:schema:procedure name="p2" language="sql" data_access="CONTAINS SQL" body="SELECT 1"
//ptah:schema:procedure name="p3" language="sql" volatility="STABLE" body="SELECT 1"`)
	})
}

func applyRoutineProperties(c *qt.C, target, dialect, property, declarations string) {
	c.Helper()
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "routines.go"), []byte("package routines\n\n"+declarations+"\ntype Routines struct{}\n"), 0o600), qt.IsNil)
	validation := runPtahIn(c, "schema", "validate", "--dialect", dialect, "--root-dir", dir, "--no-skipped")
	c.Assert(validation.ExitCode, qt.Not(qt.Equals), 0, historyComment(validation))
	c.Assert(validation.Stdout+validation.Stderr, qt.Contains, property, historyComment(validation))
	applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--root-dir", dir, "--auto-approve")
	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(applied.Stdout, qt.Contains, "CREATE", historyComment(applied))
	planned := runPtahIn(c, "schema", "apply", "--db-url", target, "--root-dir", dir, "--dry-run")
	c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
	c.Assert(planned.Stdout, qt.Contains, "Schema is synced, no changes to be made.", historyComment(planned))
}
