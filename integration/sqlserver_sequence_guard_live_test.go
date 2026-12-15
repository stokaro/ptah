//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/goschema"
	"ptah.run/core/platform"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
)

// TestSQLServerSequenceGuardFindsTheSchemaItsNameCarriesLive_HappyPath renders
// a sequence declared as app.s with an existence guard and runs the file twice.
// The guard looks for s in app, where CREATE SEQUENCE [app].[s] put it, so the
// second run skips the statement. A guard that looked for app.s in dbo never
// found it, and the second run failed with Msg 2714.
func TestSQLServerSequenceGuardFindsTheSchemaItsNameCarriesLive_HappyPath(t *testing.T) {
	c := qt.New(t)
	server := connectDevDialect(c, sqlServerTableOf(c, "EXEC('CREATE SCHEMA app')"))
	description, err := goschema.ParseSource(builtintest.Annotations(), "s.go", `package s

//ptah:schema:sequence name="app.s" if_not_exists="true"
type S struct {
	//ptah:schema:field name="id" type="INT" primary="true"
	ID int
}
`)
	c.Assert(err, qt.IsNil)
	statements, err := builtin.GetOrderedCreateStatements(&description, platform.SQLServer)
	c.Assert(err, qt.IsNil)
	_, err = runUntilRefused(c, server, statements)
	c.Assert(err, qt.IsNil)

	failed, err := runUntilRefused(c, server, statements)

	c.Assert(err, qt.IsNil, qt.Commentf("%s", failed))
	var sequences int
	c.Assert(server.QueryRowContext(c.Context(),
		"SELECT COUNT(*) FROM sys.sequences WHERE schema_id = SCHEMA_ID('app') AND name = 's'").Scan(&sequences), qt.IsNil)
	c.Assert(sequences, qt.Equals, 1)
}
