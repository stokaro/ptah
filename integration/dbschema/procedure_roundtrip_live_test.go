//go:build integration

package dbschema_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/difftypes"
	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/planner"
)

// TestPostgresLiveProcedureConverges is what stokaro/ptah#1722 asked for on the
// PostgreSQL side.
//
// A procedure was filtered out of every read -- `AND p.prokind = 'f'`, with no
// diagnostic -- so a database holding one produced a clean diff and the
// operator was told a whole object kind matched when it had never been looked
// at. Only a live round trip shows the filter is gone: the read has to return
// the procedure, the comparison has to leave it alone, and a removal has to
// emit the verb the server takes.
func TestPostgresLiveProcedureConverges(t *testing.T) {
	c := qt.New(t)
	conn, schemaName := newDocumentSchema(c, dbtarget.PostgreSQL)

	declared := &schemamodel.Database{Functions: []schemamodel.Function{{
		Name:       schemaName + ".bump",
		Kind:       schemamodel.FunctionKindProcedure,
		Parameters: "n integer",
		Language:   "sql",
		Security:   "INVOKER",
		Body:       "SELECT n",
	}}}

	// 1. The creation is planned and the server takes it: a CREATE PROCEDURE
	//    carrying RETURNS would not parse, which is the grammar difference the
	//    kind exists for. The read then returns it, so the document plans
	//    nothing more: a read that dropped it would ask for the same CREATE on
	//    every run.
	live := settleDeclared(c, conn, declared, schemaName)
	c.Assert(live.Functions, qt.HasLen, 1)

	// 2. It is a working procedure, not merely a catalog row that reads back.
	_, err := conn.ExecContext(c.Context(), fmt.Sprintf(`CALL %q."bump"(1)`, schemaName))
	c.Assert(err, qt.IsNil)

	// 3. A removal is reported as a procedure and dropped with the verb the
	//    server takes. DROP FUNCTION aimed at one is refused by name.
	nothing := &schemamodel.Database{}
	removed := compareDeclared(c, conn, nothing, schemaName)
	c.Assert(removed.ProceduresRemoved, qt.HasLen, 1)
	c.Assert(removed.FunctionsRemoved, qt.HasLen, 0)
	settleDeclared(c, conn, nothing, schemaName)
}

// TestMySQLLiveProcedureConverges is the same round trip on the other family,
// whose reader filtered `ROUTINE_TYPE = 'FUNCTION'` for the same reason and
// with the same silence.
func TestMySQLLiveProcedureConverges(t *testing.T) {
	dbURL := dbtarget.URL(t, dbtarget.MySQL)
	c := qt.New(t)
	ctx := t.Context()

	conn, err := dbschema.ConnectToDatabase(ctx, dbURL)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)

	name := fmt.Sprintf("ptah_proc_%d", time.Now().Unix())
	defer func() {
		_, _ = conn.ExecContext(context.Background(), "DROP PROCEDURE IF EXISTS `"+name+"`")
	}()

	declared := &schemamodel.Database{Functions: []schemamodel.Function{{
		Name:       name,
		Kind:       schemamodel.FunctionKindProcedure,
		Parameters: "n int",
		Language:   "sql",
		Security:   "INVOKER",
		Volatility: "VOLATILE",
		Body:       "SELECT n",
	}}}

	created := compareDeclared(c, conn, declared)
	c.Assert(created.FunctionsAdded, qt.HasLen, 1)
	applyLiveRoutines(c, ctx, conn, created, declared, platform.MySQL)

	converged := compareDeclared(c, conn, declared)
	c.Assert(converged.FunctionsAdded, qt.HasLen, 0)
	c.Assert(converged.FunctionsModified, qt.HasLen, 0)

	_, err = conn.ExecContext(ctx, "CALL `"+name+"`(1)")
	c.Assert(err, qt.IsNil)
}

// applyLiveRoutines plans the diff and runs every statement it produces.
func applyLiveRoutines(
	c *qt.C,
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	diff *difftypes.SchemaDiff,
	declared *schemamodel.Database,
	dialect string,
) {
	c.Helper()
	statements, err := planner.GenerateSchemaDiffSQLStatementsWithOptions(
		context.Background(), must.Must(builtin.New()),
		diff, dialect, planext.Options{Capabilities: conn.Info().Capabilities},
	)
	c.Assert(err, qt.IsNil)
	c.Assert(statements, qt.Not(qt.HasLen), 0)
	for _, statement := range statements {
		_, execErr := conn.ExecContext(ctx, statement)
		c.Assert(execErr, qt.IsNil, qt.Commentf("statement:\n%s", statement))
	}
}
