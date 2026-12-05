//go:build integration

package valuerounding_test

import (
	"database/sql"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/dispatchwitness"
	"ptah.run/migration/migrator"
)

// lockingEngine is a server whose dialect states a table lock that keeps
// writers out between the last read of a table's rows and the statement that
// converts its column, and a writer that gives up on a lock after a second.
type lockingEngine struct {
	name   string
	server server
	// table creates prices with amount of three digits after the point, and
	// row 4, which fits one.
	table, row string
	// declared is the type the desired schema gives amount.
	declared string
	// patient makes a session give up on a lock it waited a second for.
	patient string
	// timedOut is what the server says to a writer that gave up.
	timedOut string
	// readBack reads amount of every row, in id order, as one string.
	readBack string
	// converted is what readBack answers after the change ran over row 4.
	converted string
}

var lockingEngines = []lockingEngine{
	{
		name: "postgres", server: postgresServer,
		table: "CREATE TABLE prices (id int PRIMARY KEY, amount numeric(8,3))", row: "INSERT INTO prices VALUES (4, 1.5)",
		declared: "numeric(8,1)", patient: "SET lock_timeout = '1s'", timedOut: `.*lock timeout.*`,
		readBack: "SELECT string_agg(amount::text, ',' ORDER BY id) FROM prices", converted: "1.5",
	},
	{
		name: "sqlserver", server: sqlServerServer,
		table: "CREATE TABLE prices (id INT PRIMARY KEY, amount DECIMAL(8,3))", row: "INSERT INTO prices VALUES (4, 1.5)",
		declared: "DECIMAL(8,1)", patient: "SET LOCK_TIMEOUT 1000", timedOut: `.*Lock request time out period exceeded.*`,
		readBack:  "SELECT STRING_AGG(CONVERT(varchar(40), amount), ',') WITHIN GROUP (ORDER BY id) FROM prices",
		converted: "1.5",
	},
	{
		name:   "mysql",
		server: server{engine: dbtarget.MySQLAdmin, create: "CREATE DATABASE `%[1]s`", drop: []string{"DROP DATABASE IF EXISTS `%[1]s`"}},
		table:  "CREATE TABLE prices (id int PRIMARY KEY, amount decimal(8,3))", row: "INSERT INTO prices VALUES (4, 1.5)",
		declared: "decimal(8,1)", patient: "SET SESSION lock_wait_timeout = 1", timedOut: `.*Lock wait timeout exceeded.*`,
		readBack: "SELECT GROUP_CONCAT(amount ORDER BY id) FROM prices", converted: "1.5",
	},
	{
		name:   "mariadb",
		server: server{engine: dbtarget.MariaDBAdmin, create: "CREATE DATABASE `%[1]s`", drop: []string{"DROP DATABASE IF EXISTS `%[1]s`"}},
		table:  "CREATE TABLE prices (id int PRIMARY KEY, amount decimal(8,3))", row: "INSERT INTO prices VALUES (4, 1.5)",
		declared: "decimal(8,1)", patient: "SET SESSION lock_wait_timeout = 1", timedOut: `.*Lock wait timeout exceeded.*`,
		readBack: "SELECT GROUP_CONCAT(amount ORDER BY id) FROM prices", converted: "1.5",
	},
}

// lowerScaleAs declares prices.amount as declared.
func lowerScaleAs(declared string) *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Price", Name: "prices"}},
		Fields: []schemamodel.Field{
			{StructName: "Price", Name: "id", Type: "int", Primary: true},
			{StructName: "Price", Name: "amount", Type: declared, Nullable: true},
		},
	}
}

// TestApplyPlanKeepsWritersOutUntilTheConversionLive writes a row with digits
// from another session at the moment the apply sends the statement that
// converts the column, after its last read of the rows. The apply holds the
// table lock its dialect states by then, so the writer waits for it and gives
// up after a second, and the conversion runs over the rows the read saw.
// Without the lock the row commits, the conversion rounds it, and the writer
// reports no error.
func TestApplyPlanKeepsWritersOutUntilTheConversionLive(t *testing.T) {
	for _, engine := range lockingEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			target := engine.server.scratch(c, engine.table, engine.row)
			conn, err := dbschema.ConnectToDatabase(c.Context(), target)
			c.Assert(err, qt.IsNil)
			defer dbschema.CloseAndWarn(conn)
			plan, err := atlasschema.PlanApply(c.Context(), conn, atlasschema.ApplyOptions{
				Desired: lowerScaleAs(engine.declared), Runtime: must.Must(builtin.New()),
			})
			c.Assert(err, qt.IsNil)
			c.Assert(must.Must(plan.Statements()), qt.HasLen, 1)
			writer := pinnedSession(c, target)
			_, err = writer.ExecContext(c.Context(), engine.patient)
			c.Assert(err, qt.IsNil)
			var writeErr error
			sent := 0
			ctx := dispatchwitness.With(c.Context(), func() {
				sent++
				_, writeErr = writer.ExecContext(c.Context(), "INSERT INTO prices VALUES (2, 1234.543)")
			})

			err = plan.Execute(ctx, conn, migrator.MigrationTxModeFile)

			c.Assert(err, qt.IsNil)
			c.Assert(sent, qt.Equals, 1)
			c.Assert(writeErr, qt.ErrorMatches, engine.timedOut)
			c.Assert(read(c, target, engine.readBack), qt.Equals, engine.converted)
		})
	}
}

// pinnedSession is one session of database of its own, closed when the test
// ends.
func pinnedSession(c *qt.C, database string) *sql.Conn {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), database)
	c.Assert(err, qt.IsNil)
	session, err := conn.Conn(c.Context())
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		c.Check(session.Close(), qt.IsNil)
		dbschema.CloseAndWarn(conn)
	})
	return session
}
