//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"io"
	"reflect"
	"testing"

	_ "github.com/ClickHouse/clickhouse-go/v2" // registers the "clickhouse" database/sql driver the wrapper is compared with
	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clickhousereadfailure"
	"ptah.run/internal/dbtarget"
)

// The optional interfaces of database/sql/driver that database/sql looks for
// on each object a connection returns. Execer, Queryer and ColumnConverter are
// left out: they are deprecated, and database/sql prefers the context forms
// listed here. A transaction is left out too, since database/sql looks for no
// optional interface on one. RowsColumnScanner, which the toolchain's
// database/sql looks for, is newer than the module's language version, so the
// rows are compared on its method, ScanColumn, as well.
var (
	connInterfaces = []reflect.Type{
		reflect.TypeFor[driver.ConnBeginTx](),
		reflect.TypeFor[driver.ConnPrepareContext](),
		reflect.TypeFor[driver.ExecerContext](),
		reflect.TypeFor[driver.QueryerContext](),
		reflect.TypeFor[driver.Pinger](),
		reflect.TypeFor[driver.SessionResetter](),
		reflect.TypeFor[driver.Validator](),
		reflect.TypeFor[driver.NamedValueChecker](),
	}
	stmtInterfaces = []reflect.Type{
		reflect.TypeFor[driver.StmtExecContext](),
		reflect.TypeFor[driver.StmtQueryContext](),
		reflect.TypeFor[driver.NamedValueChecker](),
	}
	rowsInterfaces = []reflect.Type{
		reflect.TypeFor[driver.RowsNextResultSet](),
		reflect.TypeFor[driver.RowsColumnTypeScanType](),
		reflect.TypeFor[driver.RowsColumnTypeDatabaseTypeName](),
		reflect.TypeFor[driver.RowsColumnTypeLength](),
		reflect.TypeFor[driver.RowsColumnTypeNullable](),
		reflect.TypeFor[driver.RowsColumnTypePrecisionScale](),
	}
)

// implementedInterfaces names each of interfaces with whether value
// implements it, and each of methods with whether value has it.
func implementedInterfaces(value any, interfaces []reflect.Type, methods ...string) []string {
	names := make([]string, 0, len(interfaces)+len(methods))
	for _, each := range interfaces {
		names = append(names, fmt.Sprintf("%s=%t", each, reflect.TypeOf(value).Implements(each)))
	}
	for _, method := range methods {
		_, ok := reflect.TypeOf(value).MethodByName(method)
		names = append(names, fmt.Sprintf("%s=%t", method, ok))
	}
	return names
}

// The connection clickhousereadfailure.Connector opens implements the optional
// interfaces clickhouse-go's database/sql connection implements, and so do its
// prepared statements and its rows. database/sql decides what to call by
// which interfaces a value has, so a wrapper that hides one changes what
// database/sql does, and one that adds one makes it call a method the driver
// lacks. A clickhouse-go release that adds an interface fails this test until
// the wrapper forwards it; one that removes a method the wrapper forwards
// makes Connect refuse the connection.
func TestClickHouseReadFailureConnectorForwardsTheDriversInterfaces(t *testing.T) {
	c := qt.New(t)
	ctx := c.Context()
	// clickhouse-go parses the URL form, scheme included.
	dsn := dbtarget.URL(c, dbtarget.ClickHouse)
	pool, err := sql.Open("clickhouse", dsn)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _ = pool.Close() })
	clickhouseDriver := pool.Driver()

	raw, err := clickhouseDriver.Open(dsn)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _ = raw.Close() })
	wrapped, err := clickhousereadfailure.Connector(clickhouseDriver, dsn, clickhousereadfailure.UnknownURL()).Connect(ctx)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _ = wrapped.Close() })
	c.Assert(implementedInterfaces(wrapped, connInterfaces), qt.DeepEquals, implementedInterfaces(raw, connInterfaces))

	rawRows := driverRowsOf(c, raw)
	wrappedRows := driverRowsOf(c, wrapped)
	c.Assert(implementedInterfaces(wrappedRows, rowsInterfaces, "ScanColumn"), qt.DeepEquals,
		implementedInterfaces(rawRows, rowsInterfaces, "ScanColumn"),
	)

	table := devDialectScratchName()
	driverExec(c, raw, "CREATE TABLE "+table+" (x UInt8) ENGINE = Memory")
	c.Cleanup(func() {
		_, dropErr := pool.ExecContext(context.WithoutCancel(ctx), "DROP TABLE IF EXISTS "+table)
		c.Check(dropErr, qt.IsNil)
	})
	rawStmt := driverPrepare(c, raw, "INSERT INTO "+table)
	wrappedStmt := driverPrepare(c, wrapped, "INSERT INTO "+table)
	c.Assert(implementedInterfaces(wrappedStmt, stmtInterfaces), qt.DeepEquals, implementedInterfaces(rawStmt, stmtInterfaces))
}

// driverRowsOf reads one row's query on conn and closes its rows when the test
// ends.
func driverRowsOf(c *qt.C, conn driver.Conn) driver.Rows {
	c.Helper()
	queryer, ok := conn.(driver.QueryerContext)
	c.Assert(ok, qt.IsTrue)
	rows, err := queryer.QueryContext(c.Context(), "SELECT 1", nil)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _ = rows.Close() })
	values := make([]driver.Value, 1)
	c.Assert(rows.Next(values), qt.IsNil)
	c.Assert(rows.Next(values), qt.Equals, io.EOF)
	return rows
}

// driverExec runs statement on conn.
func driverExec(c *qt.C, conn driver.Conn, statement string) {
	c.Helper()
	execer, ok := conn.(driver.ExecerContext)
	c.Assert(ok, qt.IsTrue)
	_, err := execer.ExecContext(c.Context(), statement, nil)
	c.Assert(err, qt.IsNil)
}

// driverPrepare prepares query on conn and closes the statement when the test ends.
func driverPrepare(c *qt.C, conn driver.Conn, query string) driver.Stmt {
	c.Helper()
	preparer, ok := conn.(driver.ConnPrepareContext)
	c.Assert(ok, qt.IsTrue)
	stmt, err := preparer.PrepareContext(c.Context(), query)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _ = stmt.Close() })
	return stmt
}
