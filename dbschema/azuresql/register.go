// Package azuresql enables Microsoft Entra authentication for SQL Server.
// Its separate import keeps the Azure SDK out of local migration programs.
package azuresql

import (
	"database/sql"
	"database/sql/driver"
	"sync"

	"github.com/microsoft/go-mssqldb/azuread"
)

// Register enables azuresql URLs and SQL Server fedauth parameters in this
// process. Call it before opening a connection. Repeated calls are safe.
func Register() {
	register()
}

var register = sync.OnceFunc(func() {
	sql.Register("ptah-azuresql", &entraDriver{})
})

// azuread.Driver.Open connects with a background context. OpenConnector
// lets database/sql pass the caller's context to each new connection.
type entraDriver struct{ azuread.Driver }

func (*entraDriver) OpenConnector(dsn string) (driver.Connector, error) {
	return azuread.NewConnector(dsn)
}
