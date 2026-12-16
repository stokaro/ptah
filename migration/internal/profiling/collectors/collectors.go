// Package collectors lists the engines migration/dbtest can profile, for the
// workflow to look up by dialect. The package holds no rule: each collector
// lives in its engine's package and states the dialect it serves.
package collectors

import (
	"ptah.run/core/platform"
	"ptah.run/migration/internal/profiling"
	"ptah.run/migration/internal/profiling/mysqlprofile"
	"ptah.run/migration/internal/profiling/pgprofile"
	"ptah.run/migration/internal/profiling/sqlserverprofile"
)

// All returns every built-in collector. Each call returns a new slice.
func All() []profiling.Service {
	return []profiling.Service{
		{Dialect: pgprofile.Dialect, Open: pgprofile.Open, CheckServer: pgprofile.CheckServer},
		{Dialect: sqlserverprofile.Dialect, Open: sqlserverprofile.Open, CheckServer: sqlserverprofile.CheckServer},
		{Dialect: platform.MySQL, Open: mysqlprofile.OpenMySQL, CheckServer: mysqlprofile.CheckServer},
		{Dialect: platform.MariaDB, Open: mysqlprofile.OpenMariaDB, CheckServer: mysqlprofile.CheckServer},
	}
}

// Lookup returns the collector serving dialect, which may be spelled any way
// platform.NormalizeDialect accepts.
func Lookup(dialect string) (profiling.Service, bool) {
	name := platform.NormalizeDialect(dialect)
	for _, service := range All() {
		if name != "" && service.Dialect == name {
			return service, true
		}
	}
	return profiling.Service{}, false
}
