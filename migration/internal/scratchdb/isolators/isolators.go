// Package isolators lists the engines that give a test case a database of
// its own in a way of their own, and the engines that remove one in a way of
// their own, for migration/internal/scratchdb to look up by dialect. An engine
// whose server creates databases states it in its descriptor instead and needs
// no isolation entry. The package holds no rule: each isolation and removal
// lives in its engine's package and states the dialect it serves.
package isolators

import (
	"context"

	"ptah.run/dbschema"
	"ptah.run/migration/internal/scratchdb/oraclescratch"
	"ptah.run/migration/internal/scratchdb/pgscratch"
	"ptah.run/migration/internal/scratchdb/sqlitescratch"
	"ptah.run/migration/internal/scratchdb/sqlserverscratch"
)

// Service gives a case of one dialect a database of its own.
type Service struct {
	// Dialect is the canonical dialect name, as platform.NormalizeDialect
	// returns it.
	Dialect string
	// Isolate provisions the database next to the one baseURL names, and
	// returns its URL and the function that removes it.
	Isolate func(ctx context.Context, baseURL string) (url string, release func() error, err error)
}

// All returns every built-in isolation. Each call returns a new slice.
func All() []Service {
	return []Service{
		{Dialect: oraclescratch.Dialect, Isolate: oraclescratch.Isolate},
		{Dialect: sqlitescratch.Dialect, Isolate: sqlitescratch.Isolate},
	}
}

// Removal removes a database a server created for one case, for an engine
// whose plain DROP DATABASE can leave it behind.
type Removal struct {
	// Dialect is the canonical dialect name of the server, as the connection
	// reports it.
	Dialect string
	// Drop removes the database name on the server conn is connected to.
	Drop func(ctx context.Context, conn *dbschema.DatabaseConnection, name string) error
}

// Removals returns every built-in removal. Each call returns a new slice.
func Removals() []Removal {
	return []Removal{
		{Dialect: pgscratch.Dialect, Drop: pgscratch.Drop},
		{Dialect: sqlserverscratch.Dialect, Drop: sqlserverscratch.Drop},
	}
}
