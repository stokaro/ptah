// Package builtinconnectors registers the connectors Ptah is built with, one
// per built-in dialect it connects to. Each engine names the dialects it
// serves, so this package names none.
package builtinconnectors

import (
	"fmt"
	"slices"
	"sync"

	"ptah.run/internal/connector"
	"ptah.run/internal/connector/clickhouseconnect"
	"ptah.run/internal/connector/mssqlconnect"
	"ptah.run/internal/connector/mysqlconnect"
	"ptah.run/internal/connector/oracleconnect"
	"ptah.run/internal/connector/pgconnect"
	"ptah.run/internal/connector/sqliteconnect"
)

// Registry returns the built-in connectors.
var Registry = sync.OnceValue(func() *connector.Registry {
	registry, err := connector.NewRegistry(slices.Concat(
		pgconnect.Registrations(),
		mysqlconnect.Registrations(),
		clickhouseconnect.Registrations(),
		sqliteconnect.Registrations(),
		mssqlconnect.Registrations(),
		oracleconnect.Registrations(),
	)...)
	if err != nil {
		// The registrations are compiled into the binary and their own tests
		// build them; a conflict is a defect in this module, not an input.
		panic(fmt.Sprintf("builtinconnectors: the built-in connectors are invalid: %v", err))
	}
	return registry
})
