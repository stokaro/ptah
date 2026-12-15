// Package mssqlprepare resolves, before the shared comparison, the collation
// a SQL Server column takes when its declaration names none: the default
// collation of the database the read connected to. Only the read knows that
// default, and it differs from one database to the next, so the SQL Server
// owner resolves it and the comparison reads the resolved name only.
package mssqlprepare

import (
	"context"
	"fmt"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemapreparation"
)

// Service resolves inherited collations. The zero value is usable and safe
// for concurrent calls; no live server is consulted.
type Service struct{}

// PrepareTables returns independent captures with
// [schemapreparation.Table.InheritedCollations] set, for every declared
// column that inherits its collation and is not computed, to the database
// collation the request carries ([schemapreparation.Request.DatabaseCollation]).
// The comparison compares it only with a column that holds a collation, so a
// column of a type without one is unaffected. A request without a database
// collation, as from a read of no live database, resolves nothing, and the
// comparison then compares only declared collations. A computed column takes
// the collation of its expression, so it is left unresolved. Only SQL Server
// is accepted; cancellation returns no result.
func (Service) PrepareTables(ctx context.Context, request schemapreparation.Request) (schemapreparation.Result, error) {
	if ctx == nil {
		return schemapreparation.Result{}, fmt.Errorf("%w: preparation requires a context", schemapreparation.ErrInvalid)
	}
	if err := ctx.Err(); err != nil {
		return schemapreparation.Result{}, err
	}
	if platform.NormalizeDialect(request.Target) != platform.SQLServer {
		return schemapreparation.Result{}, fmt.Errorf("%w: SQL Server preparation target %q", ptaherr.ErrUnsupportedDialect, request.Target)
	}
	request = request.Clone()
	collation := strings.TrimSpace(request.DatabaseCollation)
	if collation != "" {
		dialect, _ := platform.Lookup(platform.SQLServer)
		for i := range request.Tables {
			table := &request.Tables[i]
			for _, field := range table.Desired.Fields {
				if field.GeneratedExpression != "" || (field.Collate != "" && !strings.EqualFold(field.Collate, dialect.Columns.CollationNames.DatabaseDefault)) {
					continue
				}
				if table.InheritedCollations == nil {
					table.InheritedCollations = make(map[string]string)
				}
				table.InheritedCollations[field.Name] = collation
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return schemapreparation.Result{}, err
	}
	return schemapreparation.Result{Complete: true, Tables: request.Tables}, nil
}
