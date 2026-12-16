// Package sqlserverscratch removes disposable SQL Server test databases.
package sqlserverscratch

import (
	"context"
	"fmt"
	"regexp"

	"ptah.run/core/platform"
	"ptah.run/dbschema"
)

// Dialect is the dialect this removal serves.
const Dialect = platform.SQLServer

var scratchName = regexp.MustCompile(`^ptah_scratch_[0-9a-f]{16}$`)

// Drop ends leftover sessions and removes only a generated test database.
func Drop(ctx context.Context, conn *dbschema.DatabaseConnection, name string) error {
	if !scratchName.MatchString(name) {
		return fmt.Errorf("refuse to drop SQL Server database %q without a generated test name", name)
	}
	statement := "ALTER DATABASE " + name + " SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE " + name
	_, err := conn.ExecContext(ctx, statement)
	return err
}
