package migrator

import (
	"context"
	"fmt"

	"ptah.run/internal/ddltx"
)

// refuseUnsetCollectionValues refuses a run in direction that reads a secret,
// such as a value of a ClickHouse named collection, from an environment variable
// that is not set, before the first file of the run starts.
//
// The statement would be refused when it runs. On an engine without a
// transaction around DDL, the files before it, and the statements before it in
// its own file, would stay applied. A dry run refuses nothing.
func (m *Migrator) refuseUnsetCollectionValues(ctx context.Context, migrations []*Migration, direction MigrationDirection) error {
	checker, ok := m.conn.Writer().(interface {
		CheckStatement(ctx context.Context, statement string) error
	})
	if !ok || ddltx.ClassOf(m.connectionDialect()) != ddltx.NoTransaction {
		return nil
	}
	for _, migration := range migrations {
		body := migrationSQLForDirection(migration, direction)
		if body == "" {
			continue
		}
		for _, statement := range splitSQLStatementsForConnection(m.conn, body) {
			if err := checker.CheckStatement(ctx, statement); err != nil {
				return fmt.Errorf("%s: %w", migrationSourceName(migration, direction), err)
			}
		}
	}
	return nil
}
