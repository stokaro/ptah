package migrator

import (
	"context"

	"ptah.run/internal/chworkloaddrop"
)

// refuseWorkloadDropsThatOrphan refuses a ClickHouse run in direction whose
// DROP WORKLOAD or DROP RESOURCE would remove an entity another workload on
// the server still names, before the first file of the run starts.
//
// The server refuses that drop itself, but only when the statement runs, and
// ClickHouse runs DDL outside a transaction: the files before it, and the
// statements before it in its own file, would stay applied. The run is
// walked statement by statement over the entities the server holds, so a
// parent dropped after each of its descendants passes, whether the
// descendants go in its own file or an earlier one.
// A statement that changes an entity in a form the check cannot read refuses
// a run that drops one. An account that may not read the server's entities
// leaves the drops unchecked against them, and the run warns that it does.
func (m *Migrator) refuseWorkloadDropsThatOrphan(
	ctx context.Context,
	migrations []*Migration,
	direction MigrationDirection,
) error {
	sources := make([]chworkloaddrop.Source, 0, len(migrations))
	for _, migration := range migrations {
		body := migrationSQLForDirection(migration, direction)
		if body == "" {
			continue
		}
		sources = append(sources, chworkloaddrop.Source{
			Name:       migrationSourceName(migration, direction),
			Statements: splitSQLStatementsForConnection(m.conn, body),
		})
	}
	warning, err := chworkloaddrop.CheckSources(ctx, m.conn, sources)
	if warning != "" {
		m.logger.Warn(warning)
	}
	return err
}
