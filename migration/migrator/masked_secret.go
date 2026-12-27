package migrator

import (
	"fmt"

	"ptah.run/internal/chsecret"
)

// refuseMaskedSecrets refuses a run in direction whose files create or change an
// object with the text a ClickHouse server shows in place of a secret, before the
// first file of the run starts. The server would take the text for the password,
// and the object would exist and fail later, where nothing says why. A file holds
// it when somebody copied a definition out of the server.
func (m *Migrator) refuseMaskedSecrets(migrations []*Migration, direction MigrationDirection) error {
	for _, migration := range migrations {
		body := migrationSQLForDirection(migration, direction)
		if body == "" {
			continue
		}
		if err := chsecret.RefuseMasked(m.conn.Info().Dialect, splitSQLStatementsForConnection(m.conn, body)); err != nil {
			return fmt.Errorf("%s: %w", migrationSourceName(migration, direction), err)
		}
	}
	return nil
}
