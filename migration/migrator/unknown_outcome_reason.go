package migrator

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"ptah.run/core/sqlutil"
	"ptah.run/dbschema"
	"ptah.run/internal/revisiontext"
	"ptah.run/internal/sensitivesql"
	"ptah.run/internal/servercode"
)

// recordUnknownOutcomeReason writes over the in-flight mark of a row why the
// outcome of its statement or unit is unknown, so that the row does not blame
// an interruption for what the provider or the server said. The row stays a
// row of unknown outcome. A failure that carries no reason, such as a lost
// connection or a canceled run, keeps the mark. The reason does not show the
// values of a statement the body of direction marks as sensitive.
func (m *Migrator) recordUnknownOutcomeReason(
	ctx context.Context, migration *Migration, failure error, direction MigrationDirection,
) error {
	reason := unknownOutcomeReason(ctx, failure, m.marksOf(migration, direction))
	if reason == "" {
		return nil
	}
	recordCtx, cancelRecord := durableRevisionWriteContext(ctx)
	defer cancelRecord()
	handled, err := m.editProviderRevision(recordCtx, m.conn, migration, func(record *dbschema.HistoryRecord) error {
		if record.Error == unknownStatementOutcomeError {
			record.Error = reason
		}
		return nil
	})
	if handled || err != nil {
		return err
	}
	revision, err := m.getMigrationRevision(recordCtx, migration)
	if err != nil {
		return fmt.Errorf("failed to read the row of migration %d: %w", m.versionText(migration.Version), err)
	}
	if revision == nil || revision.Error != unknownStatementOutcomeError {
		return nil
	}
	dialect := m.connectionDialect()
	query := sqlutil.Rebind(dialect, revisionUpdateSQL(dialect, m.qualifiedMigrationsTable(), "error = ?"))
	return executeSQLOn(recordCtx, m.conn, query, recordedText(reason), m.migrationRevisionVersionArg(migration))
}

// unknownOutcomeReason is the recorded reason of an unknown outcome: the
// provider's for a unit, the server's error for a statement it answered, and
// empty where nobody gave one. What a server answers to a run that was canceled
// is the cancellation, which is no reason.
//
// marks hides values in what the provider or the server said alone. The words in
// front of it are Ptah's, a later run knows the row by them, and a value can be
// one of these words.
func unknownOutcomeReason(ctx context.Context, failure error, marks sensitivesql.Marks) string {
	if unit, ok := errors.AsType[*dbschema.UnitExecutionError](failure); ok {
		reason := strings.TrimSpace(unit.Reason)
		if reason == "" {
			return ""
		}
		return providerUnknownOutcomePrefix + marks.Text(revisiontext.ValidUTF8(reason))
	}
	if ctx.Err() != nil || errors.Is(failure, context.Canceled) || errors.Is(failure, context.DeadlineExceeded) {
		return ""
	}
	if state, number := servercode.Read(failure); state == "" && number == 0 {
		return ""
	}
	return serverUnknownOutcomePrefix + marks.Text(atlasFailureError(failure))
}
