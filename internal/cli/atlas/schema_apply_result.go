package atlas

import (
	"context"
	"errors"
	"io"

	"ptah.run/core/ptaherr"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasreport"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/dispatchwitness"
	"ptah.run/internal/sqliterebuild"
	"ptah.run/migration/migrator"
)

// Only the target execution can advance the applied prefix. A failed
// rehearsal may name a dev database statement at exactly the same position.
type atlasApplyProgress struct {
	dispatched bool
	completed  bool
}

func (p *atlasApplyProgress) observe(ctx context.Context) context.Context {
	return dispatchwitness.With(ctx, func() { p.dispatched = true })
}

// Validate the success template before any writes. Delay publication until
// the result is known so a policy refusal cannot claim that SQL ran.
func (p *atlasApplyProgress) finish(w io.Writer, format string, report atlasreport.SchemaApply, success string, mode migrator.MigrationTxMode, conn *dbschema.DatabaseConnection, runErr *error) {
	var writeErr error
	if *runErr == nil {
		_, writeErr = io.WriteString(w, success)
	} else {
		applied, failed := p.positions(*runErr, mode, conn, len(report.Changes.Applied))
		writeErr = atlasreport.WriteSchemaApply(w, format, report.Failed(applied, failed, *runErr))
	}
	if writeErr != nil {
		*runErr = errors.Join(*runErr, writeErr)
	}
}

func (p *atlasApplyProgress) positions(err error, mode migrator.MigrationTxMode, conn *dbschema.DatabaseConnection, total int) (applied, failed int) {
	if p.completed {
		return total, 0
	}
	result := atlasschema.NewApplyReport(atlasschema.ApplyEvidence{Dispatched: p.dispatched, Err: err})
	if result.Failure == nil || result.Failure.Statement < 1 || result.Failure.Statement > total {
		return 0, 0
	}
	failed = result.Failure.Statement
	if (mode == migrator.MigrationTxModeNone || !sqliterebuild.OpensTransaction(conn)) &&
		!errors.Is(err, ptaherr.ErrOutcomeUnknown) {
		return failed - 1, failed
	}
	return 0, failed
}
