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
	// formatted is the --format document of the plan, once it was printed for
	// the prompt or the dry run.
	formatted string
	publish   func(workErr, verdict error) error
}

func (p *atlasApplyProgress) observe(ctx context.Context) context.Context {
	return dispatchwitness.With(ctx, func() { p.dispatched = true })
}

// Render the success template before any writes. Prompts and dry runs
// display a preview immediately. An approved run waits for the lock verdict.
func (p *atlasApplyProgress) prepareOutput(w io.Writer, opts atlasSchemaApplyOptions, report atlasreport.SchemaApply, mode migrator.MigrationTxMode, conn *dbschema.DatabaseConnection) error {
	rendered, err := renderAtlasApplyDocument(opts.format, report)
	if err != nil {
		return err
	}
	p.formatted = rendered
	if opts.dryRun || !opts.autoApprove {
		_, err = io.WriteString(w, rendered)
		return err
	}
	p.publish = func(workErr, verdict error) error {
		if verdict == nil {
			_, err := io.WriteString(w, rendered)
			return err
		}
		applied, failed := p.positions(workErr, mode, conn, len(report.Changes.Applied))
		return atlasreport.WriteSchemaApply(w, opts.format, report.Failed(applied, failed, verdict))
	}
	return nil
}

// finish records how the run ended, and returns the line that ends its output.
// A dry run and a canceled one print nothing more.
func (p *atlasApplyProgress) finish(opts atlasSchemaApplyOptions, outcome atlasschema.ApplyOutcome, err error) (string, error) {
	if err != nil || outcome != atlasschema.ApplyOutcomeApplied {
		return "", err
	}
	p.completed = true
	if opts.formatOutput {
		return "", nil
	}
	return "Schema apply completed successfully.", nil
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
