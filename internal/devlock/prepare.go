package devlock

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"sync"
	"time"

	"ptah.run/core/sqlutil"
	"ptah.run/dbschema"
	"ptah.run/internal/devclean"
	"ptah.run/internal/devdocker"
	"ptah.run/internal/devreference"
)

// A project baseline owns the whole database. Verify the unscoped session
// reaches the locked realm before inspecting or writing any schema.
func (l *Lock) prepare(ctx context.Context, scoped *dbschema.DatabaseConnection) error {
	reference := scoped.Info().URL
	raw, baseline, err := devreference.Lookup(reference)
	if err != nil {
		return err
	}
	u, err := url.Parse(raw)
	if err != nil {
		return errors.New("invalid dev database URL")
	}
	query := u.Query()
	query.Del("search_path")
	u.RawQuery = query.Encode()
	guarded, settle := l.Guard(ctx)
	conn, err := dbschema.ConnectToServer(guarded, u.String())
	if err != nil {
		return settle(err)
	}
	same, err := SameRealm(guarded, scoped, conn)
	if err != nil || !same {
		if err == nil {
			err = errors.New("dev baseline connection selects another database")
		}
		return settle(errors.Join(err, conn.Close()))
	}
	original, err := devclean.Claim(guarded, conn)
	if err != nil {
		return settle(errors.Join(err, conn.Close()))
	}
	l.restorePrepared = sync.OnceValue(func() error {
		return errors.Join(l.restore(ctx, conn, original), conn.Close())
	})
	if err := settle(applyPrepared(guarded, conn, baseline, original)); err != nil {
		return err
	}
	forget := devdocker.BeginStartingPoint(reference)
	restore := l.restorePrepared
	l.restorePrepared = func() error { forget(); return restore() }
	return nil
}

// Cancellation of a command must not skip cleanup. Loss of the lock must.
func (l *Lock) restore(ctx context.Context, conn *dbschema.DatabaseConnection, original devclean.Baseline) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	guarded, settle := l.Guard(cleanup)
	if !MayClean(guarded) {
		return settle(nil)
	}
	return settle(devclean.Reset(guarded, conn, original))
}

func applyPrepared(ctx context.Context, conn *dbschema.DatabaseConnection, baseline string, state devclean.Baseline) error {
	guard, err := devclean.NewBaselineGuardFor(ctx, conn)
	if err != nil {
		return err
	}
	guard = guard.WithSchemaStateReturned(state.ReturnsSchemaState()).WithDatabaseRoles(state.DatabaseRoles).WithPublications(state.Publications).WithSurvivors(state.Survivors)
	statements := sqlutil.SplitStatementsWithoutCommentsForDialect(baseline, conn.Info().Dialect)
	for i, statement := range statements {
		if err := guard.ValidateStatement(statement); err != nil {
			return fmt.Errorf("dev baseline statement %d: %w", i+1, err)
		}
	}
	for i, statement := range statements {
		if _, err := conn.ExecContext(ctx, guard.RewriteStatement(statement)); err != nil {
			return fmt.Errorf("dev baseline statement %d: %w", i+1, err)
		}
	}
	return nil
}
