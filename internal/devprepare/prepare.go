// Package devprepare prepares an existing empty dev database for one run.
package devprepare

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"time"

	"ptah.run/core/sqlutil"
	"ptah.run/dbschema"
	"ptah.run/internal/devclean"
)

// Prepare claims the whole database before running any SQL. The ordinary
// dev reset then keeps the declared starting point between uses.
func Prepare(ctx context.Context, raw, baseline string) (func(), error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, errors.New("invalid dev database URL")
	}
	query := u.Query()
	query.Del("search_path")
	u.RawQuery = query.Encode()
	conn, err := dbschema.ConnectToServer(ctx, u.String())
	if err != nil {
		return nil, err
	}
	original, err := devclean.Claim(ctx, conn)
	if err != nil {
		return nil, errors.Join(err, conn.Close())
	}
	release := func() error {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		return errors.Join(devclean.Reset(cleanup, conn, original), conn.Close())
	}
	if err := apply(ctx, conn, baseline, original); err != nil {
		return nil, errors.Join(err, release())
	}
	return func() {
		if err := release(); err != nil {
			slog.Warn("failed to restore the empty dev database", "error", err)
		}
	}, nil
}

func apply(ctx context.Context, conn *dbschema.DatabaseConnection, baseline string, state devclean.Baseline) error {
	guard, err := devclean.NewBaselineGuardFor(ctx, conn)
	if err != nil {
		return err
	}
	guard = guard.WithSchemaStateReturned(state.ReturnsSchemaState()).WithDatabaseRoles(state.DatabaseRoles).WithPublications(state.Publications).WithSurvivors(state.Survivors)
	statements := sqlutil.SplitStatementsForDialect(conn.Info().Dialect, baseline)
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
