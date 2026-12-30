// Package testdb manages disposable databases shared by the test commands.
package testdb

import (
	"context"
	"errors"
	"fmt"

	"ptah.run/dbschema"
	"ptah.run/internal/devclean"
	"ptah.run/internal/devlock"
	"ptah.run/internal/devreference"
)

// Claim returns the case context and the cleanup to defer with the run's
// result. A project baseline must stay under its realm lock through cleanup.
func Claim(ctx context.Context, dbURL string) (context.Context, func(*error), error) {
	conn, err := dbschema.ConnectToDatabase(ctx, dbURL)
	if err != nil {
		return nil, nil, fmt.Errorf("connect to test database: %w", err)
	}
	var lock *devlock.Lock
	settle := func(err error) error { return err }
	if devreference.IsReference(dbURL) {
		lock, err = devlock.Acquire(ctx, conn, 0)
		if err != nil {
			return nil, nil, errors.Join(err, conn.Close())
		}
		ctx, settle = lock.Guard(ctx)
	}
	finish := func(err error) error { return errors.Join(settle(err), lock.Release(), conn.Close()) }
	baseline, err := devclean.Claim(ctx, conn)
	if err != nil {
		return nil, nil, finish(err)
	}
	return ctx, func(result *error) {
		var resetErr error
		if devlock.MayClean(ctx) {
			cleanup, release := devclean.CleanupContext(ctx, devclean.CleanupGrace)
			defer release()
			if err := devclean.Reset(cleanup, conn, baseline); err != nil {
				resetErr = fmt.Errorf("reset the dev database after the tests: %w", err)
			}
		}
		if err := finish(resetErr); err != nil {
			*result = errors.Join(*result, err)
		}
	}, nil
}

// NeedsIsolation reports whether cases could see another case's changes.
// A single case can use the empty database reserved by Claim. This keeps
// self.dev_url equal to the selected URL and avoids creating another database.
func NeedsIsolation(caseCount int) bool {
	return caseCount > 1
}
