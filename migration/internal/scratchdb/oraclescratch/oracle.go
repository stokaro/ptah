// Package oraclescratch isolates each test by reserving an empty Oracle
// account, then removing test objects before handing the account back.
package oraclescratch

import (
	"context"
	"errors"
	"fmt"

	"ptah.run/core/platform"
	"ptah.run/dbschema"
	"ptah.run/internal/devclean"
	"ptah.run/internal/devlock"
)

// Dialect names the engine that isolates a case by account.
const Dialect = platform.Oracle

// Isolate holds the lock across the case, including its cleanup steps.
func Isolate(ctx context.Context, baseURL string) (string, func() error, error) {
	conn, err := dbschema.ConnectToDatabase(ctx, baseURL)
	if err != nil {
		return "", nil, err
	}
	guarded, release, err := devlock.ClaimAccount(ctx, conn)
	if err != nil || release == nil {
		conn.Close()
		if err == nil {
			err = fmt.Errorf("Oracle scratch account has no exclusive lock")
		}
		return "", nil, err
	}
	baseline, err := devclean.Claim(guarded, conn)
	if err != nil {
		defer conn.Close()
		return "", nil, errors.Join(err, release())
	}
	return baseURL, func() error {
		defer conn.Close()
		cleanup, cancel := devclean.CleanupContext(guarded, devclean.CleanupGrace)
		defer cancel()
		return errors.Join(devclean.Reset(cleanup, conn, baseline), release())
	}, nil
}
