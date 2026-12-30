// Package testdb manages disposable databases shared by the test commands.
package testdb

import (
	"context"
	"fmt"
	"io"

	"ptah.run/dbschema"
	"ptah.run/internal/devclean"
)

// Claim refuses a nonempty database and returns the cleanup to defer.
// Report cleanup failures separately so they do not obscure a failed case.
func Claim(ctx context.Context, dbURL string) (func(diag io.Writer), error) {
	conn, err := dbschema.ConnectToDatabase(ctx, dbURL)
	if err != nil {
		return nil, fmt.Errorf("connect to test database: %w", err)
	}
	baseline, err := devclean.Claim(ctx, conn)
	if err != nil {
		dbschema.CloseAndWarn(conn)
		return nil, err
	}
	return func(diag io.Writer) {
		defer dbschema.CloseAndWarn(conn)
		// A canceled run still hands the dev database back empty; see
		// [devclean.CleanupContext].
		cleanupCtx, release := devclean.CleanupContext(ctx, devclean.CleanupGrace)
		defer release()
		if err := devclean.Reset(cleanupCtx, conn, baseline); err != nil {
			_, _ = fmt.Fprintf(diag, "warning: reset the dev database after the tests: %v\n", err)
		}
	}, nil
}

// NeedsIsolation reports whether cases could see another case's changes.
// A single case can use the empty database reserved by Claim. This keeps
// self.dev_url equal to the selected URL and avoids creating another database.
func NeedsIsolation(caseCount int) bool {
	return caseCount > 1
}
