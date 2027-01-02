package dbcli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"ptah.run/dbschema"
	"ptah.run/engine"
	"ptah.run/internal/driftgate"
	"ptah.run/internal/storedschema"
	"ptah.run/migration/migrator"
)

// DriftBaselineRequest is what a command knows about the expected schema of a
// drift check before the check runs.
type DriftBaselineRequest struct {
	// StoredSchemas is the file of stored schemas the migration directory was
	// published with, or nil.
	StoredSchemas []byte
	// ShadowURL is the shadow database of the run, or empty.
	ShadowURL string
	// ShadowGiven reports that the run names ShadowURL itself, rather than the
	// project. The history is then replayed there, whatever is stored.
	ShadowGiven bool
	// Missing words the refusal of a run without a shadow database. reason
	// says why no stored schema stands in for it.
	Missing func(reason string) error
	Runtime *engine.Runtime
	History driftgate.HistoryReader
	// Conn is the target, and Schemas are the schemas the check names.
	Conn        *dbschema.DatabaseConnection
	Schemas     []string
	Diagnostics io.Writer
}

// DriftBaseline is where a drift check takes the expected schema from: Stored,
// or a replay on ShadowURL where Stored is nil.
type DriftBaseline struct {
	Stored    *storedschema.Stored
	ShadowURL string
}

// ResolveDriftBaseline uses the stored schema of the target's applied history
// where the migration directory has one, and the shadow database otherwise,
// which it provisions for a docker:// URL. The release function is always safe
// to call. Call it before the migration lock is taken, so the lock is not held
// while a container starts.
func ResolveDriftBaseline(ctx context.Context, request DriftBaselineRequest) (DriftBaseline, func(), error) {
	release := func() {}
	if !request.ShadowGiven || strings.TrimSpace(request.ShadowURL) == "" {
		stored, err := request.stored(ctx)
		mismatch, mismatched := errors.AsType[*storedschema.MismatchError](err)
		_, unreplayable := errors.AsType[*migrator.UnreplayableHistoryError](err)
		switch {
		case err == nil:
			return DriftBaseline{Stored: stored}, release, nil
		case unreplayable:
			// The check reads the history again and reports it. It opens no
			// shadow database for that.
			return DriftBaseline{ShadowURL: request.ShadowURL}, release, nil
		case !mismatched:
			return DriftBaseline{}, release, err
		case strings.TrimSpace(request.ShadowURL) == "":
			return DriftBaseline{}, release, request.Missing(mismatch.Reason)
		case request.StoredSchemas != nil:
			_, _ = fmt.Fprintf(request.Diagnostics, "Note: %s, so the applied history is replayed on the shadow database.\n", mismatch.Reason)
		}
	}
	shadowURL, release, err := ResolveShadowDB(ctx, request.ShadowURL)
	return DriftBaseline{ShadowURL: shadowURL}, release, err
}

func (r DriftBaselineRequest) stored(ctx context.Context) (*storedschema.Stored, error) {
	// A read of the history creates no revision table.
	restore := SuppressSchemaWrites(r.Conn)
	defer restore()
	return driftgate.FindStored(ctx, r.StoredSchemas, r.Runtime, r.History, r.Conn, r.Schemas)
}
