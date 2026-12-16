package profiling

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"ptah.run/dbschema"
)

// ObserverSession owns a database connection and a session held for a case.
type ObserverSession struct {
	connection *dbschema.DatabaseConnection
	*sql.Conn
}

// ConnectObserver holds one session for the duration of a profiled case.
func ConnectObserver(ctx context.Context, url string) (*ObserverSession, error) {
	connection, err := dbschema.ConnectToDatabase(ctx, url)
	if err != nil {
		return nil, fmt.Errorf("connect the profile observer: %w", err)
	}
	session, err := connection.Conn(ctx)
	if err != nil {
		return nil, errors.Join(err, connection.Close())
	}
	return &ObserverSession{connection: connection, Conn: session}, nil
}

// Close releases both parts of the observer session. Subsequent calls do nothing.
func (s *ObserverSession) Close() error {
	if s.Conn == nil {
		return nil
	}
	err := errors.Join(s.Conn.Close(), s.connection.Close())
	s.Conn, s.connection = nil, nil
	return err
}

// ReadRows maps an observer query to a catalog snapshot.
func ReadRows[T any](ctx context.Context, session *ObserverSession, query string, scan func(*sql.Rows) (T, error)) ([]T, error) {
	rows, err := session.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var result []T
	for rows.Next() {
		row, err := scan(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, row)
	}
	return result, rows.Err()
}

// NoRewrites marks a collector with no rewrite event recorder.
type NoRewrites struct{}

// InstallRewriteRecorder reports that rewrite event recording is unsupported.
func (NoRewrites) InstallRewriteRecorder(context.Context) error { return ErrUnsupported }

// RewriteMark reports that this collector cannot take a rewrite mark.
func (NoRewrites) RewriteMark(context.Context) (int64, error) { return 0, ErrUnsupported }

// RewritesSince reports that this collector has no rewrite event log.
func (NoRewrites) RewritesSince(context.Context, int64) (Rewrites, error) {
	return Rewrites{}, ErrUnsupported
}

// RelationEvidence describes the storage quantities a relation catalog provides.
// Collectors that omit this interface supply both quantities.
type RelationEvidence interface {
	// RelationSizes reports whether the catalog supplies measured sizes.
	RelationSizes() bool
	// RelationStorage reports whether the catalog can identify storage replacement.
	RelationStorage() bool
}
