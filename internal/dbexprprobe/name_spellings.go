package dbexprprobe

import (
	"context"
	"database/sql"
	"fmt"

	"ptah.run/core/schemaext"
)

// NameProbe is the name of a type or a function a declaration writes, whose
// spelling in the target session is needed before it can be compared with the
// catalog's.
type NameProbe struct {
	// Key identifies the name to the caller, which gets it back as the map key.
	Key string
	// Name is the name as SQL writes it, such as `a.mood` or `a.mood[]`,
	// without a type modifier.
	Name string
	// Function asks for a function. A type is asked for otherwise.
	Function bool
	// Object names the declaration in a warning. It is never sent to the server.
	Object string
}

// NameSpelling is how the session writes the name of the object a [NameProbe]
// names: without its schema where the search path finds that very object.
// Resolved is false where the session finds no such object, or refuses the
// name, and nothing about it may be compared then.
type NameSpelling struct {
	Text     string
	Resolved bool
}

// ProbeNames asks a PostgreSQL-family session's server how it writes the name
// of each object. The catalog reports the type a.mood as mood to a session
// whose search path finds it there and as a.mood to any other, so the two texts
// say nothing about whether a declared and a held name are one type. It returns
// nil where the session could not open its rolled-back transaction.
func ProbeNames(ctx context.Context, session schemaext.ProbeSession, dialect string, probes []NameProbe) (map[string]NameSpelling, error) {
	if session == nil {
		return nil, fmt.Errorf("resolve names: probe session is nil")
	}
	if len(probes) == 0 {
		return nil, nil
	}
	return resolveProbes(ctx, session, dialect, "resolve names", probes,
		func(probe NameProbe) (string, string) { return probe.Key, probe.Object }, resolveOneName)
}

// resolveOneName reads one name inside a savepoint of its own: a text the
// server cannot parse as a name is an error that would end the transaction for
// the probes after it.
func resolveOneName(ctx context.Context, tx *sql.Tx, _ string, _ int, probe NameProbe) (NameSpelling, error) {
	const savepoint = "ptah_name_probe"
	if _, err := tx.ExecContext(ctx, "SAVEPOINT "+savepoint); err != nil {
		return NameSpelling{}, fmt.Errorf("resolve names: savepoint: %w", err)
	}
	query := "SELECT to_regtype($1)::text"
	if probe.Function {
		query = "SELECT to_regproc($1)::text"
	}
	var spelled sql.NullString
	if err := tx.QueryRowContext(ctx, query, probe.Name).Scan(&spelled); err != nil {
		if _, rollbackErr := tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+savepoint); rollbackErr != nil {
			return NameSpelling{}, fmt.Errorf("resolve names: roll back to savepoint after %q: %w", probe.Name, rollbackErr)
		}
		return NameSpelling{}, nil
	}
	return NameSpelling{Text: spelled.String, Resolved: spelled.Valid}, nil
}
