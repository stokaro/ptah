// Package searchednames says in which schema a PostgreSQL-family session finds a
// name that is written without one, and where two databases disagree about it.
//
// A server prints a name in a default, a CHECK or a view body without its schema
// where the search path finds it. A plan runs that text on another database,
// where the same path can find another object of that name first.
package searchednames

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"ptah.run/internal/pgidentlist"
	"ptah.run/internal/schemaselection"
)

// Names is the search path of a session and the first schema on it that holds
// each name.
type Names struct {
	path    []string
	first   map[object]string
	created []string
}

// object is a name and what it names: relations, functions and types have names
// of their own.
type object struct {
	kind, name string
}

// PathOf reads the search path that the session of q searches. That is not
// always the one its URL asks for: a pooling proxy can refuse the parameter or
// drop it. A schema the path lists and the database does not hold is kept, since
// a replay or a plan can create it. The entry $user is the schema of the
// session's user, and is left out where there is none.
func PathOf(ctx context.Context, q schemaselection.RowsQuerier) ([]string, error) {
	setting, user, err := setPath(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("read the session's search_path: %w", err)
	}
	listed, ok := pgidentlist.Split(setting, ',')
	if !ok {
		return nil, fmt.Errorf("the session's search_path %q is not a list of schema names", setting)
	}
	if !slices.Contains(listed, userEntry) {
		return listed, nil
	}
	held, err := schemaselection.Selection{}.ResolveSearchPath(ctx, q)
	if err != nil {
		return nil, err
	}
	path := make([]string, 0, len(listed))
	for _, schema := range listed {
		if schema != userEntry {
			path = append(path, schema)
		} else if slices.Contains(held, user) {
			path = append(path, user)
		}
	}
	return path, nil
}

// userEntry stands for the schema named as the session's user.
const userEntry = "$user"

// setPath reads the search_path setting of the session of q and its user.
func setPath(ctx context.Context, q schemaselection.RowsQuerier) (setting, user string, err error) {
	rows, err := q.QueryContext(ctx, "SELECT current_setting('search_path'), current_user::text")
	if err != nil {
		return "", "", err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		if err := rows.Scan(&setting, &user); err != nil {
			return "", "", err
		}
	}
	return setting, user, rows.Err()
}

// On reads what a session with the search path path finds in the database of q.
func On(ctx context.Context, q schemaselection.RowsQuerier, path []string) (*Names, error) {
	names := &Names{path: slices.Clone(path), first: make(map[object]string)}
	// One schema hides nothing, and PostgreSQL searches pg_catalog on every path.
	if len(path) < 2 {
		return names, nil
	}
	places, args := make([]string, len(path)), make([]any, len(path))
	for i, schema := range path {
		places[i], args[i] = "$"+strconv.Itoa(i+1), schema
	}
	// #nosec G202 -- places holds parameter numbers alone.
	rows, err := q.QueryContext(ctx, namesQuery+"WHERE found.schema IN ("+strings.Join(places, ", ")+")", args...)
	if err != nil {
		return nil, fmt.Errorf("read the names on the search path: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var found object
		var schema string
		if err := rows.Scan(&found.kind, &found.name, &schema); err != nil {
			return nil, fmt.Errorf("read the names on the search path: %w", err)
		}
		if held, ok := names.first[found]; !ok || slices.Index(path, schema) < slices.Index(path, held) {
			names.first[found] = schema
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the names on the search path: %w", err)
	}
	return names, nil
}

// namesQuery lists what a definition can name. The row type of a table and the
// array of a type have no name of their own.
const namesQuery = `SELECT found.kind, found.name, found.schema FROM (
	SELECT 'relation' AS kind, c.relname::text AS name, n.nspname::text AS schema
	FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
	WHERE c.relkind IN ('r', 'p', 'f', 'v', 'm', 'S')
	UNION ALL
	SELECT 'function', p.proname::text, n.nspname::text
	FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
	UNION ALL
	SELECT 'type', t.typname::text, n.nspname::text
	FROM pg_catalog.pg_type t JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace
	WHERE t.typtype IN ('b', 'd', 'e', 'r') AND t.typelem = 0
) found
`

// CreatedIn returns n as the names of a source whose plan creates on the target
// every object the source holds in schemas and the target lacks.
func (n *Names) CreatedIn(schemas []string) *Names {
	source := *n
	source.created = slices.Clone(schemas)
	return &source
}

// Path is the search path the names were found on.
func (n *Names) Path() []string { return slices.Clone(n.path) }

// Conflict is a name that two databases find in two schemas along one path.
type Conflict struct {
	// Kind is relation, function or type.
	Kind string
	// Name is the name without a schema.
	Name string
	// Source and Target are the schemas the two find it in.
	Source, Target string
}

// Conflict returns the first name, by kind and name, that n, the source of a
// plan, and target find in two schemas. A name that one of them does not find
// is none: the target gets it with the plan, or the statement fails. Neither is
// one that the plan creates before the other on the path, since the target then
// finds what the source does; see [Names.CreatedIn].
func (n *Names) Conflict(target *Names) (Conflict, bool) {
	var conflicts []Conflict
	for found, schema := range n.first {
		other, ok := target.first[found]
		created := slices.Contains(n.created, schema) && slices.Index(n.path, schema) < slices.Index(n.path, other)
		if ok && other != schema && !created {
			conflicts = append(conflicts, Conflict{Kind: found.kind, Name: found.name, Source: schema, Target: other})
		}
	}
	if len(conflicts) == 0 {
		return Conflict{}, false
	}
	return slices.MinFunc(conflicts, func(a, b Conflict) int { return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Name, b.Name)) }), true
}
