package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/migratorext"
)

// historySchema keeps the migrator's tables in the schema that holds them.
//
// The default search_path is "$user", public, and "$user" names a schema
// only once it exists. A migration that creates the schema named after the
// connecting role, CREATE SCHEMA postgres for the role postgres, moves
// current_schema() there for every later session. Unqualified, the revision
// table the first run wrote in public then reads as a new, empty table in
// postgres: measured on PostgreSQL 16, the second up created
// postgres.schema_migrations, read version 0 and ran every migration again
// into the new schema.
//
// So where "$user" gave current_schema() and that schema holds no table of the
// name, the table stays in the first schema of the path that holds one. A
// schema the path names explicitly keeps the table where CREATE TABLE puts
// it: a URL whose search_path is tenant1, public starts a new history in
// tenant1 beside the one in public.
type historySchema struct{}

// Locate implements [migratorext.HistorySchema].
func (historySchema) Locate(ctx context.Context, q migratorext.Queryer, tables ...string) (string, error) {
	var current sql.NullString
	var role, setting string
	if err := q.QueryRowContext(ctx,
		"SELECT current_schema(), current_user, current_setting('search_path')",
	).Scan(&current, &role, &setting); err != nil {
		return "", fmt.Errorf("failed to read the schema of the migration history: %w", err)
	}
	if !current.Valid || !reachedThroughUser(setting, role, current.String) {
		return current.String, nil
	}
	for _, table := range tables {
		holding, held, err := holdingSchema(ctx, q, table)
		if err != nil || held {
			return holding, err
		}
	}
	return current.String, nil
}

// holdingSchema is the first schema of the session's path that holds table,
// and whether one does.
func holdingSchema(ctx context.Context, q migratorext.Queryer, table string) (string, bool, error) {
	var holding sql.NullString
	err := q.QueryRowContext(ctx, sqlutil.Rebind(platform.Postgres, `
SELECT path.name
FROM unnest(current_schemas(false)) WITH ORDINALITY AS path(name, position)
WHERE EXISTS (
    SELECT 1
    FROM pg_catalog.pg_class c
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = path.name AND c.relname = ? AND c.relkind IN ('r', 'p')
)
ORDER BY path.position
LIMIT 1`), table).Scan(&holding)
	switch {
	case err == sql.ErrNoRows:
		return "", false, nil
	case err != nil:
		return "", false, fmt.Errorf("failed to find the schema of the migration history: %w", err)
	}
	return holding.String, true, nil
}

// reachedThroughUser reports whether current, the session's current schema,
// is the one the "$user" entry of setting, a search_path value, names for
// role: the first entry of setting that names current is "$user". Entries
// before it name schemas that do not exist, since current_schema() is the
// first that does.
func reachedThroughUser(setting, role, current string) bool {
	for _, entry := range searchPathEntries(setting) {
		name := searchPathName(entry)
		isUser := name == "$user"
		if isUser {
			name = role
		}
		if name == current {
			return isUser
		}
	}
	return false
}

// searchPathEntries splits setting, a search_path value, at the commas
// outside double quotes, and trims the space around each entry.
func searchPathEntries(setting string) []string {
	var entries []string
	quoted, start := false, 0
	for position, char := range setting {
		switch {
		case char == '"':
			quoted = !quoted
		case char == ',' && !quoted:
			entries = append(entries, strings.TrimSpace(setting[start:position]))
			start = position + 1
		}
	}
	return append(entries, strings.TrimSpace(setting[start:]))
}

// searchPathName is the schema name entry, an element of a search_path
// value, spells: a quoted entry without its quotes, a doubled quote read as
// one, and an unquoted entry folded to lower case, as PostgreSQL reads it.
func searchPathName(entry string) string {
	if len(entry) >= 2 && entry[0] == '"' && entry[len(entry)-1] == '"' {
		return strings.ReplaceAll(entry[1:len(entry)-1], `""`, `"`)
	}
	return strings.ToLower(entry)
}
