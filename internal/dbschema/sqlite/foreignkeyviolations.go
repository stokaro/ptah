package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/dbreset"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/sqliteforeignkeys"
)

// foreignKeyViolations is what PRAGMA foreign_key_check finds in one schema.
// Two readings are compared to tell the rows a transaction left without their
// parent from the ones that had none before it.
type foreignKeyViolations struct {
	rows map[violatedKey]violatingRows
	// unchecked holds, by table, the error SQLite answers when a foreign key
	// of the table names columns that are no key of the referenced table.
	unchecked map[string]string
}

// violatedKey identifies a missing parent by what the referencing rows store.
// The rowid of such a row is no identity: a rebuild of its table can give it
// another one.
type violatedKey struct {
	child   string
	columns string
	// values is the stored key as SQL literals. It is empty for a WITHOUT
	// ROWID table, whose violations SQLite counts and does not locate.
	values string
}

type violatingRows struct {
	child, parent string
	count         int
}

// readForeignKeyViolations checks the foreign keys of schema: of the tables
// that reference parent, or of every table when parent is empty.
func readForeignKeyViolations(ctx context.Context, q dbreset.Querier, schema, parent string) (foreignKeyViolations, error) {
	found := foreignKeyViolations{rows: make(map[violatedKey]violatingRows), unchecked: make(map[string]string)}
	// #nosec G202 -- the schema is an identifier quoted by sqlident.
	children, err := queryStrings(ctx, q, `SELECT DISTINCT m.name
		FROM `+sqlident.Quote(platform.SQLite, schema)+`.sqlite_schema AS m
		JOIN pragma_foreign_key_list(m.name, ?) AS fk
		WHERE m.type = 'table' AND (? = '' OR fk."table" = ? COLLATE NOCASE)
		ORDER BY m.name`, schema, parent, parent)
	if err != nil {
		return foreignKeyViolations{}, fmt.Errorf("sqlite: list foreign keys: %w", err)
	}
	for _, child := range children {
		err := found.readTable(ctx, q, schema, child)
		switch {
		case err != nil && strings.Contains(err.Error(), "foreign key mismatch"):
			found.unchecked[sqliteNames.TableIdentityKey(child)] = err.Error()
		case err != nil:
			return foreignKeyViolations{}, fmt.Errorf("sqlite: check foreign keys of %s: %w", child, err)
		}
	}
	return found, nil
}

// sqliteNames compares names the way SQLite does, without regard to the case
// of ASCII letters.
var sqliteNames = identifier.ForDialect(platform.SQLite)

// violatedForeignKey is one foreign key of a table that rows violate.
type violatedForeignKey struct {
	index   int
	parent  string
	count   int
	located bool
}

func (v foreignKeyViolations) readTable(ctx context.Context, q dbreset.Querier, schema, child string) error {
	violated, err := readViolatedForeignKeys(ctx, q, schema, child)
	if err != nil {
		return err
	}
	for _, key := range violated {
		columns, err := queryStrings(ctx, q,
			`SELECT "from" FROM pragma_foreign_key_list(?, ?) WHERE id = ? ORDER BY seq`, child, schema, key.index)
		if err != nil {
			return err
		}
		identity := violatedKey{
			child:   sqliteNames.TableIdentityKey(child),
			columns: sqliteNames.TableIdentityKey(strings.Join(columns, "\x00")),
		}
		counts := map[string]int{"": key.count}
		if key.located {
			if counts, err = readViolatingValues(ctx, q, schema, child, key, columns); err != nil {
				return err
			}
		}
		for values, count := range counts {
			identity.values = values
			// Two foreign keys over the same columns count together.
			count += v.rows[identity].count
			v.rows[identity] = violatingRows{child: child, parent: key.parent, count: count}
		}
	}
	return nil
}

func readViolatedForeignKeys(ctx context.Context, q dbreset.Querier, schema, child string) ([]violatedForeignKey, error) {
	rows, err := q.QueryContext(ctx, `SELECT fkid, parent, count(*), count("rowid") > 0
		FROM pragma_foreign_key_check(?, ?) GROUP BY fkid, parent ORDER BY fkid`, child, schema)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var violated []violatedForeignKey
	for rows.Next() {
		var key violatedForeignKey
		if err := rows.Scan(&key.index, &key.parent, &key.count, &key.located); err != nil {
			return nil, err
		}
		violated = append(violated, key)
	}
	return violated, rows.Err()
}

// readViolatingValues counts the rows of child that violate key, by the values
// they store.
func readViolatingValues(
	ctx context.Context, q dbreset.Querier, schema, child string, key violatedForeignKey, columns []string,
) (map[string]int, error) {
	names, err := queryStrings(ctx, q, `SELECT name FROM pragma_table_xinfo(?, ?)`, child, schema)
	if err != nil {
		return nil, err
	}
	// A column can take one of the names SQLite gives the rowid.
	aliases := slices.DeleteFunc([]string{"rowid", "_rowid_", "oid"}, func(alias string) bool {
		return containsName(names, alias)
	})
	if len(aliases) == 0 {
		return map[string]int{"": key.count}, nil
	}
	stored := make([]string, 0, len(columns))
	for _, column := range columns {
		stored = append(stored, "quote(c."+sqlident.Quote(platform.SQLite, column)+")")
	}
	// #nosec G202 -- the names are identifiers quoted by sqlident, and the
	// alias is one of three constants.
	rows, err := q.QueryContext(ctx, `SELECT `+strings.Join(stored, ` || ', ' || `)+`, count(*)
		FROM pragma_foreign_key_check(?, ?) AS v
		JOIN `+quoteQualifiedIdent(schema, child)+` AS c ON c.`+aliases[0]+` = v."rowid"
		WHERE v.fkid = ? GROUP BY 1`, child, schema, key.index)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	counts := make(map[string]int)
	for rows.Next() {
		var values string
		var count int
		if err := rows.Scan(&values, &count); err != nil {
			return nil, err
		}
		counts[values] = count
	}
	return counts, rows.Err()
}

func queryStrings(ctx context.Context, q dbreset.Querier, query string, args ...any) ([]string, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var values []string
	for rows.Next() {
		var value string
		if err := rows.Scan(&value); err != nil {
			return nil, err
		}
		values = append(values, value)
	}
	return values, rows.Err()
}

// since describes the violations of v that before does not hold, one entry per
// referencing and referenced table with the number of rows, ordered by both.
func (v foreignKeyViolations) since(before foreignKeyViolations) []string {
	type pair struct{ child, parent string }
	counts := make(map[pair]int)
	for key, rows := range v.rows {
		if added := rows.count - before.rows[key].count; added > 0 {
			counts[pair{child: rows.child, parent: rows.parent}] += added
		}
	}
	pairs := slices.SortedFunc(maps.Keys(counts), func(a, b pair) int {
		return strings.Compare(a.child+"\x00"+a.parent, b.child+"\x00"+b.parent)
	})
	described := make([]string, 0, len(pairs))
	for _, key := range pairs {
		described = append(described, fmt.Sprintf("%d row(s) of %s violate the foreign key to %s", counts[key], key.child, key.parent))
	}
	for _, child := range slices.Sorted(maps.Keys(v.unchecked)) {
		if _, known := before.unchecked[child]; !known {
			described = append(described, v.unchecked[child])
		}
	}
	return described
}

// referencedWrite reports whether write can leave a row without its parent: it
// removes rows of a table that a foreign key references, or assigns a column of
// the referenced key, or changes a table with a trigger, which can do either
// elsewhere. parent is the table whose referencing rows to check, and empty for
// a trigger, which can reach any.
func referencedWrite(
	ctx context.Context, tx *sql.Tx, schema string, write sqliteforeignkeys.RowWrite,
) (parent string, watched bool, err error) {
	// #nosec G202 -- the schema is an identifier quoted by sqlident.
	from := sqlident.Quote(platform.SQLite, schema) + ".sqlite_schema"
	triggers, err := queryStrings(ctx, tx,
		`SELECT name FROM `+from+` WHERE type = 'trigger' AND tbl_name = ? COLLATE NOCASE
		UNION ALL SELECT name FROM temp.sqlite_schema WHERE type = 'trigger' AND tbl_name = ? COLLATE NOCASE`,
		write.Table, write.Table)
	if err != nil {
		return "", false, fmt.Errorf("sqlite: list triggers of %s: %w", write.Table, err)
	}
	if len(triggers) > 0 {
		return "", true, nil
	}
	if !write.Removes && len(write.Assigned) == 0 {
		return "", false, nil
	}
	// A key that names no column references the primary key, which a rowid name
	// can assign as well.
	referenced, err := queryStrings(ctx, tx,
		`SELECT DISTINCT fk."to" FROM `+from+` AS m JOIN pragma_foreign_key_list(m.name, ?) AS fk
		WHERE m.type = 'table' AND fk."table" = ? COLLATE NOCASE AND fk."to" IS NOT NULL
		UNION SELECT p.name FROM pragma_table_xinfo(?, ?) AS p WHERE p.pk > 0 AND EXISTS (
			SELECT 1 FROM `+from+` AS m JOIN pragma_foreign_key_list(m.name, ?) AS fk
			WHERE m.type = 'table' AND fk."table" = ? COLLATE NOCASE)`,
		schema, write.Table, write.Table, schema, schema, write.Table)
	if err != nil {
		return "", false, fmt.Errorf("sqlite: list foreign keys to %s: %w", write.Table, err)
	}
	if write.Removes || len(referenced) == 0 {
		return write.Table, len(referenced) > 0, nil
	}
	referenced = append(referenced, "rowid", "_rowid_", "oid")
	return write.Table, slices.ContainsFunc(write.Assigned, func(word string) bool { return containsName(referenced, word) }), nil
}
