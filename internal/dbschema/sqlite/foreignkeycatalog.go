package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/dbreset"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/sqliteforeignkeys"
)

// sqliteNames compares names the way SQLite does, without regard to the case
// of ASCII letters.
var sqliteNames = identifier.ForDialect(platform.SQLite)

// foreignKey is one foreign key of a table.
type foreignKey struct {
	child  string
	index  int
	parent string
	// from holds the referencing columns of child, and to the columns of
	// parent they reference, in the same order. to is empty where SQLite finds
	// no key to compare with: the parent is missing, or has no unique key over
	// those columns.
	from, to []string
	// named holds the columns of parent that the declaration names, also where
	// to is empty.
	named []string
	// collations holds the collation of each column of to.
	collations []string
	// deletes and updates report an ON DELETE and an ON UPDATE action that
	// runs, or refuses, as soon as the parent row goes or changes its key.
	// NO ACTION does neither: it asks at the end of the statement whether the
	// child row has a parent.
	deletes, updates bool
	// restricts reports ON DELETE RESTRICT, an action that only refuses.
	restricts bool
	// deferred reports a key that is DEFERRABLE INITIALLY DEFERRED, or any key
	// under PRAGMA defer_foreign_keys. Without an action it asks for the parent
	// when the transaction commits.
	deferred bool
	// mismatched reports a key that names columns which are no key of the
	// parent. SQLite refuses to compare it, and every write to the child.
	mismatched bool
}

// foreignKeyCatalog is what a schema declares about foreign keys.
type foreignKeyCatalog struct {
	schema string
	keys   []foreignKey
	// unique holds the keys of each referenced table that a foreign key can
	// reference.
	unique map[string][][]keyColumn
	// conflicting holds the columns of each referenced table on which two rows
	// can conflict, and [anyColumn] where an index does not name them.
	conflicting map[string][]string
	// triggers holds the triggers of a table or a view.
	triggers map[string][]sqliteforeignkeys.Trigger
	// replacing holds the tables with a key that is declared ON CONFLICT
	// REPLACE.
	replacing map[string]bool
	// temporary holds the temporary tables and views without a trigger. A
	// statement that names no schema means them first.
	temporary map[string]bool
}

// anyColumn stands for columns that are not known by name.
const anyColumn = ""

// keyColumn is a column of a unique key, with the collation the key compares
// it by.
type keyColumn struct{ name, collation string }

// readForeignKeyCatalog reads the foreign keys of schema.
func readForeignKeyCatalog(ctx context.Context, q dbreset.Querier, schema string) (*foreignKeyCatalog, error) {
	read := &foreignKeyCatalog{
		schema: schema, unique: make(map[string][][]keyColumn), conflicting: make(map[string][]string),
		triggers: make(map[string][]sqliteforeignkeys.Trigger), replacing: make(map[string]bool), temporary: make(map[string]bool),
	}
	if err := read.readKeys(ctx, q); err != nil {
		return nil, fmt.Errorf("sqlite: list foreign keys: %w", err)
	}
	for index := range read.keys {
		if err := read.resolve(ctx, q, &read.keys[index]); err != nil {
			return nil, fmt.Errorf("sqlite: read the key that %s references: %w", read.keys[index].child, err)
		}
	}
	if err := read.readDefinitions(ctx, q); err != nil {
		return nil, fmt.Errorf("sqlite: read the definitions of tables and triggers: %w", err)
	}
	temporary, err := queryStrings(ctx, q, `SELECT name FROM temp.sqlite_schema AS t WHERE type IN ('table', 'view')
		AND NOT EXISTS (SELECT 1 FROM temp.sqlite_schema WHERE type = 'trigger' AND tbl_name = t.name COLLATE NOCASE)`)
	if err != nil {
		return nil, fmt.Errorf("sqlite: list temporary tables: %w", err)
	}
	for _, name := range temporary {
		read.temporary[sqliteNames.TableIdentityKey(name)] = true
	}
	return read, nil
}

// elsewhere reports whether a statement that names schema and table means a
// table outside the schema of the catalog, which no foreign key of it
// references: a temporary one, or one of an attached database.
func (f *foreignKeyCatalog) elsewhere(schema, table string) bool {
	switch sqliteNames.TableIdentityKey(schema) {
	case "", "temp":
		return f.temporary[sqliteNames.TableIdentityKey(table)]
	case sqliteNames.TableIdentityKey(f.schema):
		return false
	}
	return true
}

// readDefinitions reads what only the definitions of tables and triggers tell.
func (f *foreignKeyCatalog) readDefinitions(ctx context.Context, q dbreset.Querier) error {
	// #nosec G202 -- the schema is an identifier quoted by sqlident.
	rows, err := q.QueryContext(ctx, `SELECT type, tbl_name, sql FROM `+sqlident.Quote(platform.SQLite, f.schema)+`.sqlite_schema
			WHERE type = 'trigger' OR type = 'table' AND sql LIKE '%conflict%replace%'
		UNION ALL SELECT type, tbl_name, sql FROM temp.sqlite_schema WHERE type = 'trigger'`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var kind, table, definition string
		if err := rows.Scan(&kind, &table, &definition); err != nil {
			return err
		}
		identity := sqliteNames.TableIdentityKey(table)
		if kind == "table" {
			f.replacing[identity] = sqliteforeignkeys.ReplacesRows(definition)
			continue
		}
		f.triggers[identity] = append(f.triggers[identity], sqliteforeignkeys.ReadTrigger(definition))
	}
	return rows.Err()
}

// writes returns everything that a statement which does write can do to rows,
// through triggers too. A trigger takes over REPLACE from the statement that
// fires it, whatever its own statements say.
func (f *foreignKeyCatalog) writes(write sqliteforeignkeys.RowWrite) []sqliteforeignkeys.RowWrite {
	write.Table = sqliteNames.TableIdentityKey(write.Table)
	reached := []sqliteforeignkeys.RowWrite{write}
	for index := 0; index < len(reached); index++ {
		for _, trigger := range f.triggers[reached[index].Table] {
			if !trigger.FiredBy(reached[index]) {
				continue
			}
			for _, fired := range trigger.Writes {
				fired.Table = sqliteNames.TableIdentityKey(fired.Table)
				fired.Replaces = fired.Replaces || reached[index].Replaces && !fired.Deletes
				if !slices.ContainsFunc(reached, fired.Equal) {
					reached = append(reached, fired)
				}
			}
		}
	}
	return reached
}

// replaces reports whether write can delete a row of its table that conflicts
// with a new one. An UPDATE of columns that no unique key holds conflicts with
// no row.
func (f *foreignKeyCatalog) replaces(write sqliteforeignkeys.RowWrite) bool {
	if write.Deletes || !write.Replaces && !f.replacing[write.Table] {
		return false
	}
	conflicting := f.conflicting[write.Table]
	return write.Inserts || slices.Contains(conflicting, anyColumn) || changes(write, conflicting)
}

// mismatched returns a foreign key that SQLite cannot compare and has to for
// write.
func (f *foreignKeyCatalog) mismatched(write sqliteforeignkeys.RowWrite) (foreignKey, bool) {
	index := slices.IndexFunc(f.keys, func(key foreignKey) bool {
		parent := sqliteNames.TableIdentityKey(key.parent) == write.Table && !write.Adds() && changes(write, key.named)
		child := sqliteNames.TableIdentityKey(key.child) == write.Table && (write.Inserts || changes(write, key.from))
		return key.mismatched && (parent || child)
	})
	if index < 0 {
		return foreignKey{}, false
	}
	return f.keys[index], true
}

// changes reports whether write removes the values of columns or gives one of
// them another value. The names of the rowid stand for any column, because an
// INTEGER PRIMARY KEY is the rowid.
func changes(write sqliteforeignkeys.RowWrite, columns []string) bool {
	return write.Deletes || write.Replaces && write.Inserts || slices.ContainsFunc(write.Sets, func(set string) bool {
		identity := sqliteNames.TableIdentityKey(set)
		return slices.Contains([]string{"rowid", "oid", "_rowid_"}, identity) ||
			slices.ContainsFunc(columns, func(column string) bool { return sqliteNames.TableIdentityKey(column) == identity })
	})
}

func (f *foreignKeyCatalog) readKeys(ctx context.Context, q dbreset.Querier) error {
	// Under this pragma SQLite asks for every parent at the commit, and takes
	// RESTRICT for NO ACTION.
	waits, err := queryStrings(ctx, q, "PRAGMA defer_foreign_keys")
	if err != nil {
		return err
	}
	deferred := slices.Contains(waits, "1")
	// #nosec G202 -- the schema is an identifier quoted by sqlident.
	rows, err := q.QueryContext(ctx, `SELECT m.name, fk.id, fk."table", fk."from", coalesce(fk."to", ''),
			fk.on_delete <> 'NO ACTION' AND NOT (fk.on_delete = 'RESTRICT' AND ?),
			fk.on_update <> 'NO ACTION' AND NOT (fk.on_update = 'RESTRICT' AND ?),
			fk.on_delete = 'RESTRICT', m.sql
		FROM `+sqlident.Quote(platform.SQLite, f.schema)+`.sqlite_schema AS m
		JOIN pragma_foreign_key_list(m.name, ?) AS fk
		WHERE m.type = 'table'
		ORDER BY m.name, fk.id, fk.seq`, deferred, deferred, f.schema)
	if err != nil {
		return err
	}
	defer rows.Close()
	details := make(map[string]map[foreignKeySignature]foreignKeyDetail)
	for rows.Next() {
		var key foreignKey
		var from, to, definition string
		if err := rows.Scan(&key.child, &key.index, &key.parent, &from, &to,
			&key.deletes, &key.updates, &key.restricts, &definition); err != nil {
			return err
		}
		if _, known := details[key.child]; !known {
			details[key.child] = extractForeignKeyDetails(definition)
		}
		if last := len(f.keys) - 1; last < 0 || f.keys[last].child != key.child || f.keys[last].index != key.index {
			f.keys = append(f.keys, key)
		}
		current := &f.keys[len(f.keys)-1]
		current.from = append(current.from, from)
		if to != "" {
			current.to = append(current.to, to)
		}
	}
	for index, key := range f.keys {
		signature := foreignKeySignature{
			columns: strings.Join(key.from, ","), foreignTable: key.parent, foreignColumns: strings.Join(key.to, ","),
		}
		f.keys[index].deferred = deferred || details[key.child][signature.folded()].initially == "DEFERRED"
	}
	return rows.Err()
}

// resolve finds the key of its parent that key references. A foreign key that
// names no column of the parent references the primary key.
func (f *foreignKeyCatalog) resolve(ctx context.Context, q dbreset.Querier, key *foreignKey) error {
	parent := sqliteNames.TableIdentityKey(key.parent)
	primary, err := queryStrings(ctx, q, `SELECT name FROM pragma_table_xinfo(?, ?) WHERE pk > 0 ORDER BY pk`, key.parent, f.schema)
	if err != nil {
		return err
	}
	if _, known := f.unique[parent]; !known {
		if f.unique[parent], err = f.readUniqueKeys(ctx, q, key.parent, primary); err != nil {
			return err
		}
	}
	if len(key.to) == 0 {
		key.to = primary
	}
	key.named = key.to
	if len(key.to) == len(key.from) {
		key.collations = referencedCollations(f.unique[parent], key.to)
	}
	if len(key.collations) > 0 {
		return nil
	}
	key.to = nil
	columns, err := queryStrings(ctx, q, `SELECT name FROM pragma_table_xinfo(?, ?) LIMIT 1`, key.parent, f.schema)
	key.mismatched = len(columns) > 0
	return err
}

// readUniqueKeys reads the keys of table that a foreign key can reference. An
// index over an expression or over a part of the rows is none, but two rows can
// conflict on it.
func (f *foreignKeyCatalog) readUniqueKeys(ctx context.Context, q dbreset.Querier, table string, primary []string) ([][]keyColumn, error) {
	rows, err := q.QueryContext(ctx, `SELECT i.name, i.partial, x.name, x.coll
		FROM pragma_index_list(?, ?) AS i JOIN pragma_index_xinfo(i.name, ?) AS x
		WHERE i."unique" AND x."key" ORDER BY i.seq, x.seqno`, table, f.schema, f.schema)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var keys [][]keyColumn
	conflicting := slices.Clone(primary)
	last := ""
	for rows.Next() {
		var index, collation string
		var partial bool
		var column sql.NullString
		if err := rows.Scan(&index, &partial, &column, &collation); err != nil {
			return nil, err
		}
		if partial {
			// Its condition can name any column.
			conflicting = append(conflicting, anyColumn)
			continue
		}
		// An expression has no name, and no foreign key names it either.
		conflicting = append(conflicting, column.String)
		if len(keys) == 0 || index != last {
			keys = append(keys, nil)
			last = index
		}
		keys[len(keys)-1] = append(keys[len(keys)-1], keyColumn{name: column.String, collation: collation})
	}
	if len(primary) == 1 {
		// An INTEGER PRIMARY KEY is the rowid and has no index.
		keys = append(keys, []keyColumn{{name: primary[0], collation: "BINARY"}})
	}
	f.conflicting[sqliteNames.TableIdentityKey(table)] = conflicting
	return keys, rows.Err()
}

// referencedCollations returns the collations by which a unique key over
// exactly columns compares them, or nothing when no such key exists.
func referencedCollations(keys [][]keyColumn, columns []string) []string {
	for _, key := range keys {
		if len(key) != len(columns) {
			continue
		}
		collations := make([]string, 0, len(columns))
		for _, column := range columns {
			index := slices.IndexFunc(key, func(part keyColumn) bool {
				return sqliteNames.TableIdentityKey(part.name) == sqliteNames.TableIdentityKey(column)
			})
			if index >= 0 {
				collations = append(collations, key[index].collation)
			}
		}
		if len(collations) == len(columns) {
			return collations
		}
	}
	return nil
}

// referencing returns the foreign keys that reference table and have a key of
// it to compare with, those of table itself included.
func (f *foreignKeyCatalog) referencing(table string) []foreignKey {
	return slices.DeleteFunc(slices.Clone(f.keys), func(key foreignKey) bool {
		return len(key.to) == 0 || sqliteNames.TableIdentityKey(key.parent) != sqliteNames.TableIdentityKey(table)
	})
}

// table quotes name in the schema of the catalog.
func (f *foreignKeyCatalog) table(name string) string {
	return quoteQualifiedIdent(f.schema, name)
}

// quoted quotes one name.
func quoted(name string) string {
	return sqlident.Quote(platform.SQLite, name)
}

// each renders one piece of SQL per position up to count, and joins them.
func each(count int, separator string, render func(index int) string) string {
	rendered := make([]string, count)
	for index := range rendered {
		rendered[index] = render(index)
	}
	return strings.Join(rendered, separator)
}

// matches compares the row c of the child with the key columns of key on
// another row, which column renders. The unary plus takes the column's own type
// out of the comparison: SQLite compares a foreign key by the type of the
// parent column alone.
func (k foreignKey) matches(column func(index int) string) string {
	return each(len(k.to), " AND ", func(index int) string { return column(index) + " = +c." + quoted(k.from[index]) })
}

// parentExists is the condition that the row c of the child has a parent.
func (f *foreignKeyCatalog) parentExists(key foreignKey) string {
	return "EXISTS (SELECT 1 FROM " + f.table(key.parent) + " AS p WHERE " +
		key.matches(func(index int) string { return "p." + quoted(key.to[index]) }) + ")"
}

// countReferencing counts the rows of the child that have a parent by key.
func (f *foreignKeyCatalog) countReferencing(ctx context.Context, tx *sql.Tx, key foreignKey) (int, error) {
	return f.countChildren(ctx, tx, key, f.parentExists(key))
}

// countOrphans counts the rows of the child that store a key without a parent.
func (f *foreignKeyCatalog) countOrphans(ctx context.Context, tx *sql.Tx, key foreignKey) (int, error) {
	stored := each(len(key.from), " AND ", func(index int) string { return "c." + quoted(key.from[index]) + " IS NOT NULL" })
	return f.countChildren(ctx, tx, key, stored+" AND NOT "+f.parentExists(key))
}

func (f *foreignKeyCatalog) countChildren(ctx context.Context, tx *sql.Tx, key foreignKey, condition string) (int, error) {
	var count int
	err := tx.QueryRowContext(ctx, "SELECT count(*) FROM "+f.table(key.child)+" AS c WHERE "+condition).Scan(&count)
	return count, err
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
