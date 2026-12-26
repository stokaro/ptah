package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"

	"ptah.run/internal/sqliteforeignkeys"
)

// guardName starts the names of the tables and triggers of a [foreignKeyGuard].
const guardName = "_ptah_foreign_key_guard"

// foreignKeyGuard finds the rows that a statement leaves behind while SQLite
// does not enforce foreign keys.
//
// Outside the pragma pair the author of a migration expects them enforced: a
// parent row that goes, or changes its key, takes the rows that reference it
// along or is refused. With enforcement off the child rows keep the old key.
// Another parent row can take that key, in the same statement or in a later
// one, and then nothing in the database tells that the child rows moved to it:
//
//	UPDATE parent SET id = id - 1
//
// So the guard records the keys themselves. It puts triggers on the referenced
// tables, which write down each key a statement removes or changes, also where
// a trigger of the database does it. With the key they write down how many
// child rows an action of a foreign key would reach at that moment. SQLite runs
// the action there, ahead of the AFTER triggers of the table, and one of those
// can change or delete the same rows before the statement ends. A foreign key
// without an action asks for the parent at the end of the statement, and so
// does the guard. A statement that touches no referenced key costs nothing.
//
// The count comes first because SQLite runs the newest trigger of a table
// first. It documents no order, so a test holds it. Only a trigger that the
// connection created as a temporary one runs earlier.
//
// REPLACE deletes the rows a new one conflicts with, and SQLite runs no trigger
// for them; see [foreignKeyGuard.beforeReplace].
//
// The triggers can change the order in which an UPDATE visits the rows of a
// referenced table, which SQLite does not define either.
//
// Its tables and triggers live in the transaction and in the schema they
// guard: a libsql server refuses temporary ones. They are there only while
// statements that write rows run, and are dropped before any other statement
// and before the commit. A statement that writes rows and also reads
// sqlite_schema can see them. The guard itself only creates, drops and reads,
// so that changes() keeps the value the statement gave it.
type foreignKeyGuard struct {
	// catalog is what the schema declared when the guard first needed it. It
	// is forgotten with any statement that can change the declaration.
	catalog *foreignKeyCatalog
	keys    []guardedKey
	// orphans holds the foreign keys whose parent rows the running statement
	// can replace.
	orphans []orphanCount
	// deletesOnly reports that the running statement is a DELETE that fires no
	// trigger.
	deletesOnly bool
}

// orphanCount is how many rows of the child of a foreign key had no parent
// before a statement ran.
type orphanCount struct {
	reference foreignKey
	count     int
}

// guardedKey is one key of a table that foreign keys reference.
type guardedKey struct {
	table      string
	number     int
	columns    []string
	references []foreignKey
	// checked is the last recorded key that an earlier statement removed or
	// changed. The table numbers them in order.
	checked int64
}

// name returns the name of the table that records the removed values of the
// key, or of one of its triggers.
func (k guardedKey) name(suffix string) string {
	return fmt.Sprintf("%s_%d%s", guardName, k.number, suffix)
}

// before prepares for statement.
func (g *foreignKeyGuard) before(ctx context.Context, tx *sql.Tx, schema, statement string) error {
	write, ok := sqliteforeignkeys.ReadRowWrite(statement)
	if !ok {
		if err := g.remove(ctx, tx); err != nil {
			return err
		}
		return refuseTableChange(ctx, tx, schema, statement)
	}
	if g.catalog == nil {
		declared, err := readForeignKeyCatalog(ctx, tx, schema)
		if err != nil {
			return err
		}
		g.catalog = declared
	}
	reached := g.catalog.writes(write)
	g.deletesOnly = write.Deletes && len(reached) == 1
	for _, written := range reached {
		if other := g.catalog.elsewhere(written.Schema, written.Table); other != "" {
			if !g.catalog.hasSchema(other) {
				continue
			}
			if err := refuseElsewhere(ctx, tx, other, written, statement); err != nil {
				return err
			}
			continue
		}
		if key, ok := g.catalog.hidden(written); ok {
			return fmt.Errorf("sqlite: a temporary trigger of %s changes the rows of %s that reference it before Ptah can look at them: "+
				"drop the trigger first, or run the statement in a transaction without PRAGMA foreign_keys = off\nSQL: %s", key.parent, key.child, statement)
		}
		if key, ok := g.catalog.uncheckable(written); ok {
			return fmt.Errorf("sqlite: %s\nSQL: %s", key.problem(), statement)
		}
		if g.catalog.replaces(written) {
			if err := g.beforeReplace(ctx, tx, written.Table, statement); err != nil {
				return err
			}
		}
		if err := g.install(ctx, tx, written); err != nil {
			return fmt.Errorf("sqlite: watch the keys of %s: %w", written.Table, err)
		}
	}
	return nil
}

// beforeReplace prepares for a statement that can delete rows of table because
// they conflict with a new row.
//
// Nothing tells which rows those are. An ON DELETE action would run for them,
// so the statement is refused where such an action could have rows to act on.
// Without an action a child row only needs a parent at the end of the
// statement, so there the rows without one are counted before and after.
func (g *foreignKeyGuard) beforeReplace(ctx context.Context, tx *sql.Tx, table, statement string) error {
	var held []violatingRows
	for _, reference := range g.catalog.referencing(table) {
		switch {
		case reference.deletes:
			count, err := g.catalog.countReferencing(ctx, tx, reference)
			if err != nil {
				return fmt.Errorf("sqlite: look for rows that reference %s: %w", reference.parent, err)
			}
			held = append(held, violatingRows{child: reference.child, parent: reference.parent, count: count})
		case !reference.deferred:
			count, err := g.catalog.countOrphans(ctx, tx, reference)
			if err != nil {
				return fmt.Errorf("sqlite: look for rows of %s without a parent: %w", reference.child, err)
			}
			g.orphans = append(g.orphans, orphanCount{reference: reference, count: count})
		}
	}
	if described := describeRows(held, "reference"); len(described) > 0 {
		return fmt.Errorf(
			"sqlite: REPLACE can delete a row that other rows reference: %s; "+
				"it applies to what the triggers of the statement write too; PRAGMA foreign_keys = off in the same transaction turns foreign keys off for every statement of it, "+
				"so no ON DELETE action runs: use ON CONFLICT DO UPDATE instead of REPLACE, "+
				"or run the statement in a transaction without the pragma\nSQL: %s",
			strings.Join(described, ", "), statement)
	}
	return nil
}

// install puts triggers on the table of write for each of its keys that write
// can remove or change and a foreign key references, unless they are there.
func (g *foreignKeyGuard) install(ctx context.Context, tx *sql.Tx, write sqliteforeignkeys.RowWrite) error {
	if write.Adds() {
		return nil
	}
	first := len(g.keys)
	for _, reference := range g.catalog.referencing(write.Table) {
		watches := func(key guardedKey) bool {
			return sqliteNames.TableIdentityKey(key.table) == write.Table && slices.EqualFunc(key.columns, reference.to, func(a, b string) bool {
				return sqliteNames.TableIdentityKey(a) == sqliteNames.TableIdentityKey(b)
			})
		}
		if !g.catalog.changes(write, reference.to) || slices.ContainsFunc(g.keys[:first], watches) {
			continue
		}
		index := slices.IndexFunc(g.keys, watches)
		if index < 0 {
			index = len(g.keys)
			g.keys = append(g.keys, guardedKey{table: reference.parent, number: index + 1, columns: reference.to})
		}
		g.keys[index].references = append(g.keys[index].references, reference)
	}
	var statements []string
	for _, key := range g.keys[first:] {
		statements = append(statements, g.definition(key)...)
	}
	return executeEach(ctx, tx, statements)
}

// definition returns the statements that create the table and the triggers of
// key. The table has a column kN per column of the key, and a column hN per
// foreign key that counts the rows its action would have reached.
func (g *foreignKeyGuard) definition(key guardedKey) []string {
	columns := each(len(key.columns), ", ", func(index int) string {
		return fmt.Sprintf("%s AS k%d", quoted(key.columns[index]), index)
	}) + each(len(key.references), "", func(index int) string { return fmt.Sprintf(", 0 AS h%d", index) })
	recorded := func(acts func(reference foreignKey) bool) string {
		return each(len(key.columns), ", ", func(index int) string { return "OLD." + quoted(key.columns[index]) }) +
			each(len(key.references), "", func(index int) string {
				reference := key.references[index]
				if !acts(reference) {
					return ", 0"
				}
				// The action compares this way. It converts a text key to the
				// type of the child column, unlike the search for a parent.
				return ", (SELECT count(*) FROM " + quoted(reference.child) + " AS c WHERE " +
					each(len(reference.to), " AND ", func(index int) string {
						return "OLD." + quoted(reference.to[index]) + " = c." + quoted(reference.from[index])
					}) + ")"
			})
	}
	trigger := func(suffix, event, values string) string {
		return "CREATE TRIGGER " + g.catalog.table(key.name(suffix)) + " " + event +
			" BEGIN INSERT INTO " + quoted(key.name("")) + " VALUES (" + values + "); END"
	}
	table := quoted(key.table)
	changed := each(len(key.columns), " OR ", func(index int) string {
		return "OLD." + quoted(key.columns[index]) + " IS NOT NEW." + quoted(key.columns[index])
	})
	return []string{
		// The copied columns keep the type of the key, which decides how a
		// foreign key compares.
		"CREATE TABLE " + g.catalog.table(key.name("")) + " AS SELECT " + columns + " FROM " + g.catalog.table(key.table) + " WHERE 0",
		trigger("_delete", "AFTER DELETE ON "+table, recorded(func(reference foreignKey) bool { return reference.deletes })),
		trigger("_update", "AFTER UPDATE ON "+table+" WHEN "+changed, recorded(func(reference foreignKey) bool { return reference.updates })),
	}
}

// after refuses the statement that just ran when it left child rows behind.
func (g *foreignKeyGuard) after(ctx context.Context, tx *sql.Tx, statement string) error {
	left, err := g.newOrphans(ctx, tx)
	if err != nil {
		return err
	}
	held, err := g.heldKeys(ctx, tx)
	if err != nil {
		return err
	}
	if described := describeRows(append(left, held...), "reference"); len(described) > 0 {
		return fmt.Errorf(
			"sqlite: the statement removes or changes a key that other rows still hold: %s; "+
				"PRAGMA foreign_keys = off in the same transaction turns foreign keys off for every statement of it, "+
				"so no ON DELETE or ON UPDATE action runs: run the statement in a transaction without the pragma\nSQL: %s",
			strings.Join(described, ", "), statement)
	}
	return nil
}

// newOrphans returns the rows that lost their parent to a replaced one.
func (g *foreignKeyGuard) newOrphans(ctx context.Context, tx *sql.Tx) ([]violatingRows, error) {
	var left []violatingRows
	for _, before := range g.orphans {
		count, err := g.catalog.countOrphans(ctx, tx, before.reference)
		if err != nil {
			return nil, fmt.Errorf("sqlite: look for rows of %s without a parent: %w", before.reference.child, err)
		}
		left = append(left, violatingRows{child: before.reference.child, parent: before.reference.parent, count: count - before.count})
	}
	g.orphans = nil
	return left, nil
}

// heldKeys returns the rows that a key held which the statement removed or
// changed, where SQLite would have run an action or refused the statement.
func (g *foreignKeyGuard) heldKeys(ctx context.Context, tx *sql.Tx) ([]violatingRows, error) {
	var held []violatingRows
	for number := range g.keys {
		key := &g.keys[number]
		var last int64
		err := tx.QueryRowContext(ctx, "SELECT coalesce(max(rowid), 0) FROM "+g.catalog.table(key.name(""))).Scan(&last)
		if err != nil {
			return nil, fmt.Errorf("sqlite: read the removed keys of %s: %w", key.table, err)
		}
		if last == key.checked {
			continue
		}
		for index, reference := range key.references {
			row := violatingRows{child: reference.child, parent: reference.parent}
			if err := tx.QueryRowContext(ctx, g.countHeld(*key, index), key.checked).Scan(&row.count); err != nil {
				return nil, fmt.Errorf("sqlite: look for rows of %s with a removed key: %w", reference.child, err)
			}
			held = append(held, row)
		}
		key.checked = last
	}
	return held, nil
}

// countHeld counts the rows of the child of one foreign key of key: the ones
// its action would have reached, or else the ones that store a removed value
// without a parent at the end of the statement. A foreign key that waits for
// the commit leaves the second kind to [foreignKeySession.verify].
//
// A DELETE of a table that references itself can delete the child row after the
// parent row. Where nothing but the DELETE writes, the rows it leaves tell the
// outcome, except that RESTRICT refuses at once.
func (g *foreignKeyGuard) countHeld(key guardedKey, index int) string {
	reference := key.references[index]
	recorded := " FROM " + g.catalog.table(key.name("")) + " WHERE rowid > ?1"
	reached := fmt.Sprintf("SELECT CAST(total(h%d) AS INTEGER)", index) + recorded
	columns := each(len(key.columns), ", ", func(index int) string { return fmt.Sprintf("k%d", index) })
	left := "SELECT count(*) FROM (SELECT DISTINCT " + columns + recorded + ") AS r CROSS JOIN " + g.catalog.table(reference.child) + " AS c ON " +
		each(len(key.columns), " AND ", func(index int) string {
			return fmt.Sprintf("r.k%d COLLATE %s = c.%s", index, quoted(reference.collations[index]), quoted(reference.from[index]))
		}) + " WHERE NOT " + g.catalog.parentExists(reference)
	waits := reference.deferred && !reference.deletes
	switch {
	case g.deletesOnly && !reference.restricts && !waits && sqliteNames.TableIdentityKey(reference.child) == sqliteNames.TableIdentityKey(key.table):
		return left
	case reference.deferred:
		return reached
	}
	return "SELECT coalesce(nullif((" + reached + "), 0), (" + left + "))"
}

// remove drops what the guard created and forgets the declaration it read.
func (g *foreignKeyGuard) remove(ctx context.Context, tx *sql.Tx) error {
	if err := g.drop(ctx, tx); err != nil {
		return err
	}
	*g = foreignKeyGuard{}
	return nil
}

func (g *foreignKeyGuard) drop(ctx context.Context, tx *sql.Tx) error {
	if len(g.keys) == 0 {
		return nil
	}
	var statements []string
	for _, key := range g.keys {
		statements = append(statements,
			"DROP TRIGGER "+g.catalog.table(key.name("_delete")),
			"DROP TRIGGER "+g.catalog.table(key.name("_update")),
			"DROP TABLE "+g.catalog.table(key.name("")),
		)
	}
	g.keys = nil
	if err := executeEach(ctx, tx, statements); err != nil {
		return fmt.Errorf("sqlite: stop watching the referenced keys: %w", err)
	}
	return nil
}

// refuseTableChange refuses a statement that drops or renames a table in a way
// that needs foreign keys enforced.
func refuseTableChange(ctx context.Context, tx *sql.Tx, schema, statement string) error {
	dropped, table, ok := sqliteforeignkeys.ReadDropTable(statement)
	refuse := refuseReferencedDrop
	if !ok {
		dropped, table, ok = sqliteforeignkeys.ReadTableRename(statement)
		refuse = refuseLegacyRename
	}
	if !ok {
		return nil
	}
	declared, err := readForeignKeyCatalog(ctx, tx, schema)
	if err != nil {
		return err
	}
	if other := declared.elsewhere(dropped, table); other != "" {
		if !declared.hasSchema(other) {
			return nil
		}
		if declared, err = readForeignKeyCatalog(ctx, tx, other); err != nil {
			return err
		}
	}
	return refuse(ctx, tx, declared, table, statement)
}

// refuseElsewhere refuses a statement that changes a table of another schema
// than the guarded one, a temporary table for example, in a way that a foreign
// key has to see. Nothing would run its action or check it.
func refuseElsewhere(ctx context.Context, tx *sql.Tx, schema string, write sqliteforeignkeys.RowWrite, statement string) error {
	declared, err := readForeignKeyCatalog(ctx, tx, schema)
	if err != nil {
		return err
	}
	index := slices.IndexFunc(declared.keys, func(key foreignKey) bool {
		parent := sqliteNames.TableIdentityKey(key.parent) == write.Table &&
			(declared.changes(write, key.named) || declared.replaces(write))
		child := sqliteNames.TableIdentityKey(key.child) == write.Table && !write.Deletes &&
			(write.Inserts || declared.changes(write, key.from))
		return parent || child
	})
	if index < 0 {
		return nil
	}
	return fmt.Errorf(
		"sqlite: the statement changes %s, and the foreign key of %s that references %s is not checked: "+
			"PRAGMA foreign_keys = off in the same transaction turns foreign keys off for every statement of it, "+
			"and Ptah checks the tables of one schema: run the statement in a transaction without the pragma\nSQL: %s",
		declared.table(write.Table), declared.keys[index].child, declared.keys[index].parent, statement)
}

// refuseReferencedDrop refuses a DROP TABLE of a table whose rows other tables
// reference. SQLite deletes the rows of the table first when it enforces
// foreign keys, with the actions of the foreign keys, and no trigger sees it.
func refuseReferencedDrop(ctx context.Context, tx *sql.Tx, declared *foreignKeyCatalog, table, statement string) error {
	var left []violatingRows
	for _, reference := range declared.referencing(table) {
		if sqliteNames.TableIdentityKey(reference.child) == sqliteNames.TableIdentityKey(table) {
			continue
		}
		if reference.deferred && !reference.deletes {
			continue
		}
		count, err := declared.countReferencing(ctx, tx, reference)
		if err != nil {
			return fmt.Errorf("sqlite: look for rows that reference %s: %w", table, err)
		}
		left = append(left, violatingRows{child: reference.child, parent: reference.parent, count: count})
	}
	if described := describeRows(left, "reference"); len(described) > 0 {
		return fmt.Errorf(
			"sqlite: the statement drops a table that other rows reference: %s; "+
				"to rebuild the table, put the whole rebuild between PRAGMA foreign_keys = off and PRAGMA foreign_keys = on; "+
				"to remove it, delete those rows or their foreign key first\nSQL: %s",
			strings.Join(described, ", "), statement)
	}
	return nil
}

// refuseLegacyRename refuses to rename a referenced table while
// legacy_alter_table is on. SQLite then writes the new name into the foreign
// keys only when it enforces them, and here they would keep the old one.
func refuseLegacyRename(ctx context.Context, tx *sql.Tx, declared *foreignKeyCatalog, table, statement string) error {
	var legacy bool
	if err := tx.QueryRowContext(ctx, renameSettingStatement).Scan(&legacy); err != nil {
		return fmt.Errorf("sqlite: read legacy_alter_table setting: %w", err)
	}
	if !legacy {
		return nil
	}
	for _, key := range declared.keys {
		if sqliteNames.TableIdentityKey(key.parent) == sqliteNames.TableIdentityKey(table) {
			return fmt.Errorf(
				"sqlite: the statement renames a table while PRAGMA legacy_alter_table is on, "+
					"and the foreign key of %s would keep the old name: "+
					"to rebuild the table, put the whole rebuild between PRAGMA foreign_keys = off and PRAGMA foreign_keys = on; "+
					"to rename it, run the statement without PRAGMA legacy_alter_table = on\nSQL: %s",
				key.child, statement)
		}
	}
	return nil
}

func executeEach(ctx context.Context, tx *sql.Tx, statements []string) error {
	for _, statement := range statements {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return err
		}
	}
	return nil
}
