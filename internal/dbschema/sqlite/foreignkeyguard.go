package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"

	"ptah.run/internal/sqliteforeignkeys"
)

// guardName starts the names of the tables and triggers of a
// [foreignKeyGuard], and is the name of its log.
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
// a trigger of the database does it. After the statement it looks for child
// rows that still store such a key. A statement that touches no key costs one
// query on an empty table, whatever the size of the child tables.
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
// sqlite_schema can see them.
type foreignKeyGuard struct {
	// catalog is what the schema declared when the guard first needed it. It
	// is forgotten with any statement that can change the declaration.
	catalog *foreignKeyCatalog
	keys    []guardedKey
	// orphans holds the foreign keys whose parent rows the running statement
	// can replace.
	orphans []orphanCount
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
}

// name returns the name of the table that records the removed values of the
// key, or of one of its triggers.
func (k guardedKey) name(suffix string) string {
	return fmt.Sprintf("%s_%d%s", guardName, k.number, suffix)
}

// The events a guard records.
const (
	eventDelete = "'delete'"
	eventUpdate = "'update'"
)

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
	for _, reached := range g.catalog.writes(write) {
		if !reached.Deletes && (reached.Replaces || g.catalog.replacing[reached.Table]) {
			if err := g.beforeReplace(ctx, tx, reached.Table, statement); err != nil {
				return err
			}
		}
		if reached.Adds {
			continue
		}
		if err := g.install(ctx, tx, reached.Table); err != nil {
			return fmt.Errorf("sqlite: watch the keys of %s: %w", reached.Table, err)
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
		if reference.deletes {
			count, err := g.catalog.countReferencing(ctx, tx, reference)
			if err != nil {
				return fmt.Errorf("sqlite: look for rows that reference %s: %w", reference.parent, err)
			}
			held = append(held, violatingRows{child: reference.child, parent: reference.parent, count: count})
			continue
		}
		waits, err := reference.waitsForCommit(ctx, tx)
		if err != nil {
			return err
		}
		if waits {
			continue
		}
		count, err := g.catalog.countOrphans(ctx, tx, reference)
		if err != nil {
			return fmt.Errorf("sqlite: look for rows of %s without a parent: %w", reference.child, err)
		}
		g.orphans = append(g.orphans, orphanCount{reference: reference, count: count})
	}
	if described := describeRows(held, "reference"); len(described) > 0 {
		return fmt.Errorf(
			"sqlite: REPLACE can delete a row that other rows reference: %s; "+
				"PRAGMA foreign_keys = off in the same transaction turns foreign keys off for every statement of it, "+
				"so no ON DELETE action runs: use ON CONFLICT DO UPDATE instead of REPLACE, "+
				"or run the statement in a transaction without the pragma\nSQL: %s",
			strings.Join(described, ", "), statement)
	}
	return nil
}

// waitsForCommit reports that SQLite asks for the parent of a row when the
// transaction commits, where [foreignKeySession.verify] asks too.
func (k foreignKey) waitsForCommit(ctx context.Context, tx *sql.Tx) (bool, error) {
	if k.deferred {
		return true, nil
	}
	var all bool
	if err := tx.QueryRowContext(ctx, "PRAGMA defer_foreign_keys").Scan(&all); err != nil {
		return false, fmt.Errorf("sqlite: read defer_foreign_keys setting: %w", err)
	}
	return all, nil
}

// install puts triggers on table for each of its keys that a foreign key
// references, unless they are there.
func (g *foreignKeyGuard) install(ctx context.Context, tx *sql.Tx, table string) error {
	identity := sqliteNames.TableIdentityKey(table)
	if slices.ContainsFunc(g.keys, func(key guardedKey) bool { return sqliteNames.TableIdentityKey(key.table) == identity }) {
		return nil
	}
	first := len(g.keys)
	for _, reference := range g.catalog.referencing(table) {
		index := slices.IndexFunc(g.keys[first:], func(key guardedKey) bool {
			return slices.EqualFunc(key.columns, reference.to, func(a, b string) bool {
				return sqliteNames.TableIdentityKey(a) == sqliteNames.TableIdentityKey(b)
			})
		})
		if index < 0 {
			index = len(g.keys) - first
			g.keys = append(g.keys, guardedKey{table: reference.parent, number: len(g.keys) + 1, columns: reference.to})
		}
		g.keys[first+index].references = append(g.keys[first+index].references, reference)
	}
	var statements []string
	if first == 0 && len(g.keys) > 0 {
		statements = append(statements, "CREATE TABLE "+g.catalog.table(guardName)+" (number INTEGER)")
	}
	for _, key := range g.keys[first:] {
		statements = append(statements, g.definition(key)...)
	}
	return executeEach(ctx, tx, statements)
}

// definition returns the statements that create the table and the triggers of
// key.
func (g *foreignKeyGuard) definition(key guardedKey) []string {
	columns := func(row string) string {
		return each(len(key.columns), ", ", func(index int) string { return row + quoted(key.columns[index]) })
	}
	named := each(len(key.columns), ", ", func(index int) string {
		return fmt.Sprintf("%s AS k%d", quoted(key.columns[index]), index)
	})
	// A trigger cannot rely on a unique key to log a number once: the conflict
	// clause of the statement that fires it replaces the one written here.
	logged := fmt.Sprintf("INSERT INTO %[1]s SELECT %[2]d WHERE EXISTS (SELECT 1 FROM %[3]s) AND NOT EXISTS (SELECT 1 FROM %[1]s WHERE number = %[2]d); ",
		quoted(guardName), key.number, quoted(key.name("")))
	trigger := func(suffix, event, recorded string) string {
		return "CREATE TRIGGER " + g.catalog.table(key.name(suffix)) + " " + event + " BEGIN " +
			"INSERT INTO " + quoted(key.name("")) + " " + recorded + "; " + logged + "END"
	}
	table := quoted(key.table)
	changed := each(len(key.columns), " OR ", func(index int) string {
		return "OLD." + quoted(key.columns[index]) + " IS NOT NEW." + quoted(key.columns[index])
	})
	return []string{
		// The copied columns keep the type of the key, which decides how a
		// foreign key compares.
		"CREATE TABLE " + g.catalog.table(key.name("")) + " AS SELECT '' AS event, " + named +
			" FROM " + g.catalog.table(key.table) + " WHERE 0",
		trigger("_delete", "AFTER DELETE ON "+table, "VALUES ("+eventDelete+", "+columns("OLD.")+")"),
		trigger("_update", "AFTER UPDATE ON "+table+" WHEN "+changed, "VALUES ("+eventUpdate+", "+columns("OLD.")+")"),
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

// heldKeys returns the rows that still store a key the statement removed or
// changed, and forgets the recorded keys.
func (g *foreignKeyGuard) heldKeys(ctx context.Context, tx *sql.Tx) ([]violatingRows, error) {
	if len(g.keys) == 0 {
		return nil, nil
	}
	numbers, err := queryStrings(ctx, tx, "SELECT number FROM "+g.catalog.table(guardName))
	if err != nil {
		return nil, fmt.Errorf("sqlite: read the removed keys: %w", err)
	}
	if len(numbers) == 0 {
		return nil, nil
	}
	var held []violatingRows
	clearing := []string{"DELETE FROM " + g.catalog.table(guardName)}
	for _, key := range g.keys {
		if !slices.Contains(numbers, fmt.Sprint(key.number)) {
			continue
		}
		for _, reference := range key.references {
			waits, err := reference.waitsForCommit(ctx, tx)
			if err != nil {
				return nil, err
			}
			refused := "r.acts"
			if !waits {
				refused += " OR NOT " + g.catalog.parentExists(reference)
			}
			row := violatingRows{child: reference.child, parent: reference.parent}
			if err := tx.QueryRowContext(ctx, g.countHeld(key, reference, refused)).Scan(&row.count); err != nil {
				return nil, fmt.Errorf("sqlite: look for rows of %s with a removed key: %w", reference.child, err)
			}
			held = append(held, row)
		}
		clearing = append(clearing, "DELETE FROM "+g.catalog.table(key.name("")))
	}
	if err := executeEach(ctx, tx, clearing); err != nil {
		return nil, fmt.Errorf("sqlite: forget the removed keys: %w", err)
	}
	return held, nil
}

// countHeld counts the rows of the child that store a recorded value of key and
// for which the condition refused holds. Its column acts reports that the
// action of the foreign key would have run at once, which leaves no such row.
// NO ACTION leaves the row, and refuses it without a parent, unless the foreign
// key waits for the commit.
//
// The first comparison lets SQLite use an index on the child column, and the
// second is the exact one; see [foreignKey.matches].
func (g *foreignKeyGuard) countHeld(key guardedKey, reference foreignKey, refused string) string {
	columns := each(len(key.columns), ", ", func(index int) string { return fmt.Sprintf("k%d", index) })
	recorded := func(index int) string {
		return fmt.Sprintf("r.k%d COLLATE %s", index, quoted(reference.collations[index]))
	}
	indexed := each(len(key.columns), " AND ", func(index int) string { return recorded(index) + " = c." + quoted(reference.from[index]) })
	return fmt.Sprintf(`SELECT count(*) FROM (
			SELECT %[1]s, max(event = %[2]s AND %[3]t OR event = %[4]s AND %[5]t) AS acts FROM %[6]s GROUP BY %[1]s
		) AS r CROSS JOIN %[7]s AS c ON %[8]s AND %[9]s
		WHERE %[10]s`,
		columns, eventDelete, reference.deletes, eventUpdate, reference.updates, g.catalog.table(key.name("")),
		g.catalog.table(reference.child), indexed, reference.matches(recorded), refused)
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
	statements := []string{"DROP TABLE " + g.catalog.table(guardName)}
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
	if table, ok := sqliteforeignkeys.ReadDropTable(statement); ok {
		return refuseReferencedDrop(ctx, tx, schema, table, statement)
	}
	if table, ok := sqliteforeignkeys.ReadTableRename(statement); ok {
		return refuseLegacyRename(ctx, tx, schema, table, statement)
	}
	return nil
}

// refuseReferencedDrop refuses a DROP TABLE of a table whose rows other tables
// reference. SQLite deletes the rows of the table first when it enforces
// foreign keys, with the actions of the foreign keys, and no trigger sees it.
func refuseReferencedDrop(ctx context.Context, tx *sql.Tx, schema, table, statement string) error {
	declared, err := readForeignKeyCatalog(ctx, tx, schema)
	if err != nil {
		return err
	}
	var left []violatingRows
	for _, reference := range declared.referencing(table) {
		if sqliteNames.TableIdentityKey(reference.child) == sqliteNames.TableIdentityKey(table) {
			continue
		}
		waits, err := reference.waitsForCommit(ctx, tx)
		if err != nil {
			return err
		}
		if waits && !reference.deletes {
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
func refuseLegacyRename(ctx context.Context, tx *sql.Tx, schema, table, statement string) error {
	var legacy bool
	if err := tx.QueryRowContext(ctx, renameSettingStatement).Scan(&legacy); err != nil {
		return fmt.Errorf("sqlite: read legacy_alter_table setting: %w", err)
	}
	if !legacy {
		return nil
	}
	declared, err := readForeignKeyCatalog(ctx, tx, schema)
	if err != nil {
		return err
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
