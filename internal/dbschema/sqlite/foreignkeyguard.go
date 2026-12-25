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
// Its tables and triggers live in the transaction and in the schema they
// guard: a libsql server refuses temporary ones. They are there only while
// statements that write rows run, and are dropped before any other statement
// and before the commit.
type foreignKeyGuard struct {
	// catalog is what the schema declared when the guard first needed it. It
	// is forgotten with any statement that can change the declaration.
	catalog *foreignKeyCatalog
	keys    []guardedKey
	// replacing reports that the triggers also record the rows REPLACE
	// deletes, for which SQLite runs no delete trigger.
	replacing bool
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

// The events a guard records. A key recorded as replaced is one that a new row
// conflicted with. REPLACE often puts the same key back, and then its child
// rows have their parent.
const (
	eventDelete  = "'delete'"
	eventUpdate  = "'update'"
	eventReplace = "'replace'"
)

// before prepares for statement.
func (g *foreignKeyGuard) before(ctx context.Context, tx *sql.Tx, schema, statement string) error {
	write, ok := sqliteforeignkeys.ReadRowWrite(statement)
	if !ok {
		if err := g.remove(ctx, tx); err != nil {
			return err
		}
		return refuseReferencedDrop(ctx, tx, schema, statement)
	}
	if g.catalog == nil {
		declared, err := readForeignKeyCatalog(ctx, tx, schema)
		if err != nil {
			return err
		}
		g.catalog = declared
	}
	replaces := write.Replaces || g.catalog.replaces
	tables := []string{write.Table}
	if g.catalog.triggered[sqliteNames.TableIdentityKey(write.Table)] {
		tables = tables[:0]
		for _, key := range g.catalog.keys {
			tables = append(tables, key.parent)
		}
	} else if write.Adds && !replaces {
		return nil
	}
	if replaces && !g.replacing {
		if err := g.drop(ctx, tx); err != nil {
			return err
		}
		g.replacing = true
	}
	for _, table := range tables {
		if err := g.install(ctx, tx, table); err != nil {
			return fmt.Errorf("sqlite: watch the keys of %s: %w", table, err)
		}
	}
	return nil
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
	statements := []string{
		// The copied columns keep the type of the key, which decides how a
		// foreign key compares.
		"CREATE TABLE " + g.catalog.table(key.name("")) + " AS SELECT '' AS event, " + named +
			" FROM " + g.catalog.table(key.table) + " WHERE 0",
		trigger("_delete", "AFTER DELETE ON "+table, "VALUES ("+eventDelete+", "+columns("OLD.")+")"),
		trigger("_update", "AFTER UPDATE ON "+table+" WHEN "+changed, "VALUES ("+eventUpdate+", "+columns("OLD.")+")"),
	}
	if g.replacing {
		conflicting := "SELECT " + eventReplace + ", " + columns("") + " FROM " + table + " WHERE " + g.catalog.conflict(key.table)
		statements = append(statements,
			trigger("_insert_replace", "BEFORE INSERT ON "+table, conflicting),
			trigger("_update_replace", "BEFORE UPDATE ON "+table, conflicting),
		)
	}
	return statements
}

// conflict is the condition that a row of table has a unique key in common
// with the row NEW of a trigger. A key is compared by its columns alone, so
// one over an expression or over a part of the rows matches more rows than it
// has to. A row that REPLACE leaves in place keeps its key, and no child row
// of it is reported.
func (f *foreignKeyCatalog) conflict(table string) string {
	keys := f.unique[sqliteNames.TableIdentityKey(table)]
	return each(len(keys), " OR ", func(number int) string {
		columns := keys[number].columns
		if len(columns) == 0 {
			return "1"
		}
		return "(" + each(len(columns), " AND ", func(index int) string {
			name := quoted(columns[index].name)
			return name + " = NEW." + name + " COLLATE " + quoted(columns[index].collation)
		}) + ")"
	})
}

// after refuses the statement that just ran when it left child rows behind.
func (g *foreignKeyGuard) after(ctx context.Context, tx *sql.Tx, statement string) error {
	if len(g.keys) == 0 {
		return nil
	}
	numbers, err := queryStrings(ctx, tx, "SELECT number FROM "+g.catalog.table(guardName))
	if err != nil {
		return fmt.Errorf("sqlite: read the removed keys: %w", err)
	}
	if len(numbers) == 0 {
		return nil
	}
	var left []violatingRows
	clearing := []string{"DELETE FROM " + g.catalog.table(guardName)}
	for _, key := range g.keys {
		if !slices.Contains(numbers, fmt.Sprint(key.number)) {
			continue
		}
		for _, reference := range key.references {
			row := violatingRows{child: reference.child, parent: reference.parent}
			if err := tx.QueryRowContext(ctx, g.countLeft(key, reference)).Scan(&row.count); err != nil {
				return fmt.Errorf("sqlite: look for rows of %s with a removed key: %w", reference.child, err)
			}
			left = append(left, row)
		}
		clearing = append(clearing, "DELETE FROM "+g.catalog.table(key.name("")))
	}
	if described := describeRows(left, "reference"); len(described) > 0 {
		return fmt.Errorf(
			"sqlite: the statement removes or changes a key that other rows still hold: %s; "+
				"PRAGMA foreign_keys = off in the same transaction turns foreign keys off for every statement of it, "+
				"so no ON DELETE or ON UPDATE action runs: run the statement in a transaction without the pragma\nSQL: %s",
			strings.Join(described, ", "), statement)
	}
	if err := executeEach(ctx, tx, clearing); err != nil {
		return fmt.Errorf("sqlite: forget the removed keys: %w", err)
	}
	return nil
}

// countLeft counts the rows of the child that store a recorded value of key.
// Where the action of the foreign key would have run at once, no such row
// would be left. NO ACTION leaves the row, and refuses it without a parent.
//
// The first comparison lets SQLite use an index on the child column, and the
// second is the exact one; see [foreignKey.matches].
func (g *foreignKeyGuard) countLeft(key guardedKey, reference foreignKey) string {
	columns := each(len(key.columns), ", ", func(index int) string { return fmt.Sprintf("k%d", index) })
	recorded := func(index int) string {
		return fmt.Sprintf("r.k%d COLLATE %s", index, quoted(reference.collations[index]))
	}
	indexed := each(len(key.columns), " AND ", func(index int) string { return recorded(index) + " = c." + quoted(reference.from[index]) })
	return fmt.Sprintf(`SELECT count(*) FROM (
			SELECT %[1]s, max(event = %[2]s AND %[3]t OR event = %[4]s AND %[5]t) AS acts FROM %[6]s GROUP BY %[1]s
		) AS r CROSS JOIN %[7]s AS c ON %[8]s AND %[9]s
		WHERE r.acts OR NOT %[10]s`,
		columns, eventDelete, reference.deletes, eventUpdate, reference.updates, g.catalog.table(key.name("")),
		g.catalog.table(reference.child), indexed, reference.matches(recorded), g.catalog.parentExists(reference))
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
		)
		if g.replacing {
			statements = append(statements,
				"DROP TRIGGER "+g.catalog.table(key.name("_insert_replace")),
				"DROP TRIGGER "+g.catalog.table(key.name("_update_replace")),
			)
		}
		statements = append(statements, "DROP TABLE "+g.catalog.table(key.name("")))
	}
	g.keys = nil
	if err := executeEach(ctx, tx, statements); err != nil {
		return fmt.Errorf("sqlite: stop watching the referenced keys: %w", err)
	}
	return nil
}

// refuseReferencedDrop refuses a DROP TABLE of a table whose rows other tables
// reference. SQLite deletes the rows of the table first when it enforces
// foreign keys, with the actions of the foreign keys, and no trigger sees it.
func refuseReferencedDrop(ctx context.Context, tx *sql.Tx, schema, statement string) error {
	table, ok := sqliteforeignkeys.ReadDropTable(statement)
	if !ok {
		return nil
	}
	declared, err := readForeignKeyCatalog(ctx, tx, schema)
	if err != nil {
		return err
	}
	var left []violatingRows
	for _, reference := range declared.referencing(table) {
		if sqliteNames.TableIdentityKey(reference.child) == sqliteNames.TableIdentityKey(table) {
			continue
		}
		row := violatingRows{child: reference.child, parent: reference.parent}
		count := "SELECT count(*) FROM " + declared.table(reference.child) + " AS c WHERE " + declared.parentExists(reference)
		if err := tx.QueryRowContext(ctx, count).Scan(&row.count); err != nil {
			return fmt.Errorf("sqlite: look for rows that reference %s: %w", table, err)
		}
		left = append(left, row)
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

func executeEach(ctx context.Context, tx *sql.Tx, statements []string) error {
	for _, statement := range statements {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return err
		}
	}
	return nil
}
