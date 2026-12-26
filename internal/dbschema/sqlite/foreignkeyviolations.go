package sqlite

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"ptah.run/internal/dbreset"
)

// foreignKeyViolations is what PRAGMA foreign_key_check finds in one schema.
// Two readings are compared to tell the rows a transaction left without their
// parent from the ones that had none before it.
type foreignKeyViolations struct {
	rows []violatingRows
	// unchecked holds, by child table and columns, the error SQLite answers
	// for a foreign key that names columns which are no key of the parent. The
	// other foreign keys of the table are checked.
	unchecked map[string]string
}

// violatingRows counts the rows of child that store one key which parent does
// not hold. They are told apart by that key and not by their rowid: a rebuild
// can give a row another rowid, and a WITHOUT ROWID table has none.
type violatingRows struct {
	child, columns, parent string
	values                 string
	count                  int
}

// readForeignKeyViolations checks the foreign keys of every table of schema.
func readForeignKeyViolations(ctx context.Context, q dbreset.Querier, schema string) (foreignKeyViolations, error) {
	found := foreignKeyViolations{unchecked: make(map[string]string)}
	declared, err := readForeignKeyCatalog(ctx, q, schema)
	if err != nil {
		return foreignKeyViolations{}, err
	}
	children := make([]string, 0, len(declared.keys))
	for _, key := range declared.keys {
		children = append(children, key.child)
	}
	for _, child := range slices.Compact(children) {
		violated, err := declared.violatedKeys(ctx, q, child)
		if err != nil {
			return foreignKeyViolations{}, fmt.Errorf("sqlite: check foreign keys of %s: %w", child, err)
		}
		for _, key := range violated {
			if key.mismatched {
				found.unchecked[sqliteNames.TableIdentityKey(child+"\x00"+strings.Join(key.from, "\x00"))] = key.mismatch()
				continue
			}
			rows, err := declared.readViolatingRows(ctx, q, key)
			if err != nil {
				return foreignKeyViolations{}, fmt.Errorf("sqlite: read the rows of %s without a parent: %w", child, err)
			}
			found.rows = append(found.rows, rows...)
		}
	}
	return found, nil
}

// violatedKeys returns the foreign keys of child that a row violates or can
// violate. SQLite checks none of them when one is mismatched, and names only
// the first such key, so then that is each of them.
func (f *foreignKeyCatalog) violatedKeys(ctx context.Context, q dbreset.Querier, child string) ([]foreignKey, error) {
	keys := slices.DeleteFunc(slices.Clone(f.keys), func(key foreignKey) bool { return key.child != child })
	violated, err := queryStrings(ctx, q, `SELECT DISTINCT fkid FROM pragma_foreign_key_check(?, ?)`, child, f.schema)
	if err != nil && strings.Contains(err.Error(), "foreign key mismatch") {
		return keys, nil
	}
	return slices.DeleteFunc(keys, func(key foreignKey) bool { return !slices.Contains(violated, fmt.Sprint(key.index)) }), err
}

// mismatch is the error SQLite answers for a mismatched key.
func (k foreignKey) mismatch() string {
	return "foreign key mismatch - " + quoted(k.child) + " referencing " + quoted(k.parent)
}

// problem says why SQLite cannot check k, and what to do about it.
func (k foreignKey) problem() string {
	if k.missing {
		return "no such table: " + k.parent + ", which a foreign key of " + k.child + " references: create it first"
	}
	return k.mismatch() + ": create the unique key over the columns that the foreign key references first"
}

// readViolatingRows counts the rows that violate key by the key they store,
// written as text so that a rebuild which changes the type of the column does
// not change it.
func (f *foreignKeyCatalog) readViolatingRows(ctx context.Context, q dbreset.Querier, key foreignKey) ([]violatingRows, error) {
	stored := each(len(key.from), " || ', ' || ", func(index int) string {
		column := "c." + quoted(key.from[index])
		return "quote(CASE typeof(" + column + ") WHEN 'blob' THEN " + column + " ELSE CAST(" + column + " AS TEXT) END)"
	})
	condition := each(len(key.from), " AND ", func(index int) string { return "c." + quoted(key.from[index]) + " IS NOT NULL" })
	if len(key.to) > 0 {
		condition += " AND NOT " + f.parentExists(key)
	}
	rows, err := q.QueryContext(ctx, `SELECT `+stored+`, count(*) FROM `+f.table(key.child)+` AS c WHERE `+condition+` GROUP BY 1`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var violating []violatingRows
	for rows.Next() {
		row := violatingRows{child: key.child, columns: strings.Join(key.from, "\x00"), parent: key.parent}
		if err := rows.Scan(&row.values, &row.count); err != nil {
			return nil, err
		}
		violating = append(violating, row)
	}
	return violating, rows.Err()
}

func (r violatingRows) sameParent(other violatingRows) bool {
	return sqliteNames.TableIdentityKey(r.parent) == sqliteNames.TableIdentityKey(other.parent)
}

func (r violatingRows) sameChild(other violatingRows) bool {
	return sqliteNames.TableIdentityKey(r.child) == sqliteNames.TableIdentityKey(other.child) &&
		sqliteNames.TableIdentityKey(r.columns) == sqliteNames.TableIdentityKey(other.columns)
}

// since describes the violations of v that before does not hold, one entry per
// referencing and referenced table with the number of rows, ordered by both.
//
// A row of before stands for one row of v that stores the same key. Its table,
// its column or its parent can have another name by now, so it is matched to
// the same foreign key first, then to one with the same parent, then to one on
// the same columns.
func (v foreignKeyViolations) since(before foreignKeyViolations) []string {
	known, added := slices.Clone(before.rows), slices.Clone(v.rows)
	byValues := make(map[string][]int)
	for index, row := range known {
		byValues[row.values] = append(byValues[row.values], index)
	}
	for _, same := range []func(a, b violatingRows) bool{
		func(a, b violatingRows) bool { return a.sameParent(b) && a.sameChild(b) },
		violatingRows.sameParent,
		violatingRows.sameChild,
	} {
		for index := range added {
			for _, candidate := range byValues[added[index].values] {
				if same(added[index], known[candidate]) {
					matched := min(added[index].count, known[candidate].count)
					added[index].count -= matched
					known[candidate].count -= matched
				}
			}
		}
	}
	described := describeRows(added, "violate the foreign key to")
	for _, child := range slices.Sorted(maps.Keys(v.unchecked)) {
		if _, had := before.unchecked[child]; !had {
			described = append(described, v.unchecked[child])
		}
	}
	return described
}

// describeRows counts rows by referencing and referenced table, ordered by
// both, and leaves out the pairs without a row.
func describeRows(rows []violatingRows, relation string) []string {
	type pair struct{ child, parent string }
	counts := make(map[pair]int)
	for _, row := range rows {
		counts[pair{child: row.child, parent: row.parent}] += row.count
	}
	pairs := slices.SortedFunc(maps.Keys(counts), func(a, b pair) int {
		return strings.Compare(a.child+"\x00"+a.parent, b.child+"\x00"+b.parent)
	})
	var described []string
	for _, key := range pairs {
		if counts[key] > 0 {
			described = append(described, fmt.Sprintf("%d row(s) of %s %s %s", counts[key], key.child, relation, key.parent))
		}
	}
	return described
}
