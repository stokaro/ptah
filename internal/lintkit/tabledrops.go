package lintkit

import (
	"slices"

	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/descriptortable"
)

// TableDropKind says what one clause of an ALTER TABLE takes away.
type TableDropKind string

const (
	// DropsColumn is a column with every value in it.
	DropsColumn TableDropKind = "column"
	// ClearsColumn is every value of a column that stays, as ClickHouse's
	// CLEAR COLUMN takes them.
	ClearsColumn TableDropKind = "column values"
	// DropsConstraint is a constraint DROP CONSTRAINT names, or that an item
	// of a SQL Server DROP list does.
	DropsConstraint TableDropKind = "constraint"
	// DropsKey is a foreign key, a primary key or a CHECK that a clause of its
	// own drops: DROP FOREIGN KEY, DROP PRIMARY KEY and DROP CHECK.
	DropsKey TableDropKind = "key"
	// DropsPartition is a partition's rows, whether the partition stays, as
	// after TRUNCATE PARTITION, or goes with them.
	DropsPartition TableDropKind = "partition"
	// DropsHistory is the old versions of a system-versioned table's rows.
	DropsHistory TableDropKind = "history"
	// DropsRows is the rows ClickHouse's ALTER TABLE ... DELETE removes with
	// a condition that is true for each.
	DropsRows TableDropKind = "rows"
	// MovesRows is rows another table takes, in the whole table or in one
	// partition: SQL Server's SWITCH TO, ClickHouse's MOVE PARTITION TO TABLE
	// and the EXCHANGE PARTITION of MySQL and Oracle.
	MovesRows TableDropKind = "moved rows"
)

// TableDrop is one object a clause of an ALTER TABLE takes away.
type TableDrop struct {
	Kind TableDropKind
	// At is the index of the object's name in the statement's words, or of
	// the word the name would follow where the clause gives none.
	At int
}

// dropReading is what a dialect's descriptor says about the DROP clause of an
// ALTER TABLE.
type dropReading struct {
	// described reports a dialect the registry holds.
	described bool
	// listKinds is [descriptor.Lint.DropListKinds].
	listKinds bool
	// viewsHoldRows reports a dialect whose DROP VIEW drops a materialized view
	// too.
	viewsHoldRows bool
}

var dropReadings = descriptortable.New(func(described descriptor.Dialect) dropReading {
	hasForm := slices.ContainsFunc(described.Grammar.Forms.Drops, func(drop descriptor.Drop) bool {
		return drop.Kind == descriptor.DropKindMaterializedView
	})
	return dropReading{
		described:     described.Name != "",
		listKinds:     described.Lint.DropListKinds,
		viewsHoldRows: !hasForm && capability.ForDialect(described.Name).Has(capability.MaterializedViews),
	}
})

// TableDrops lists what the clauses of the ALTER TABLE w take away, in the
// order they are written, and nothing for another statement. Migration lint,
// the apply gate and the safety rating read a clause here and nowhere else, so
// none of them knows a spelling the others pass over.
//
// An index, a key, a projection or another object that holds no value of its
// own is not listed. dialect is the engine the statement is written for, empty
// where nobody named one.
func TableDrops(dialect string, w []string) []TableDrop {
	if !IsAlterTable(w) {
		return nil
	}
	reading := dropReadings.Get(dialect)
	if reading.listKinds {
		return append(dropListItems(w), movedRows(w)...)
	}
	unnamedTTL := !reading.described && dialect != ""
	var drops []TableDrop
	for _, start := range ClauseStarts(w) {
		clause := w[start:ClauseEnd(w, start)]
		switch {
		case HasWordPrefix(clause, "DROP"):
			drops = append(drops, dropClause(w, start+1, unnamedTTL)...)
		case HasWordPrefix(clause, "SET", "UNUSED"):
			// Oracle's SET UNUSED makes the column and its values unreachable
			// for good; DROP UNUSED COLUMNS only frees the space afterwards.
			at := start + 2
			if HasWordPrefix(clause[2:], "COLUMN") {
				at++
			}
			drops = append(drops, namedColumns(w, at)...)
		case HasWordPrefix(clause, "CLEAR", "COLUMN"):
			drops = append(drops, TableDrop{Kind: ClearsColumn, At: SkipIfExists(w, start+2)})
		case HasWordPrefix(clause, "TRUNCATE") && len(clause) > 1 && partitionWords[clause[1]],
			HasWordPrefix(clause, "REPLACE", "PARTITION") && slices.Contains(clause, "FROM"):
			drops = append(drops, TableDrop{Kind: DropsPartition, At: SkipIfExists(w, start+2)})
		case HasWordPrefix(clause, "DELETE") && !hasCondition(clause):
			drops = append(drops, TableDrop{Kind: DropsRows, At: start})
		}
	}
	return append(drops, movedRows(w)...)
}

// PutsKeyBack reports whether another clause of the ALTER TABLE w adds the key
// back that drop takes away: a primary key, or a foreign key or a CHECK of the
// same name. MySQL has no other way to give a key a new option than `DROP
// PRIMARY KEY, ADD PRIMARY KEY (id) KEY_BLOCK_SIZE=8`. The clause that drops a
// key does not say what it was over, so a key added back over other columns is
// for the comparison of the two schemas to rate.
func PutsKeyBack(w []string, drop TableDrop) bool {
	if drop.Kind != DropsKey || slices.Contains(w[drop.At:ClauseEnd(w, drop.At)], "CASCADE") {
		return false
	}
	kind := w[drop.At]
	dropped, _, _ := IdentifierAt(w, w, SkipIfExists(w, keyKindEnd(w, drop.At)))
	return slices.ContainsFunc(ClauseStarts(w), func(start int) bool {
		if !HasWordPrefix(w[start:], "ADD") {
			return false
		}
		at := start + 1
		var added TableReference
		if HasWordPrefix(w[at:], "CONSTRAINT") {
			at++
			if keyKindEnd(w, at) == at {
				added, at, _ = IdentifierAt(w, w, at)
			}
		}
		return keyKindEnd(w, at) > at && w[at] == kind && (kind == "PRIMARY" || added.Normalized == dropped.Normalized) &&
			!HasWordSeq(w[at:ClauseEnd(w, at)], "NOT", "ENFORCED")
	})
}

// keyKindEnd is the index behind the words at at that name the kind of a key,
// PRIMARY KEY, FOREIGN KEY or CHECK, and at where no such words stand.
func keyKindEnd(w []string, at int) int {
	switch {
	case HasWordPrefix(w[at:], "PRIMARY", "KEY"), HasWordPrefix(w[at:], "FOREIGN", "KEY"):
		return at + 2
	case HasWordPrefix(w[at:], "CHECK"):
		return at + 1
	default:
		return at
	}
}

// movedRows lists the clauses of the ALTER TABLE w that hand rows to another
// table. Measured on SQL Server 2022: after `ALTER TABLE users SWITCH TO z`
// users holds no row, and dropping z then drops the rows.
func movedRows(w []string) []TableDrop {
	var moved []TableDrop
	for _, start := range ClauseStarts(w) {
		clause := w[start:ClauseEnd(w, start)]
		if HasWordPrefix(clause, "SWITCH") && slices.Contains(clause, "TO") ||
			HasWordPrefix(clause, "MOVE") && len(clause) > 1 && partitionWords[clause[1]] && HasWordSeq(clause, "TO", "TABLE") ||
			HasWordPrefix(clause, "EXCHANGE") && len(clause) > 1 && partitionWords[clause[1]] {
			moved = append(moved, TableDrop{Kind: MovesRows, At: start})
		}
	}
	return moved
}

// ExchangedTable is the table the clause at of the ALTER TABLE w exchanges a
// partition with, and an empty reference for any other clause. Each of the two
// tables loses the rows the other one takes.
func ExchangedTable(w, sourceWords []string, at int) TableReference {
	clause := w[at:ClauseEnd(w, at)]
	with := slices.Index(clause, "WITH")
	if !HasWordPrefix(clause, "EXCHANGE") || with < 0 {
		return TableReference{}
	}
	with++
	if HasWordPrefix(clause[with:], "TABLE") {
		with++
	}
	ref, _ := TableRefAt(w, sourceWords, at+with)
	return ref
}

// partitionWords are the words that name a partition or a part of one after
// DROP or TRUNCATE.
var partitionWords = map[string]bool{
	"PARTITION": true, "PARTITIONS": true, "SUBPARTITION": true, "SUBPARTITIONS": true, "PART": true,
}

// otherDrops are the words that follow DROP in an ALTER TABLE where the clause
// takes away nothing a [TableDrop] lists: an index, a projection or
// statistics, a changefeed, a column family, a row deletion policy, the period
// of a system-versioned table, and the space of Oracle's unused columns.
var otherDrops = []string{
	"CHANGEFEED", "COLUMNS", "FAMILY", "FOREIGN", "INDEX", "KEY", "PARTITIONING", "PERIOD", "PRIMARY",
	"PROJECTION", "ROW", "STATISTICS", "TTL", "UNIQUE", "UNUSED",
}

// dropClause reads one DROP clause, whose word after DROP is w[at].
//
// The COLUMN keyword is optional on PostgreSQL, SQLite and the MySQL family,
// so any other word is a column's name. A word that names another kind of object
// is one too where no name follows it: PostgreSQL reserves none of PERIOD,
// PARTITION and INDEX, and `DROP period` drops the column period there. TTL is
// the one word that takes no name, in Spanner's PostgreSQL dialect; unnamedTTL
// reads it so.
func dropClause(w []string, at int, unnamedTTL bool) []TableDrop {
	if HasWordPrefix(w[min(at, len(w)):], "COLUMN") && !endsClause(w, at+1) {
		return namedColumns(w, at+1)
	}
	at = SkipIfExists(w, at)
	if at >= len(w) {
		return nil
	}
	word := w[at]
	switch {
	case word == "COLUMN":
		return nil
	case word == "CONSTRAINT":
		return []TableDrop{{Kind: DropsConstraint, At: SkipIfExists(w, at+1)}}
	case endsClause(w, at+1) && (word != "TTL" || !unnamedTTL):
		return namedColumns(w, at)
	case partitionWords[word], word == "DETACHED":
		return []TableDrop{{Kind: DropsPartition, At: SkipIfExists(w, at+1)}}
	case word == "SYSTEM":
		return []TableDrop{{Kind: DropsHistory, At: at + 1}}
	case keyKindEnd(w, at) > at:
		return []TableDrop{{Kind: DropsKey, At: at}}
	case slices.Contains(otherDrops, word):
		return nil
	default:
		return namedColumns(w, at)
	}
}

// endsClause reports whether no name can follow at index at of w: the
// statement or the clause ends there, or CASCADE or RESTRICT stands there.
func endsClause(w []string, at int) bool {
	return at >= len(w) || slices.Contains([]string{",", ")", ";", "CASCADE", "RESTRICT"}, w[at])
}

// namedColumns are the columns named from index at of w: one, or each of the
// parenthesized list Oracle takes. A list whose names cannot be read is one
// column without a name.
func namedColumns(w []string, at int) []TableDrop {
	at = SkipIfExists(w, at)
	if at >= len(w) || w[at] != "(" {
		if at < len(w) && IdentLike(w[at]) {
			return []TableDrop{{Kind: DropsColumn, At: at}}
		}
		return nil
	}
	var columns []TableDrop
	for i := at + 1; i < len(w) && w[i] != ")"; i++ {
		if (w[i-1] == "(" || w[i-1] == ",") && IdentLike(w[i]) {
			columns = append(columns, TableDrop{Kind: DropsColumn, At: i})
		}
	}
	if len(columns) == 0 {
		return []TableDrop{{Kind: DropsColumn, At: at}}
	}
	return columns
}

// dropListItems reads the DROP lists of the ALTER TABLE w on SQL Server,
// whose grammar is DROP { [CONSTRAINT [IF EXISTS]] name [,...n] | COLUMN [IF
// EXISTS] name [,...n] | PERIOD FOR SYSTEM_TIME } [,...n]. A list starts as a
// constraint drop, COLUMN and CONSTRAINT set the kind, and a name after a
// comma drops what the item before it drops. Read as MySQL and PostgreSQL read
// it, `DROP x` would drop a column and `DROP COLUMN a, CONSTRAINT ck` would
// drop nothing but the column.
//
// Inside a list only DROP starts another one; every other clause is an item.
// SQL Server takes no other clause in a DROP statement, and it accepts a
// word other dialects open a clause with, such as OWNER, LOCK or PERIOD, as
// a constraint name without brackets: measured on SQL Server 2025, `DROP
// CONSTRAINT ck_a, owner` drops both. Only PERIOD FOR names the period.
func dropListItems(w []string) []TableDrop {
	var items []TableDrop
	listing, kind := false, DropsConstraint
	for _, start := range ClauseStarts(w) {
		at := start
		switch {
		case HasWordPrefix(w[start:], "DROP"):
			at, listing, kind = start+1, true, DropsConstraint
		case !listing:
			continue
		case start >= len(w):
			listing = false
			continue
		}
		switch {
		case HasWordPrefix(w[at:], "COLUMN"):
			kind, at = DropsColumn, at+1
		case HasWordPrefix(w[at:], "CONSTRAINT"):
			kind, at = DropsConstraint, at+1
		case HasWordPrefix(w[at:], "PERIOD", "FOR"):
			continue
		}
		at = SkipIfExists(w, at)
		if at < len(w) && IdentLike(w[at]) {
			items = append(items, TableDrop{Kind: kind, At: at})
		}
	}
	return items
}
