package lint

import (
	"slices"

	"ptah.run/internal/lintkit"
)

// dropItem is one object the DROP list of an ALTER TABLE names on an engine
// whose list carries kinds ([descriptor.Lint.DropListKinds]).
type dropItem struct {
	// column reports a column; any other item is a constraint.
	column bool
	// at is the index of the item's name in the statement's words.
	at int
}

// dropListItems reads the DROP lists of the ALTER TABLE w on SQL Server,
// whose grammar is DROP { [CONSTRAINT [IF EXISTS]] name [,...n] | COLUMN [IF
// EXISTS] name [,...n] | PERIOD FOR SYSTEM_TIME } [,...n]. A list starts as a
// constraint drop, COLUMN and CONSTRAINT set the kind, and a name after a
// comma drops what the item before it drops. Read as MySQL and PostgreSQL read
// it, `DROP x` would drop a column and `DROP COLUMN a, CONSTRAINT ck` would
// drop nothing but the column.
//
// A clause that opens with a word another clause opens with ends the list;
// SQL Server takes no other clause in a DROP statement, so such a statement
// is refused there and the item it would add stays unread.
func dropListItems(w []string) []dropItem {
	var items []dropItem
	listing, column := false, false
	for _, start := range lintkit.ClauseStarts(w) {
		at := start
		switch {
		case lintkit.HasWordPrefix(w[start:], "DROP"):
			at, listing, column = start+1, true, false
		case !listing:
			continue
		case start >= len(w) || slices.Contains(clauseOpeners, w[start]) && w[start] != "COLUMN":
			listing = false
			continue
		}
		switch {
		case lintkit.HasWordPrefix(w[at:], "COLUMN"):
			column, at = true, at+1
		case lintkit.HasWordPrefix(w[at:], "CONSTRAINT"):
			column, at = false, at+1
		case lintkit.HasWordPrefix(w[at:], "PERIOD"):
			continue
		}
		at = lintkit.SkipIfExists(w, at)
		if at < len(w) && lintkit.IdentLike(w[at]) {
			items = append(items, dropItem{column: column, at: at})
		}
	}
	return items
}

// dropListConstraints are the constraint items of [dropListItems].
func dropListConstraints(w []string) []dropItem {
	return slices.DeleteFunc(dropListItems(w), func(item dropItem) bool { return item.column })
}
