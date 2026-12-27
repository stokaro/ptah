package lintkit

import (
	"slices"

	"ptah.run/core/lintext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
)

// SQLiteRebuildState tracks the table columns an apply can prove before it
// executes any pending SQL. It never uses an unrecognized table shape to
// establish that a replacement is safe.
type SQLiteRebuildState struct {
	tables map[sqliteTable][]sqliteColumn
}

type sqliteTable struct {
	schema, name string
}

type sqliteColumn struct {
	name      string
	generated bool
}

// NewSQLiteRebuildState starts with the target's columns in catalog order.
func NewSQLiteRebuildState(baseline []lintext.BaselineColumn) *SQLiteRebuildState {
	state := &SQLiteRebuildState{tables: make(map[sqliteTable][]sqliteColumn)}
	for _, column := range baseline {
		table := sqliteTable{schema: identifier.FoldLower.Apply(column.Schema), name: identifier.FoldLower.Apply(column.Table)}
		if table.schema == "" {
			table.schema = "main"
		}
		state.tables[table] = append(state.tables[table], sqliteColumn{identifier.FoldLower.Apply(column.Name), column.Generated})
	}
	return state
}

// RequiresSQLiteRebuildState reports whether these statements have a
// replacement that needs the columns of the original table.
func RequiresSQLiteRebuildState(statements []lintext.Statement) bool {
	return len(RebuildCandidates(platform.SQLite, Session{}, statements)) != 0
}

// Read checks the replacements of a pending file and advances the state for
// the next pending file. The result is keyed by the DROP TABLE's index.
func (s *SQLiteRebuildState) Read(statements []lintext.Statement) map[int]RebuildChange {
	reader := newRebuildReader(platform.SQLite, Session{}, statements)
	changes := make(map[int]RebuildChange)
	for i := range statements {
		if match, copied, ok := reader.match(i); ok {
			columns := s.tables[s.lookup(copied.from)]
			shadowed := s.lookup(copied.into).schema == "temp" || s.lookup(copied.from).schema == "temp"
			change := RebuildChange{Create: i, Renames: match.renames, UnknownColumns: len(columns) == 0 || shadowed}
			var known []string
			for _, column := range columns {
				known = append(known, column.name)
			}
			target := sqliteCreatedColumns(&statements[i])
			change.LostColumns = slices.DeleteFunc(copied.lost(known), func(name string) bool {
				hasGenerated := func(column sqliteColumn) bool { return column.name == name && column.generated }
				return slices.ContainsFunc(columns, hasGenerated) && slices.ContainsFunc(target, hasGenerated)
			})
			changes[match.drop] = change
		}
		s.apply(&statements[i])
	}
	return changes
}

func (s *SQLiteRebuildState) lookup(ref TableReference) sqliteTable {
	table := sqliteTableOf(ref)
	if len(splitName(ref.Name)) == 1 {
		temp := sqliteTable{schema: "temp", name: table.name}
		if _, exists := s.tables[temp]; exists {
			return temp
		}
	}
	return table
}

func sqliteTableOf(ref TableReference) sqliteTable {
	parts := splitName(ref.Name)
	table := sqliteTable{schema: "main", name: sqliteSQLName(parts[len(parts)-1])}
	if len(parts) > 1 {
		table.schema = sqliteSQLName(parts[len(parts)-2])
	}
	return table
}

func sqliteSQLName(name string) string {
	return nameReadings.Get(platform.SQLite).fold(name)
}

func (s *SQLiteRebuildState) apply(stmt *lintext.Statement) {
	w := stmt.Words
	switch {
	case HasWordPrefix(w, "PRAGMA") && ContainsWord(w, "WRITABLE_SCHEMA"):
		clear(s.tables)
	case HasWordPrefix(w, "ATTACH"), HasWordPrefix(w, "DETACH"):
		for table := range s.tables {
			if table.schema != "main" && table.schema != "temp" {
				delete(s.tables, table)
			}
		}
	case HasWordPrefix(w, "DROP", "TABLE"):
		refs, _ := DroppedTables(w, stmt.SourceWords)
		for _, ref := range refs {
			delete(s.tables, s.lookup(ref))
		}
	case HasWordPrefix(w, "ALTER", "TABLE"):
		s.alter(stmt)
	default:
		ref := CreatedTable(w, stmt.SourceWords)
		if ref.Normalized == "" {
			return
		}
		table := sqliteTableOf(ref)
		if CreatesTemporaryTable(platform.SQLite, w, TableNameOf(platform.SQLite, ref)) {
			table.schema = "temp"
		}
		if CreatesTableIfNotExists(w) {
			return
		}
		s.tables[table] = sqliteCreatedColumns(stmt)
	}
}

func (s *SQLiteRebuildState) alter(stmt *lintext.Statement) {
	w := stmt.Words
	ref := AlterTableReference(w, stmt.SourceWords)
	table := s.lookup(ref)
	columns, exists := s.tables[table]
	if !exists {
		return
	}
	if _, to, ok := tableRenameOf(stmt); ok {
		delete(s.tables, table)
		table.name = sqliteTableOf(to).name
		s.tables[table] = columns
		return
	}
	// A later ADD COLUMN cannot tell us what the other columns were.
	if len(columns) == 0 {
		return
	}
	starts := ClauseStarts(w)
	if len(starts) == 0 {
		return
	}
	start := starts[0]
	clause := w[start:]
	switch {
	case HasWordPrefix(clause, "ADD"):
		at := start + 1
		if HasWordPrefix(w[at:], "COLUMN") {
			at++
		}
		name, _, ok := IdentifierAt(w, stmt.SourceWords, at)
		if ok {
			s.tables[table] = append(columns, sqliteColumn{sqliteSQLName(name.Name), HasWordSeq(w[at:], "AS", "(")})
			return
		}
	case HasWordPrefix(clause, "DROP", "COLUMN"):
		name, _, ok := IdentifierAt(w, stmt.SourceWords, start+2)
		if ok {
			s.tables[table] = slices.DeleteFunc(columns, func(c sqliteColumn) bool { return c.name == sqliteSQLName(name.Name) })
			return
		}
	case HasWordPrefix(clause, "RENAME"):
		at := start + 1
		if HasWordPrefix(w[at:], "COLUMN") {
			at++
		}
		from, next, ok := IdentifierAt(w, stmt.SourceWords, at)
		to, _, renamed := IdentifierAt(w, stmt.SourceWords, next+1)
		if ok && renamed && HasWordPrefix(w[next:], "TO") {
			for i := range columns {
				if columns[i].name == sqliteSQLName(from.Name) {
					columns[i].name = sqliteSQLName(to.Name)
				}
			}
			return
		}
	}
	// A statement we cannot read must not leave a stale column list.
	s.tables[table] = nil
}

func sqliteCreatedColumns(stmt *lintext.Statement) []sqliteColumn {
	elements, ok := tableElements(stmt)
	if !ok {
		return nil
	}
	var columns []sqliteColumn
	for _, element := range elements {
		name, next, ok := tableElementColumn(stmt, element[0])
		if !ok {
			return nil
		}
		if name.Normalized != "" {
			generated := HasWordSeq(stmt.Words[next:element[1]], "AS", "(")
			columns = append(columns, sqliteColumn{sqliteSQLName(name.Name), generated})
		}
	}
	return columns
}
