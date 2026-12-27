package lintkit

import (
	"slices"

	"ptah.run/core/lintext"
	"ptah.run/core/platform"
)

// PendingRebuildState tracks the table columns an apply can prove before it
// executes any pending SQL. It never uses an unrecognized table shape to
// establish that a replacement is safe.
type PendingRebuildState struct {
	rebuildColumnNames
	dialect         string
	names           nameReading
	temporarySchema string
	tables          map[rebuildTable][]rebuildColumn
}

type rebuildTable struct {
	schema, name string
}

type rebuildColumn struct {
	name      string
	generated bool
}

// NewPendingRebuildState starts with the target's columns in catalog order.
func NewPendingRebuildState(dialect string, baseline []lintext.BaselineColumn) *PendingRebuildState {
	names := nameReadings.Get(dialect)
	described, _ := platform.Lookup(dialect)
	state := &PendingRebuildState{
		rebuildColumnNames: rebuildColumnNames(names.asciiColumns),
		dialect:            dialect, names: names, temporarySchema: names.foldStored(described.TemporarySchema),
		tables: make(map[rebuildTable][]rebuildColumn),
	}
	for _, column := range baseline {
		table := rebuildTable{schema: names.foldStored(column.Schema), name: names.foldStored(column.Table)}
		if table.schema == "" {
			table.schema = names.home
		}
		state.tables[table] = append(state.tables[table], rebuildColumn{state.storedColumn(column.Name), column.Generated})
	}
	return state
}

// Read checks the replacements of a pending file and advances the state for
// the next pending file. The result is keyed by the DROP TABLE's index.
func (s *PendingRebuildState) Read(statements []lintext.Statement) map[int]RebuildChange {
	reader := newRebuildReader(s.dialect, Session{}, statements)
	changes := make(map[int]RebuildChange)
	for i := range statements {
		if match, copied, ok := reader.match(i); ok {
			old := s.lookup(copied.from)
			columns := s.tables[old]
			shadowed := s.temporarySchema != "" && (s.lookup(copied.into).schema == s.temporarySchema || old.schema == s.temporarySchema)
			change := RebuildChange{Create: i, Renames: match.renames, UnknownColumns: len(columns) == 0 || shadowed}
			var known []string
			for _, column := range columns {
				known = append(known, column.name)
			}
			target := s.createdColumns(&statements[i])
			change.LostColumns = slices.DeleteFunc(copied.lost(known), func(name string) bool {
				hasGenerated := func(column rebuildColumn) bool { return column.name == name && column.generated }
				return slices.ContainsFunc(columns, hasGenerated) && slices.ContainsFunc(target, hasGenerated)
			})
			changes[match.drop] = change
		}
		s.apply(&statements[i])
	}
	return changes
}

func (s *PendingRebuildState) lookup(ref TableReference) rebuildTable {
	table := s.tableOf(ref)
	if s.temporarySchema != "" && len(splitName(ref.Name)) == 1 {
		temp := rebuildTable{schema: s.temporarySchema, name: table.name}
		if _, exists := s.tables[temp]; exists {
			return temp
		}
	}
	return table
}

func (s *PendingRebuildState) tableOf(ref TableReference) rebuildTable {
	parts := splitName(ref.Name)
	table := rebuildTable{schema: s.names.home, name: s.names.fold(parts[len(parts)-1])}
	if len(parts) > 1 {
		table.schema = s.names.fold(parts[len(parts)-2])
	}
	return table
}

func (s *PendingRebuildState) apply(stmt *lintext.Statement) {
	w := stmt.Words
	switch {
	case HasWordPrefix(w, "PRAGMA") && ContainsWord(w, "WRITABLE_SCHEMA"):
		clear(s.tables)
	case HasWordPrefix(w, "ATTACH"), HasWordPrefix(w, "DETACH"):
		for table := range s.tables {
			if table.schema != s.names.home && table.schema != s.temporarySchema {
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
		table := s.tableOf(ref)
		if CreatesTemporaryTable(s.dialect, w, TableNameOf(s.dialect, ref)) {
			table.schema = s.temporarySchema
		}
		if CreatesTableIfNotExists(w) {
			return
		}
		s.tables[table] = s.createdColumns(stmt)
	}
}

func (s *PendingRebuildState) alter(stmt *lintext.Statement) {
	w := stmt.Words
	ref := AlterTableReference(w, stmt.SourceWords)
	table := s.lookup(ref)
	columns, exists := s.tables[table]
	if !exists {
		return
	}
	if _, to, ok := tableRenameOf(stmt); ok {
		delete(s.tables, table)
		table.name = s.tableOf(to).name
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
			s.tables[table] = append(columns, rebuildColumn{s.sqlColumn(name), HasWordSeq(w[at:], "AS", "(")})
			return
		}
	case HasWordPrefix(clause, "DROP", "COLUMN"):
		name, _, ok := IdentifierAt(w, stmt.SourceWords, start+2)
		if ok {
			s.tables[table] = slices.DeleteFunc(columns, func(c rebuildColumn) bool { return c.name == s.sqlColumn(name) })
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
				if columns[i].name == s.sqlColumn(from) {
					columns[i].name = s.sqlColumn(to)
				}
			}
			return
		}
	}
	// A statement we cannot read must not leave a stale column list.
	s.tables[table] = nil
}

func (s *PendingRebuildState) createdColumns(stmt *lintext.Statement) []rebuildColumn {
	elements, ok := tableElements(stmt)
	if !ok {
		return nil
	}
	var columns []rebuildColumn
	for _, element := range elements {
		name, next, ok := tableElementColumn(stmt, element[0])
		if !ok {
			return nil
		}
		if name.Normalized != "" {
			generated := HasWordSeq(stmt.Words[next:element[1]], "AS", "(")
			columns = append(columns, rebuildColumn{s.sqlColumn(name), generated})
		}
	}
	return columns
}
