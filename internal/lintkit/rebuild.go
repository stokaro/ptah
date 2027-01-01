package lintkit

import (
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"ptah.run/core/lintext"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/descriptortable"
)

// A table rebuild replaces a table with a copy that holds its rows: a new
// table is created, every row of the old one is copied into it, and the copy
// takes the old table's name while the old table is dropped. Ptah's planners
// write one where an engine cannot change a table in place -- SQLite's
// rebuild for what its ALTER TABLE cannot express, and YDB's
// --allow-table-rebuild plan for a key, type or NOT NULL change -- in one of
// two orders, each step a statement of its own:
//
//	SQLite:  CREATE TABLE s; INSERT INTO s ... SELECT ... FROM t; DROP TABLE t; ALTER TABLE s RENAME TO t
//	YDB:     CREATE TABLE s; INSERT INTO s ... SELECT ... FROM t; ALTER TABLE t RENAME TO r;
//	         ALTER TABLE s RENAME TO t; DROP TABLE r
//
// The rows of t are in the copy, and the copy is t once the file has run, so
// the DROP TABLE loses no row (destructive/drop-table), and the name deployed code reads comes
// back before the file ends (rollout/rename, rollout/drop-table). A DROP TABLE outside that shape is
// a drop, and is reported as one.
//
// The shape is matched strictly, as consecutive statements: a write to t
// between the copy and the drop would be lost, a copy with a WHERE, a join,
// DISTINCT or anything after its FROM but an alias leaves rows behind, and a
// copy into a table other than the one created just before it is not a
// rebuild. The statements a YDB rebuild writes beside its steps are skipped,
// because each writes no row and moves no table, and so is the row a SQLite
// rebuild writes into sqlite_sequence to keep the old table's AUTOINCREMENT
// mark (see [rebuildReader.rebuildAside]).
//
// A copy that keeps every row still loses a column whose values it does not
// write into the column of the same name. The INSERT pairs its columns with
// the SELECT list by position, so the item at each place has to carry the old
// column the INSERT names there (see [tableCopy.carried]). NULL, a constant,
// another column or an expression in that place loses every value of the
// column. SQLite's planner writes each item as the column itself, or as
// IFNULL(column, default) for a column it makes NOT NULL with a default, and
// both carry it. SELECT * with no column list copies every column.
//
// Which columns the copy has to carry depends on the old table, which the
// text alone does not show. Where its columns are known, a copy that loses
// one, or leaves one out entirely, is not a rebuild, and destructive/drop-table reports the
// drop. Where they are not known, any column the copy writes from something
// other than itself may be one of them, so that copy is not a rebuild either;
// a column it leaves out cannot be seen there. The YDB provider recognizes
// the rebuilds its own plans write, whose items convert a column through CAST
// and Unwrap, and a host reads its answer instead of this one.

// RebuildSteps are the statements of a file that belong to a table rebuild.
type RebuildSteps struct {
	// Drops are the DROP TABLE statements that retire a replaced table whose
	// rows a rebuild copied.
	Drops map[int]bool
	// Renames are the ALTER TABLE ... RENAME TO statements that move a
	// replaced table aside or move its copy into place.
	Renames map[int]bool
}

// Columns answers what a rebuild matcher knows of a table's columns just
// before the statement at index runs, folded or as written, in the order the
// table declares them, and whether it knows the table at all. Indexes arrive
// in increasing order.
type Columns func(index int, table string) ([]string, bool)

// Rebuilds finds the table rebuilds of a file's statements whose copy loses
// no column. columns says what the old table holds; nil knows no table, and
// a copy is then a rebuild only when it writes each column it names from
// the old column of the same name.
func Rebuilds(dialect string, start Session, statements []lintext.Statement, columns Columns) RebuildSteps {
	reader := newRebuildReader(dialect, start, statements)
	steps := RebuildSteps{Drops: make(map[int]bool), Renames: make(map[int]bool)}
	for i := range statements {
		rebuild, copied, ok := reader.match(i)
		if !ok || copyLoses(i, copied, columns) {
			continue
		}
		steps.Drops[rebuild.drop] = true
		for _, index := range rebuild.renames {
			steps.Renames[index] = true
		}
	}
	return steps
}

// RebuildCandidates returns, in order, the DROP TABLE statements that end the
// steps of a table rebuild, whatever its copy writes: the drops the old
// table's columns decide, which [Rebuilds] keeps or reports.
func RebuildCandidates(dialect string, start Session, statements []lintext.Statement) []int {
	reader := newRebuildReader(dialect, start, statements)
	var drops []int
	for i := range statements {
		if rebuild, _, ok := reader.match(i); ok {
			drops = append(drops, rebuild.drop)
		}
	}
	slices.Sort(drops)
	return drops
}

// RebuildChange describes a table replacement whose old columns are known.
type RebuildChange struct {
	Create      int
	LostColumns []string
	Renames     []int
	// UnknownColumns says the apply could not establish which columns the
	// original table holds, so it cannot approve the replacement.
	UnknownColumns bool
}

// RebuildChanges reports complete table replacements with known old columns.
// The key is the DROP TABLE statement index. LostColumns are the old columns
// whose values the copy does not write into the column of the same name, in
// the order columns reports them. An unknown old table is omitted because the
// copy alone cannot establish whether it loses a column.
func RebuildChanges(dialect string, start Session, statements []lintext.Statement, columns Columns) map[int]RebuildChange {
	reader := newRebuildReader(dialect, start, statements)
	changes := make(map[int]RebuildChange)
	if columns == nil {
		return changes
	}
	for i := range statements {
		match, copied, ok := reader.match(i)
		if !ok {
			continue
		}
		known, ok := columns(i, copied.from.Normalized)
		if !ok {
			continue
		}
		changes[match.drop] = RebuildChange{
			Create:      i,
			LostColumns: copied.lost(known),
			Renames:     match.renames,
		}
	}
	return changes
}

// atlasReplacementPrefix is the name prefix the community binary's SQLite
// analyzer reads a replacement table by. A copy under any other name is not
// folded there.
const atlasReplacementPrefix = "new_"

// AtlasReplacement is a SQLite table replacement in the shape the community
// binary folds into one table change: `CREATE TABLE new_t`, any one statement,
// `DROP TABLE t`, then `ALTER TABLE new_t RENAME TO t`, each a statement of its
// own and in that order.
type AtlasReplacement struct {
	// Create, Drop and Rename are statement indexes.
	Create int
	Drop   int
	Rename int
	// Table is the replaced table as the DROP TABLE spells it.
	Table string
}

// AtlasReplacements finds the table replacements the community binary's
// SQLite analyzer folds, in order. Two cannot overlap: no statement of one
// can begin another. baseline is the schema state before the statements run.
//
// The shape is that analyzer's, not [Rebuilds]': it keys on the `new_` prefix
// as spelled, which [Rebuilds] does not, and it does not read the statement
// between the CREATE and the DROP, where [Rebuilds] requires a full copy. A
// match says what the summary counts and which drop the analyzer folds into
// a table change, never whether a row was lost.
func AtlasReplacements(dialect string, start Session, statements []lintext.Statement, baseline State) []AtlasReplacement {
	reader := newRebuildReader(dialect, start, statements)
	var replacements []AtlasReplacement
	for create := range statements {
		if replacement, ok := reader.atlasReplacementAt(create, baseline); ok {
			replacements = append(replacements, replacement)
		}
	}
	return replacements
}

// atlasReplacementAt matches the replacement whose CREATE TABLE is the
// statement at create.
//
// The analyzer compares table names exactly, as the server spells them: the
// copy as its CREATE TABLE writes it, the old table as the baseline reports
// it, and the copy's new name as the rename writes it. A server resolves a
// name in any case, so `ALTER TABLE NEW_USERS RENAME TO users` still renames
// new_users, but `RENAME TO USERS` leaves a table the analyzer does not
// recognize as users.
func (r rebuildReader) atlasReplacementAt(create int, baseline State) (AtlasReplacement, bool) {
	statements := r.statements
	replacement := AtlasReplacement{Create: create, Drop: create + 2, Rename: create + 3}
	if replacement.Rename >= len(statements) {
		return AtlasReplacement{}, false
	}
	scratch := permanentScratch(r.dialect, &statements[create])
	table, ok := strings.CutPrefix(spelledName(scratch), atlasReplacementPrefix)
	if !ok || table == "" {
		return AtlasReplacement{}, false
	}
	dropped, ok := singleDroppedTable(&statements[replacement.Drop])
	if !ok || serverSpelling(dropped, baseline) != table {
		return AtlasReplacement{}, false
	}
	from, to, ok := tableRenameOf(&statements[replacement.Rename])
	if !ok || !r.name(replacement.Rename, from).Is(r.name(create, scratch)) ||
		!r.name(replacement.Rename, from).Renamed(r.name(replacement.Rename, to)).Is(r.name(replacement.Drop, dropped)) ||
		spelledName(to) != table {
		return AtlasReplacement{}, false
	}
	replacement.Table = dropped.Name
	return replacement, true
}

// spelledName is a table reference's name as written, past any schema and
// without its quotes.
func spelledName(ref TableReference) string {
	unqualified := ref.Name[strings.LastIndex(ref.Name, ".")+1:]
	return strings.Trim(unqualified, "`\"[]")
}

// serverSpelling is the name of the table ref names as the baseline reports
// it, and as ref writes it where the baseline does not know the table.
func serverSpelling(ref TableReference, baseline State) string {
	if columns := baseline.TableColumns(ref.Normalized); len(columns) > 0 {
		return columns[0].Table
	}
	return spelledName(ref)
}

// rebuildMatch is one rebuild: the statement that drops the replaced table and
// the renames that swap the copy in.
type rebuildMatch struct {
	drop    int
	renames []int
}

// rebuildReader resolves table names in the session of each step. A same-named
// table in another schema or a temporary table is not proof of a rebuild.
type rebuildReader struct {
	dialect       string
	statements    []lintext.Statement
	sessions      []Session
	temporary     map[string][]rebuildTemporaryName
	sequenceTable string
}

type rebuildTemporaryName struct {
	index int
	name  TableName
}

// rebuildSequenceTables holds the table in which each dialect keeps the
// counters a rebuild moves. Migration lint builds several readers for every
// file, so the name is kept rather than read from a copy of the descriptor.
var rebuildSequenceTables = descriptortable.New(func(described descriptor.Dialect) string {
	return described.Lint.RebuildSequenceTable
})

func newRebuildReader(dialect string, start Session, statements []lintext.Statement) rebuildReader {
	objects := make([]ObjectStatement, len(statements))
	for i := range statements {
		objects[i].Statement = &statements[i]
	}
	reader := rebuildReader{
		sequenceTable: nameReadings.Get(dialect).fold(rebuildSequenceTables.Get(dialect)),
		dialect:       dialect, statements: statements, sessions: SessionsOf(dialect, start, objects),
		temporary: make(map[string][]rebuildTemporaryName),
	}
	for i := range statements {
		stmt := &statements[i]
		name := reader.name(i, CreatedTable(stmt.Words, stmt.SourceWords))
		if !name.IsZero() && CreatesTemporaryTable(dialect, stmt.Words, name) {
			reader.temporary[name.Last()] = append(reader.temporary[name.Last()], rebuildTemporaryName{i, name})
		}
	}
	return reader
}

func (r rebuildReader) mayBeTemporary(index int, name TableName) bool {
	return name.Temporary() || !name.IsZero() && slices.ContainsFunc(r.temporary[name.Last()], func(table rebuildTemporaryName) bool {
		return table.index < index && name.IsTemporary(table.name)
	})
}

func (r rebuildReader) name(index int, ref TableReference) TableName {
	return TableNameOf(r.dialect, ref).In(r.sessions[index])
}

func permanentScratch(dialect string, stmt *lintext.Statement) TableReference {
	ref := CreatedTable(stmt.Words, stmt.SourceWords)
	name := TableNameOf(dialect, ref)
	// Even an engine that keeps a GLOBAL TEMPORARY definition does not keep
	// that table's rows after the session.
	if name.Variable() || CreatesTemporaryTable("", stmt.Words, name) || CreatesTableIfNotExists(stmt.Words) {
		return TableReference{}
	}
	return ref
}

// match reports whether the statements from index on have the steps of a
// rebuild, in either order, and returns its copy.
func (r rebuildReader) match(index int) (rebuildMatch, tableCopy, bool) {
	create := &r.statements[index]
	scratch := r.name(index, permanentScratch(r.dialect, create))
	if scratch.IsZero() || skipsConflictingRows(create.Words) {
		return rebuildMatch{}, tableCopy{}, false
	}
	steps := r.stepsAfter(index)
	if len(steps) < 3 {
		return rebuildMatch{}, tableCopy{}, false
	}
	copied, ok := tableCopyOf(r.dialect, &r.statements[steps[0]])
	old := r.name(steps[0], copied.from)
	into := r.name(steps[0], copied.into)
	if !ok || !into.Is(scratch) || old.Is(scratch) || r.mayBeTemporary(steps[0], old) || r.mayBeTemporary(steps[0], into) {
		return rebuildMatch{}, tableCopy{}, false
	}
	if len(copied.columns) == 0 {
		// An INSERT that names no column fills the scratch table's columns in
		// the order its CREATE TABLE declares them.
		copied.columns = copied.createdColumns(create)
	}
	match, ok := r.sqliteSwap(steps[1:], scratch, old)
	if !ok {
		match, ok = r.ydbSwap(steps[1:], scratch, old)
	}
	if !ok {
		return rebuildMatch{}, tableCopy{}, false
	}
	drop := r.statements[match.drop]
	if !create.RunsWith(drop) || !r.statements[steps[0]].RunsWith(drop) ||
		slices.ContainsFunc(match.renames, func(rename int) bool { return !r.statements[rename].RunsWith(drop) }) {
		return rebuildMatch{}, tableCopy{}, false
	}
	return match, copied, true
}

// stepsAfter returns the indexes of the four statements after the one at
// index, past what a YDB rebuild writes beside its steps, or fewer at the
// end of the file.
func (r rebuildReader) stepsAfter(index int) []int {
	var steps []int
	for i := index + 1; i < len(r.statements) && len(steps) < 4; i++ {
		if !r.rebuildAside(&r.statements[i]) {
			steps = append(steps, i)
		}
	}
	return steps
}

// sqliteSwap matches SQLite's order at steps: the old table is dropped, then
// the copy takes its name.
func (r rebuildReader) sqliteSwap(steps []int, scratch, old TableName) (rebuildMatch, bool) {
	drop, rename := steps[0], steps[1]
	dropped, ok := singleDroppedTable(&r.statements[drop])
	if !ok || !r.name(drop, dropped).Is(old) {
		return rebuildMatch{}, false
	}
	if !r.renames(rename, scratch, old) {
		return rebuildMatch{}, false
	}
	return rebuildMatch{drop: drop, renames: []int{rename}}, true
}

// ydbSwap matches YDB's order at steps: the old table is moved aside, the
// copy takes its name, and the old table is dropped under the name it was
// moved to.
func (r rebuildReader) ydbSwap(steps []int, scratch, old TableName) (rebuildMatch, bool) {
	if len(steps) < 3 {
		return rebuildMatch{}, false
	}
	first, second, drop := steps[0], steps[1], steps[2]
	aside, replaced, ok := tableRenameOf(&r.statements[first])
	if !ok || !r.name(first, aside).Is(old) || !r.renames(second, scratch, old) {
		return rebuildMatch{}, false
	}
	dropped, ok := singleDroppedTable(&r.statements[drop])
	if !ok || !r.name(drop, dropped).Is(old.Renamed(r.name(first, replaced))) {
		return rebuildMatch{}, false
	}
	return rebuildMatch{drop: drop, renames: []int{first, second}}, true
}

func (r rebuildReader) renames(index int, source, target TableName) bool {
	from, to, ok := tableRenameOf(&r.statements[index])
	name := r.name(index, from)
	return ok && name.Is(source) && name.Renamed(r.name(index, to)).Is(target)
}

// rebuildAside reports a statement a rebuild writes beside its steps. Those a
// YDB rebuild writes write no row and move no table: an index setting of the
// copy, after it is created, a changefeed dropped from the old table before
// it moves, since YDB moves no table that carries one, a changefeed added to
// the copy once it holds the name, and a change of a changefeed's topic,
// which adds its consumers. The YDB provider writes each as a statement of
// its own. A SQLite rebuild writes a row into sqlite_sequence, SQLite's own
// table of AUTOINCREMENT marks, between the copy's CREATE TABLE and the copy;
// it moves no table and writes no row of the table rebuilt.
func (r rebuildReader) rebuildAside(stmt *lintext.Statement) bool {
	w := stmt.Words
	if r.sequenceTable != "" && HasWordPrefix(w, "INSERT", "INTO") {
		into, _ := TableRefAt(w, stmt.SourceWords, 2)
		name := TableNameOf(r.dialect, into)
		return !name.IsZero() && name.Last() == r.sequenceTable
	}
	if HasWordPrefix(w, "ALTER", "TOPIC") {
		return true
	}
	if !HasWordPrefix(w, "ALTER", "TABLE") {
		return false
	}
	starts := ClauseStarts(w)
	if len(starts) == 0 {
		return false
	}
	for _, i := range starts {
		if i+1 >= len(w) {
			return false
		}
		changefeed := (w[i] == "ADD" || w[i] == "DROP") && w[i+1] == "CHANGEFEED"
		if !changefeed && (w[i] != "ALTER" || w[i+1] != "INDEX") {
			return false
		}
	}
	return true
}

// tableCopy is an INSERT INTO ... SELECT ... FROM that copies every row of one
// table.
type tableCopy struct {
	rebuildColumnNames
	into, from TableReference
	// alias is the name the SELECT gives the copied table, folded; empty when
	// it gives none.
	alias string
	// columns are the columns the INSERT fills, folded, in order: those it
	// names, or, where it names none, those the scratch table's CREATE TABLE
	// declares. Empty where neither can be read.
	columns []string
	// carries holds, for each item of the SELECT list, the column of the
	// copied table, folded, whose every value the item writes, and "" for an
	// item that writes anything else.
	carries []string
	// star reports a SELECT * with no column list, which writes the old
	// table's columns into the scratch table's by position.
	star bool
}

// tableCopyOf reads a statement that copies every row of one table into
// another: `INSERT INTO s [(columns)] SELECT ... FROM t [[AS] alias]`, with
// nothing after the table but its alias, so no WHERE, join, grouping or limit
// leaves a row behind, and no DISTINCT folds two rows into one.
func tableCopyOf(dialect string, stmt *lintext.Statement) (tableCopy, bool) {
	w := stmt.Words
	if !HasWordPrefix(w, "INSERT", "INTO") {
		return tableCopy{}, false
	}
	into, j := TableRefAt(w, stmt.SourceWords, 2)
	if into.Normalized == "" {
		return tableCopy{}, false
	}
	copied := tableCopy{rebuildColumnNames: rebuildColumnNames(nameReadings.Get(dialect).asciiColumns), into: into}
	copied.columns, j = copied.copyColumns(stmt, j)
	if j >= len(w) || w[j] != "SELECT" || (j+1 < len(w) && (w[j+1] == "DISTINCT" || w[j+1] == "ALL")) {
		return tableCopy{}, false
	}
	copied.star = len(copied.columns) == 0 && j+2 < len(w) && w[j+1] == "*" && w[j+2] == "FROM"
	from, ok := copiedTable(stmt, j+1)
	if !ok {
		return tableCopy{}, false
	}
	copied.from, copied.alias = from.table, from.alias
	for _, item := range selectItems(w, j+1, from.at) {
		copied.carries = append(copied.carries, copied.carried(stmt, item[0], item[1]))
	}
	return copied, true
}

// copyColumns reads the column list an INSERT names at w[j], folded, and
// returns the index past it. A statement that names none returns none.
func (c tableCopy) copyColumns(stmt *lintext.Statement, j int) ([]string, int) {
	w := stmt.Words
	if j >= len(w) || w[j] != "(" {
		return nil, j
	}
	var columns []string
	for j++; j < len(w) && w[j] != ")"; j++ {
		if w[j] != "," {
			column, next, ok := IdentifierAt(w, stmt.SourceWords, j)
			if !ok {
				return nil, j
			}
			columns = append(columns, c.sqlColumn(column))
			j = next - 1
		}
	}
	return columns, j + 1
}

// createdColumns reads the names a CREATE TABLE declares, in order.
func (c tableCopy) createdColumns(stmt *lintext.Statement) []string {
	elements, ok := tableElements(stmt)
	if !ok {
		return nil
	}
	var columns []string
	for _, element := range elements {
		column, _, ok := tableElementColumn(stmt, element[0])
		if !ok {
			return nil
		}
		if column.Normalized != "" {
			columns = append(columns, c.sqlColumn(column))
		}
	}
	return columns
}

// rebuildColumnNames applies either ASCII-only folding or the legacy
// normalization to each column spelling used by a rebuild.
type rebuildColumnNames bool

func (n rebuildColumnNames) sqlColumn(ref TableReference) string {
	if n {
		name, _ := unquoteName(ref.Name)
		return identifier.FoldLower.Apply(name)
	}
	return ref.Normalized
}

func (n rebuildColumnNames) storedColumn(name string) string {
	if n {
		return identifier.FoldLower.Apply(name)
	}
	return NormalizeIdent(name)
}

// ColumnDefinition is one column a CREATE TABLE statement declares.
type ColumnDefinition struct {
	// Column is the column's name, as written and folded.
	Column TableReference
	// NotNull reports a NOT NULL constraint in the definition, and Default a
	// DEFAULT clause; neither counts words inside parentheses, so a CHECK
	// (c IS NOT NULL) is not a NOT NULL constraint.
	NotNull, Default bool
}

// CreatedColumnDefinitions reads the columns a CREATE TABLE statement
// declares, in order. It returns none where the body cannot be read, as
// createdColumns does.
func CreatedColumnDefinitions(stmt *lintext.Statement) []ColumnDefinition {
	elements, ok := tableElements(stmt)
	if !ok {
		return nil
	}
	w := stmt.Words
	var definitions []ColumnDefinition
	for _, element := range elements {
		name, next, ok := tableElementColumn(stmt, element[0])
		if !ok || element[0] >= element[1] {
			return nil
		}
		if name.Normalized == "" {
			continue
		}
		definition := ColumnDefinition{Column: name}
		depth := 0
		for k := next; k < element[1]; k++ {
			switch {
			case w[k] == "(":
				depth++
			case w[k] == ")":
				depth--
			case depth == 0 && w[k] == "DEFAULT":
				definition.Default = true
			case depth == 0 && w[k] == "NOT" && k+1 < element[1] && w[k+1] == "NULL":
				definition.NotNull = true
			}
		}
		definitions = append(definitions, definition)
	}
	return definitions
}

// tableElements returns the [start, end) word spans of the elements of a
// CREATE TABLE body, and false where the statement has no body to read.
func tableElements(stmt *lintext.Statement) ([][2]int, bool) {
	w := stmt.Words
	_, open := createdTableAt(w, stmt.SourceWords)
	if open == 0 || open >= len(w) || w[open] != "(" {
		return nil, false
	}
	var elements [][2]int
	depth, start := 0, open+1
	for k := open; k < len(w); k++ {
		switch w[k] {
		case "(":
			depth++
		case ")":
			depth--
			if depth == 0 {
				return append(elements, [2]int{start, k}), true
			}
		case ",":
			if depth == 1 {
				elements = append(elements, [2]int{start, k})
				start = k + 1
			}
		}
	}
	return nil, false
}

// tableElementColumn reads the CREATE TABLE element at w[k]: the column it
// declares, folded, or "" for a table constraint. It reports false for an
// element that starts with no name.
func tableElementColumn(stmt *lintext.Statement, k int) (TableReference, int, bool) {
	w := stmt.Words
	if k >= len(w) {
		return TableReference{}, k, false
	}
	switch w[k] {
	case "CONSTRAINT", "PRIMARY", "FOREIGN", "CHECK", "UNIQUE", "EXCLUDE",
		"PERIOD", "INDEX", "KEY", "FULLTEXT", "SPATIAL":
		return TableReference{}, k, true
	}
	return IdentifierAt(w, stmt.SourceWords, k)
}

// copySource is the table a copy's SELECT reads, folded, the alias it gives
// it, and where its FROM is.
type copySource struct {
	table TableReference
	alias string
	at    int
}

// copiedTable reads the table the SELECT from w[j] on reads: the one after
// its FROM, outside any parentheses, with nothing after it but an alias.
func copiedTable(stmt *lintext.Statement, j int) (copySource, bool) {
	w := stmt.Words
	depth := 0
	for ; j < len(w); j++ {
		switch {
		case w[j] == "(":
			depth++
		case w[j] == ")":
			depth--
		case depth == 0 && w[j] == "FROM":
			from, next := TableRefAt(w, stmt.SourceWords, j+1)
			alias, end := tableAlias(stmt, next)
			return copySource{table: from, alias: alias, at: j}, from.Normalized != "" && end == len(w)
		}
	}
	return copySource{}, false
}

// tableAlias reads the alias `[AS] name` at w[j], folded, and returns it and
// the index past it, or no alias and j where there is none. ClickHouse's
// FINAL is not an alias: it folds the rows a key holds twice into one.
func tableAlias(stmt *lintext.Statement, j int) (string, int) {
	w := stmt.Words
	k := j
	if k < len(w) && w[k] == "AS" {
		k++
	}
	if k == j && k < len(w) && (w[k] == "FINAL" || notAnAlias(w[k])) {
		return "", j
	}
	alias, next, ok := IdentifierAt(w, stmt.SourceWords, k)
	if !ok {
		return "", j
	}
	return alias.Normalized, next
}

// notAnAlias reports whether a bare word, read where an alias may stand, is an
// operator or a clause instead: `label ISNULL` is the expression
// `label IS NULL`, which writes 0 or 1 where the value was, and `users WHERE`
// opens a clause. A quoted word is always a name.
func notAnAlias(word string) bool {
	switch word {
	case "ISNULL", "NOTNULL", "COLLATE", "ESCAPE",
		"WHERE", "GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH",
		"UNION", "EXCEPT", "INTERSECT", "RETURNING",
		"NATURAL", "JOIN", "LEFT", "RIGHT", "INNER", "OUTER", "CROSS", "FULL", "ON", "USING":
		return true
	}
	return false
}

// selectItems splits the SELECT list w[j:end] at its top-level commas, as
// [start, end) index pairs.
func selectItems(w []string, j, end int) [][2]int {
	var items [][2]int
	depth := 0
	for k, start := j, j; k <= end; k++ {
		switch {
		case k == end || (depth == 0 && w[k] == ","):
			items = append(items, [2]int{start, k})
			start = k + 1
		case w[k] == "(":
			depth++
		case w[k] == ")":
			depth--
		}
	}
	return items
}

// carried reads the item w[start:end] of the copy's SELECT list and returns
// the column of the copied table, folded, whose every value it writes: the
// column itself, bare or qualified by the table or its alias, or the column
// passed through IFNULL or COALESCE, which replace a NULL and nothing else.
// The item's own alias does not matter, since the INSERT pairs items with its
// columns by position. Any other item returns "": NULL, a constant, an
// expression, and a CAST too, which can turn a value it cannot convert into
// another one.
//
// A name compares as the copy's column list compares with the old table's
// columns.
func (c tableCopy) carried(stmt *lintext.Statement, start, end int) string {
	// The item's words alone, so that nothing read here runs into the next
	// item or past the FROM.
	item := stmt.Words[:end]
	var column string
	var next int
	if start+1 < end && (item[start] == "IFNULL" || item[start] == "COALESCE") && item[start+1] == "(" {
		column, next = c.firstArgument(item, stmt.SourceWords, start+1)
	} else {
		column, next = c.columnAt(item, stmt.SourceWords, start)
	}
	if column == "" || !itemAlias(item, stmt.SourceWords, next) {
		return ""
	}
	return column
}

// firstArgument reads a column of the copied table as the first argument of
// the call whose parenthesis is w[open], and returns it and the index past
// the call.
func (c tableCopy) firstArgument(w, sourceWords []string, open int) (string, int) {
	column, next := c.columnAt(w, sourceWords, open+1)
	closing := closingParenthesis(w, open)
	if column == "" || closing == len(w) || next > closing || (next < closing && w[next] != ",") {
		return "", open
	}
	return column, closing + 1
}

// columnAt reads a column of the copied table at w[k], bare or qualified by
// the table or its alias, and returns it, folded, and the index past it; ""
// where the words there are anything else.
func (c tableCopy) columnAt(w, sourceWords []string, k int) (string, int) {
	var qualifiers []string
	for {
		if k >= len(w) || !columnWord(w[k]) {
			return "", k
		}
		part, next, ok := IdentifierAt(w, sourceWords, k)
		if !ok {
			return "", k
		}
		if next >= len(w) || w[next] != "." {
			if len(qualifiers) > 0 && !c.names(strings.Join(qualifiers, ".")) {
				return "", next
			}
			return c.sqlColumn(part), next
		}
		qualifiers = append(qualifiers, part.Normalized)
		k = next + 1
	}
}

// columnWord reports whether a word in a SELECT list can name a column: not
// a number, and not a bare word the SQL standard reads as a value, such as
// NULL, CURRENT_TIMESTAMP or USER. A quoted word always can.
func columnWord(word string) bool {
	switch word {
	case "NULL", "TRUE", "FALSE",
		"CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP", "LOCALTIME", "LOCALTIMESTAMP",
		"USER", "CURRENT_USER", "SESSION_USER", "SYSTEM_USER", "CURRENT_ROLE":
		return false
	}
	r, _ := utf8.DecodeRuneInString(word)
	return !unicode.IsDigit(r)
}

// names reports whether a column's qualifier names the copied table: its
// alias where the SELECT gives it one, and the table otherwise.
func (c tableCopy) names(qualifier string) bool {
	if c.alias != "" {
		return qualifier == c.alias
	}
	return sameTableRef(qualifier, c.from.Normalized)
}

// itemAlias reports whether the words of an item from w[k] on are nothing or
// the item's alias: `AS name` or a bare name that is no operator.
func itemAlias(w, sourceWords []string, k int) bool {
	if k >= len(w) {
		return k == len(w)
	}
	if w[k] == "AS" {
		k++
	} else if notAnAlias(w[k]) {
		return false
	}
	_, next, ok := IdentifierAt(w, sourceWords, k)
	return ok && next == len(w)
}

// kept returns the columns the INSERT names, folded, that receive every value
// of the copied table's column of the same name. A SELECT list of another
// length than the column list keeps none, since the statement fails.
func (c tableCopy) kept() []string {
	if len(c.carries) != len(c.columns) {
		return nil
	}
	var kept []string
	for i, column := range c.columns {
		if c.carries[i] == column {
			kept = append(kept, column)
		}
	}
	return kept
}

// starKept returns the columns a SELECT * copy keeps: those the scratch table
// declares in the place where the old table, as known spells it, holds the
// column of the same name, since the copy pairs them by position. A scratch
// table of another width keeps none, since the statement fails.
func (c tableCopy) starKept(known []string) []string {
	if len(known) != len(c.columns) {
		return nil
	}
	var kept []string
	for i, column := range c.columns {
		if c.storedColumn(known[i]) == column {
			kept = append(kept, column)
		}
	}
	return kept
}

// lost returns the old table's columns, as known spells them, whose values
// the copy does not write into the column of the same name.
func (c tableCopy) lost(known []string) []string {
	kept := c.kept()
	if c.star {
		kept = c.starKept(known)
	}
	var lost []string
	for _, column := range known {
		if !slices.Contains(kept, c.storedColumn(column)) {
			lost = append(lost, column)
		}
	}
	return lost
}

// copyLoses reports whether the copy may leave a value of the old table
// behind. Where the old table's columns are known, that is a column the copy
// loses. Where they are not, it is any column the copy fills from something
// other than itself, since it may be one the old table holds, and a copy
// whose columns cannot be read. A SELECT * is one of those: its item names no
// column, and only the old table's order says which of its columns lands
// where.
func copyLoses(index int, copied tableCopy, columns Columns) bool {
	if columns != nil {
		if known, ok := columns(index, copied.from.Normalized); ok {
			return len(copied.lost(known)) > 0
		}
	}
	return len(copied.columns) == 0 || len(copied.kept()) < len(copied.columns)
}

// singleDroppedTable reads a DROP TABLE of one table.
func singleDroppedTable(stmt *lintext.Statement) (TableReference, bool) {
	if !HasWordPrefix(stmt.Words, "DROP", "TABLE") {
		return TableReference{}, false
	}
	tables, complete := DroppedTables(stmt.Words, stmt.SourceWords)
	if !complete || len(tables) != 1 {
		return TableReference{}, false
	}
	return tables[0], true
}

// tableRenameOf reads `ALTER TABLE from RENAME TO to`, the one clause of its
// statement.
func tableRenameOf(stmt *lintext.Statement) (from, to TableReference, ok bool) {
	w := stmt.Words
	if !HasWordPrefix(w, "ALTER", "TABLE") {
		return TableReference{}, TableReference{}, false
	}
	table, j := TableRefAt(w, stmt.SourceWords, SkipIfExists(w, 2))
	if table.Normalized == "" || j+1 >= len(w) || w[j] != "RENAME" || w[j+1] != "TO" {
		return TableReference{}, TableReference{}, false
	}
	target, next := TableRefAt(w, stmt.SourceWords, j+2)
	if target.Normalized == "" || next != len(w) {
		return TableReference{}, TableReference{}, false
	}
	return table, target, true
}

// sameTableRef matches a folded name with a possibly abbreviated qualifier.
func sameTableRef(a, b string) bool {
	return RefersToCreated(map[string]bool{b: true}, a)
}

// A successful INSERT SELECT can leave rows behind when the destination
// ignores a constraint violation or replaces the row already copied.
func skipsConflictingRows(words []string) bool {
	for i := range words {
		if HasWordPrefix(words[i:], "ON", "CONFLICT", "IGNORE") || HasWordPrefix(words[i:], "ON", "CONFLICT", "REPLACE") {
			return true
		}
	}
	return false
}
