package lint

import (
	"math"
	"slices"
	"strings"

	"ptah.run/internal/lintkit"
)

// ownTables says where in a file a name means a table the file itself made, so
// nothing the table holds was there before the file ran. Every rule that passes
// over such a table asks [File.ownsTable], and none keeps a list of its own.
//
// It follows the name and not the statement that made the table: a RENAME, an
// EXCHANGE TABLES or a SET SCHEMA gives the name to another table, which may
// hold rows from before.
type ownTables struct {
	// spans are the stretches of the file, by the last part of the name.
	spans map[string][]ownSpan
}

// ownSpan is a stretch of a file in which name means a table the file made:
// the statements after the one at after, up to and with the one at until.
type ownSpan struct {
	name      lintkit.TableName
	temporary bool
	// created says that a CREATE TABLE gave the table its name, and not a
	// rename.
	created bool
	after   int
	until   int
	// bareUntil is until for a name without a schema.
	bareUntil int
	// makers are the statements that made the table and moved it to name. One
	// in a branch may not have run where a later statement does.
	makers []int
}

// ownsTable reports whether ref, a table the statement at index names, holds
// nothing from before the file ran: a table the file made, a temporary table,
// or a table variable.
func (f *File) ownsTable(index int, ref lintkit.TableReference) bool {
	name := lintkit.TableNameOf(f.dialect, ref)
	switch {
	case name.IsZero() || f.Statements[index].partial:
		return false
	case name.Variable() || name.Temporary():
		return true
	}
	if f.own == nil {
		f.own = ownTablesOf(f)
	}
	_, owned := f.own.at(f, index, name)
	return owned
}

// introducesName reports whether the file created a table under the name ref
// carries before the statement at index runs. No client read that name before
// the file ran, whatever table it means by now: a rebuild that swaps its copy in
// leaves the old table under the name of the copy.
func (f *File) introducesName(index int, ref lintkit.TableReference) bool {
	if f.ownsTable(index, ref) {
		return true
	}
	if f.own == nil {
		return false
	}
	_, introduced := f.own.find(lintkit.TableNameOf(f.dialect, ref), func(span *ownSpan) bool {
		return span.created && span.after < index
	}, f, index)
	return introduced
}

// at returns the span that covers name where the statement at index runs. A
// statement that renames tables asks again behind each name it moved, and gets
// what the name means by then.
func (t *ownTables) at(file *File, index int, name lintkit.TableName) (*ownSpan, bool) {
	return t.find(name, func(span *ownSpan) bool { return span.after < index && index <= span.last(name) }, file, index)
}

// now is [ownTables.at] behind what the statement at index did so far.
func (t *ownTables) now(file *File, index int, name lintkit.TableName) (*ownSpan, bool) {
	return t.find(name, func(span *ownSpan) bool { return index < span.last(name) }, file, index)
}

// find returns the span that covers holds for, among those that mean name in
// every run of the statement at index.
func (t *ownTables) find(name lintkit.TableName, covers func(*ownSpan) bool, file *File, index int) (*ownSpan, bool) {
	if name.IsZero() {
		return nil, false
	}
	spans := t.spans[name.Last()]
	at := slices.IndexFunc(spans, func(span ownSpan) bool {
		return covers(&span) && span.reachedBy(name) && !slices.ContainsFunc(span.makers, func(maker int) bool {
			return maker != index && !file.Statements[maker].runsWith(&file.Statements[index])
		})
	})
	if at < 0 {
		return nil, false
	}
	return &spans[at], true
}

// last is the last statement in which name means the table.
func (s *ownSpan) last(name lintkit.TableName) int {
	if name.Qualified() {
		return s.until
	}
	return min(s.until, s.bareUntil)
}

// reachedBy reports whether a statement that names name reaches the table. A
// temporary one hides a table of the schema from a bare name alone, or from the
// qualified name MySQL creates it under.
func (s *ownSpan) reachedBy(name lintkit.TableName) bool {
	return s.name.Same(name) && (!s.temporary || !name.Qualified() || name.Temporary() || s.name.Qualified())
}

// ownTablesOf reads the statements of file in order.
func ownTablesOf(file *File) *ownTables {
	tables := &ownTables{spans: make(map[string][]ownSpan)}
	rebuilds := fileRebuilds(file)
	for i := range file.Statements {
		stmt := &file.Statements[i]
		if len(stmt.Words) == 0 {
			continue
		}
		tables.read(file, i, rebuilds.Renames[i])
	}
	return tables
}

// read follows what the statement at index does to the names of tables. swaps
// marks a rename that is a step of a rebuild: the copy it moves into place
// holds the rows of the table the rebuild drops, so it is not the file's own.
func (t *ownTables) read(file *File, index int, swaps bool) {
	stmt := &file.Statements[index]
	w := stmt.Words
	if stmt.partial {
		if renames(w) {
			t.forgetAll(index)
		}
		return
	}
	switch w[0] {
	case "CREATE", "REPLACE":
		t.create(file, index)
	case "SELECT", "WITH":
		// In a block SELECT ... INTO sets a variable.
		if !stmt.carried {
			name, temporary := selectedInto(file.dialect, stmt)
			t.open(ownSpan{name: name, temporary: temporary, created: true, after: index, makers: []int{index}})
		}
	case "DROP":
		t.drop(file, index)
	case "RENAME", "ALTER", "EXEC", "EXECUTE", "SP_RENAME":
		t.move(file, index, swaps)
	case "EXCHANGE":
		if a, b, ok := exchangedTables(w, stmt.sourceWords); ok {
			t.exchange(file, index, a, b)
		}
	}
	if movesSessionSchema(w) {
		t.forgetUnqualified(index)
	}
}

// create opens a span for the table a statement surely makes: a CREATE TABLE
// where the table is not there yet, and a statement that replaces a table.
func (t *ownTables) create(file *File, index int) {
	stmt := &file.Statements[index]
	if ref, replaces := replacedTableRef(stmt.Words, stmt.sourceWords); replaces {
		t.open(ownSpan{name: lintkit.TableNameOf(file.dialect, ref), after: index, makers: []int{index}})
		return
	}
	name := lintkit.TableNameOf(file.dialect, lintkit.CreatedTable(stmt.Words, stmt.sourceWords))
	if name.IsZero() {
		return
	}
	switch {
	case lintkit.CreatesTemporaryTable(file.dialect, stmt.Words, name):
		if !file.NoTransaction || !lintkit.HasWordSeq(stmt.Words, "ON", "COMMIT", "DROP") {
			t.open(ownSpan{name: name, temporary: true, created: true, after: index, makers: []int{index}})
		}
	case createsAbsentTable(file, index):
		t.open(ownSpan{name: name, created: true, after: index})
	case !lintkit.CreatesTableIfNotExists(stmt.Words):
		t.open(ownSpan{name: name, created: true, after: index, makers: []int{index}})
	}
}

// open adds span, which lasts to the end of the file until a later statement
// ends it.
func (t *ownTables) open(span ownSpan) {
	if span.name.IsZero() {
		return
	}
	span.until, span.bareUntil = math.MaxInt, math.MaxInt
	t.spans[span.name.Last()] = append(t.spans[span.name.Last()], span)
}

// drop ends the span of each temporary table the statement at index drops: the
// name means the table of the schema again. The name of any other table the
// file made stays its own, since the drop leaves no table under it.
func (t *ownTables) drop(file *File, index int) {
	stmt := &file.Statements[index]
	w, source := stmt.Words, stmt.sourceWords
	if lintkit.HasWordPrefix(w, "DROP", "TEMPORARY") {
		w, source = w[1:], source[1:]
	}
	if len(w) < 2 || w[1] != "TABLE" {
		return
	}
	dropped, _ := lintkit.DroppedTables(w, source)
	for _, ref := range dropped {
		name := lintkit.TableNameOf(file.dialect, ref)
		spans := t.spans[name.Last()]
		for i := range spans {
			if spans[i].temporary && spans[i].reachedBy(name) {
				spans[i].until = min(spans[i].until, index)
			}
		}
	}
}

// selectedInto is the table a SELECT ... INTO makes, which fails where the table
// is there, and whether it is a temporary one.
func selectedInto(dialect string, stmt *Statement) (name lintkit.TableName, temporary bool) {
	depth := 0
	for at, word := range stmt.Words {
		switch word {
		case "(":
			depth++
		case ")":
			depth--
		case "INSERT", "MERGE":
			if depth == 0 {
				return name, false
			}
		case "INTO":
			if depth == 0 {
				named := skipWords(stmt.Words, at+1, "TEMPORARY", "TEMP", "UNLOGGED", "TABLE")
				table, _ := lintkit.TableRefAt(stmt.Words, stmt.sourceWords, named)
				return lintkit.TableNameOf(dialect, table), named > at+1 && strings.HasPrefix(stmt.Words[at+1], "TEMP")
			}
		}
	}
	return name, false
}

// skipWords returns the first index from at whose word is none of words.
func skipWords(w []string, at int, words ...string) int {
	for at < len(w) && slices.Contains(words, w[at]) {
		at++
	}
	return at
}

// tableMove is one table a statement gives another name.
type tableMove struct{ from, to lintkit.TableName }

// move follows each table the statement at index renames or moves to another
// schema, in the order the statement writes them.
func (t *ownTables) move(file *File, index int, swaps bool) {
	stmt := &file.Statements[index]
	moves, read := tableMoves(file.dialect, stmt)
	if !read {
		t.forgetAll(index)
		return
	}
	for _, move := range moves {
		var makers []int
		span, owned := t.now(file, index, move.from)
		temporary := owned && span.temporary
		if owned {
			makers = append(slices.Clone(span.makers), index)
		}
		t.end(index, move.from)
		t.end(index, move.to)
		if owned && !swaps {
			t.open(ownSpan{name: move.to, temporary: temporary, after: index, makers: makers})
		}
	}
	if attached, parent, ok := attachedPartition(file.dialect, stmt); ok {
		if _, owned := t.at(file, index, attached); !owned {
			t.end(index, parent)
		}
	}
}

// end stops every span name reaches at the statement at index.
func (t *ownTables) end(index int, name lintkit.TableName) {
	if name.IsZero() {
		return
	}
	spans := t.spans[name.Last()]
	for i := range spans {
		if spans[i].reachedBy(name) {
			spans[i].until = min(spans[i].until, index)
		}
	}
}

// exchange follows ClickHouse's EXCHANGE TABLES. A rebuild there creates its
// copy, fills it and swaps it in, so the DROP TABLE that ends it names the old
// table and its rows.
func (t *ownTables) exchange(file *File, index int, a, b lintkit.TableReference) {
	first, second := lintkit.TableNameOf(file.dialect, a), lintkit.TableNameOf(file.dialect, b)
	_, ownsFirst := t.at(file, index, first)
	_, ownsSecond := t.at(file, index, second)
	t.end(index, first)
	t.end(index, second)
	if ownsFirst {
		t.open(ownSpan{name: second, after: index, makers: []int{index}})
	}
	if ownsSecond {
		t.open(ownSpan{name: first, after: index, makers: []int{index}})
	}
}

// forgetUnqualified ends what each name without a schema means, behind a
// statement that changes the schema such a name is looked up in.
func (t *ownTables) forgetUnqualified(index int) {
	for _, spans := range t.spans {
		for i := range spans {
			if !spans[i].temporary {
				spans[i].bareUntil = min(spans[i].bareUntil, index)
			}
		}
	}
}

// forgetAll ends every span.
func (t *ownTables) forgetAll(index int) {
	for _, spans := range t.spans {
		for i := range spans {
			spans[i].until = min(spans[i].until, index)
		}
	}
}

// movesSessionSchema reports a statement that changes the schema or the
// database a name without one is looked up in.
func movesSessionSchema(w []string) bool {
	switch w[0] {
	case "USE":
		return true
	case "SET", "RESET":
		return lintkit.ContainsWord(w, "SEARCH_PATH") || lintkit.HasWordPrefix(w, "SET", "SCHEMA")
	case "ALTER":
		return lintkit.HasWordPrefix(w, "ALTER", "SESSION") && lintkit.ContainsWord(w, "CURRENT_SCHEMA")
	case "SELECT":
		return lintkit.ContainsWord(w, "SET_CONFIG")
	default:
		return false
	}
}

// tableMoves reads the tables stmt gives another name or another schema. It
// reports false for a statement that may do so and was not read.
func tableMoves(dialect string, stmt *Statement) ([]tableMove, bool) {
	w, source := stmt.Words, stmt.sourceWords
	switch {
	case lintkit.ContainsWord(w, "SP_RENAME"):
		return procedureRename(dialect, w)
	case w[0] == "EXEC" || w[0] == "EXECUTE":
		return nil, true
	case lintkit.HasWordPrefix(w, "RENAME", "TABLE"):
		return renamedPairs(dialect, w, source, 2)
	case w[0] == "RENAME":
		// Oracle's RENAME a TO b, and ClickHouse's RENAME DATABASE and
		// RENAME DICTIONARY, whose second word reads as no table there.
		return renamedPairs(dialect, w, source, 1)
	case lintkit.IsAlterTable(w):
		return alteredTableMoves(dialect, stmt)
	case lintkit.HasWordPrefix(w, "ALTER", "SCHEMA") && lintkit.ContainsWord(w, "TRANSFER"):
		return transferredTable(dialect, w, source)
	default:
		// ALTER SCHEMA a RENAME TO b moves every table of the schema.
		return nil, !lintkit.HasWordPrefix(w, "ALTER", "SCHEMA") && !lintkit.HasWordPrefix(w, "ALTER", "DATABASE") || !renames(w)
	}
}

// renamedPairs reads `a TO b [, c TO d]` at at.
func renamedPairs(dialect string, w, source []string, at int) ([]tableMove, bool) {
	var moves []tableMove
	for {
		from, next := lintkit.TableRefAt(w, source, lintkit.SkipIfExists(w, at))
		if from.Normalized == "" || next >= len(w) || w[next] != "TO" && w[next] != "AS" {
			return nil, false
		}
		to, after := lintkit.TableRefAt(w, source, next+1)
		if to.Normalized == "" {
			return nil, false
		}
		moves = append(moves, tableMove{from: lintkit.TableNameOf(dialect, from), to: lintkit.TableNameOf(dialect, to)})
		if after >= len(w) || w[after] != "," {
			return moves, true
		}
		at = after + 1
	}
}

// alteredTableMoves reads the RENAME [TO | AS] and SET SCHEMA clauses of an
// ALTER TABLE.
func alteredTableMoves(dialect string, stmt *Statement) ([]tableMove, bool) {
	w, source := stmt.Words, stmt.sourceWords
	table := lintkit.TableNameOf(dialect, lintkit.AlterTableReference(w, source))
	var moves []tableMove
	for _, at := range lintkit.ClauseStarts(w) {
		clause := w[at:lintkit.ClauseEnd(w, at)]
		switch {
		case lintkit.HasWordPrefix(clause, "SET", "SCHEMA") && len(clause) > 2:
			schema, _ := lintkit.TableRefAt(w, source, at+2)
			moves = append(moves, tableMove{from: table, to: table.InSchema(lintkit.TableNameOf(dialect, schema))})
			continue
		case !lintkit.HasWordPrefix(clause, "RENAME") || len(clause) < 2:
			continue
		case slices.Contains([]string{"INDEX", "KEY", "CONSTRAINT", "COLUMN", "PARTITION"}, clause[1]):
			continue
		}
		target := at + 1
		if clause[1] == "TO" || clause[1] == "AS" {
			target++
		} else if len(clause) > 3 {
			// RENAME a TO b renames a column.
			continue
		}
		to, _ := lintkit.TableRefAt(w, source, target)
		if table.IsZero() || to.Normalized == "" {
			return nil, false
		}
		moves = append(moves, tableMove{from: table, to: table.Renamed(lintkit.TableNameOf(dialect, to))})
	}
	return moves, true
}

// procedureRename reads SQL Server's sp_rename 'a', 'b' [, 'OBJECT'].
func procedureRename(dialect string, w []string) ([]tableMove, bool) {
	var arguments []string
	for _, word := range w[slices.Index(w, "SP_RENAME")+1:] {
		switch {
		case lintkit.StringLiteral(word):
			arguments = append(arguments, strings.ReplaceAll(word[1:len(word)-1], "''", "'"))
		case word != "," && word != ";" && word != "N" && word != "GO":
			return nil, false
		}
	}
	switch {
	case len(arguments) == 3 && !strings.EqualFold(arguments[2], "OBJECT"):
		return nil, true
	case len(arguments) < 2:
		return nil, false
	}
	from := lintkit.TableNameOf(dialect, lintkit.TableReference{Name: arguments[0], Normalized: arguments[0]})
	to := lintkit.TableNameOf(dialect, lintkit.TableReference{Name: "[" + arguments[1] + "]", Normalized: arguments[1]})
	return []tableMove{{from: from, to: from.Renamed(to)}}, true
}

// transferredTable reads SQL Server's ALTER SCHEMA s TRANSFER [OBJECT ::] t.
func transferredTable(dialect string, w, source []string) ([]tableMove, bool) {
	schema, _ := lintkit.TableRefAt(w, source, 2)
	at := slices.Index(w, "TRANSFER") + 1
	if colons := slices.Index(w[at:], ":"); colons >= 0 {
		for at += colons; at < len(w) && w[at] == ":"; at++ {
		}
	}
	table, _ := lintkit.TableRefAt(w, source, at)
	if schema.Normalized == "" || table.Normalized == "" {
		return nil, false
	}
	from := lintkit.TableNameOf(dialect, table)
	return []tableMove{{from: from, to: from.InSchema(lintkit.TableNameOf(dialect, schema))}}, true
}

// attachedPartition reads PostgreSQL's ALTER TABLE parent ATTACH PARTITION t.
// ClickHouse's ATTACH PARTITION names no table, or copies one with FROM.
func attachedPartition(dialect string, stmt *Statement) (attached, parent lintkit.TableName, ok bool) {
	w := stmt.Words
	if !lintkit.IsAlterTable(w) {
		return attached, parent, false
	}
	for _, at := range lintkit.ClauseStarts(w) {
		if !lintkit.HasWordPrefix(w[at:], "ATTACH", "PARTITION") {
			continue
		}
		table, next := lintkit.TableRefAt(w, stmt.sourceWords, at+2)
		if next < len(w) && (w[next] == "FOR" || w[next] == "DEFAULT") {
			return lintkit.TableNameOf(dialect, table),
				lintkit.TableNameOf(dialect, lintkit.AlterTableReference(w, stmt.sourceWords)), true
		}
	}
	return attached, parent, false
}
