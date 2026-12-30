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
	// swaps are the renames that are a step of a rebuild: the copy such a one
	// moves into place holds the rows of the table the rebuild drops, so it is
	// not the file's own.
	swaps map[int]bool
	// sessions is, for each statement, where the session looks up a name that
	// leaves out its schema or its database.
	sessions []lintkit.Session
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
	_, owned := f.own.at(f, index, f.own.name(f, index, ref))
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
	_, introduced := f.own.find(f.own.name(f, index, ref), func(span *ownSpan) bool {
		return span.created && span.after < index
	}, f, index)
	return introduced
}

// name is what the statement at index means by ref.
func (t *ownTables) name(file *File, index int, ref lintkit.TableReference) lintkit.TableName {
	return lintkit.TableNameOf(file.dialect, ref).In(t.sessions[index])
}

// at returns the span that covers name where the statement at index runs. A
// statement that renames tables asks again behind each name it moved, and gets
// what the name means by then.
func (t *ownTables) at(file *File, index int, name lintkit.TableName) (*ownSpan, bool) {
	return t.find(name, func(span *ownSpan) bool { return span.after < index && index <= span.until }, file, index)
}

// now is [ownTables.at] behind what the statement at index did so far.
func (t *ownTables) now(file *File, index int, name lintkit.TableName) (*ownSpan, bool) {
	return t.find(name, func(span *ownSpan) bool { return index < span.until }, file, index)
}

// find returns the span that covers holds for, among those that surely mean name
// in every run of the statement at index.
func (t *ownTables) find(name lintkit.TableName, covers func(*ownSpan) bool, file *File, index int) (*ownSpan, bool) {
	if name.IsZero() {
		return nil, false
	}
	spans := t.spans[name.Last()]
	at := slices.IndexFunc(spans, func(span ownSpan) bool {
		return covers(&span) && span.is(name) && !slices.ContainsFunc(span.makers, func(maker int) bool {
			return maker != index && !file.Statements[maker].runsWith(&file.Statements[index])
		})
	})
	if at < 0 {
		return nil, false
	}
	return &spans[at], true
}

// is reports whether a statement that names name surely reaches the table.
func (s *ownSpan) is(name lintkit.TableName) bool {
	if s.temporary {
		return name.IsTemporary(s.name)
	}
	return name.Is(s.name)
}

// mayBe reports whether a statement that names name may reach the table. A
// temporary one hides a table of the schema from a bare name alone, or from the
// qualified name MySQL creates it under.
func (s *ownSpan) mayBe(name lintkit.TableName) bool {
	return s.name.MayBe(name) && (!s.temporary || !name.Qualified() || name.Temporary() || s.name.Qualified())
}

// ownTablesOf reads the statements of file in order.
func ownTablesOf(file *File) *ownTables {
	tables := &ownTables{
		spans:    make(map[string][]ownSpan),
		swaps:    fileRebuilds(file).Renames,
		sessions: lintkit.SessionsOf(file.dialect, file.sessionStart, objectStatements(file)),
	}
	for i := range file.Statements {
		if len(file.Statements[i].Words) > 0 {
			tables.read(file, i)
		}
	}
	return tables
}

// read follows what the statement at index does to the names of tables.
func (t *ownTables) read(file *File, index int) {
	stmt := &file.Statements[index]
	w := stmt.Words
	_, _, renamed := renameCall(stmt)
	if stmt.partial {
		if renamed || renames(w) {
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
			table, temporary := selectedInto(stmt)
			t.open(ownSpan{name: t.name(file, index, table), temporary: temporary, created: true, after: index, makers: []int{index}})
		}
	case "DROP":
		t.drop(file, index)
	case "RENAME", "ALTER":
		t.move(file, index)
	case "EXCHANGE":
		if a, b, ok := lintkit.ExchangedTables(w, stmt.sourceWords); ok {
			t.exchange(file, index, a, b)
		}
	default:
		if renamed {
			t.move(file, index)
		}
	}
	for _, link := range linkedTables(stmt) {
		if _, owned := t.now(file, index, t.name(file, index, link.table)); !owned {
			t.end(index, t.name(file, index, link.parent))
		}
	}
}

// create opens a span for the table a statement surely makes: a CREATE TABLE
// where the table is not there yet, and a statement that replaces a table.
func (t *ownTables) create(file *File, index int) {
	stmt := &file.Statements[index]
	if ref, replaces := replacedTableRef(stmt.Words, stmt.sourceWords); replaces {
		t.open(ownSpan{name: t.name(file, index, ref), after: index, makers: []int{index}})
		return
	}
	name := t.name(file, index, lintkit.CreatedTable(stmt.Words, stmt.sourceWords))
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
	span.until = math.MaxInt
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
		name := t.name(file, index, ref)
		spans := t.spans[name.Last()]
		for i := range spans {
			if spans[i].temporary && spans[i].mayBe(name) {
				spans[i].until = min(spans[i].until, index)
			}
		}
	}
}

// selectedInto is the table a SELECT ... INTO makes, which fails where the table
// is there, and whether it is a temporary one.
func selectedInto(stmt *Statement) (table lintkit.TableReference, temporary bool) {
	depth := 0
	for at, word := range stmt.Words {
		switch word {
		case "(":
			depth++
		case ")":
			depth--
		case "INSERT", "MERGE":
			if depth == 0 {
				return table, false
			}
		case "INTO":
			if depth == 0 {
				named := skipWords(stmt.Words, at+1, "TEMPORARY", "TEMP", "UNLOGGED", "TABLE")
				table, _ = lintkit.TableRefAt(stmt.Words, stmt.sourceWords, named)
				return table, named > at+1 && strings.HasPrefix(stmt.Words[at+1], "TEMP")
			}
		}
	}
	return table, false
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
func (t *ownTables) move(file *File, index int) {
	stmt := &file.Statements[index]
	moves, read := tableMoves(file.dialect, stmt)
	if !read {
		t.forgetAll(index)
		return
	}
	for _, move := range moves {
		var makers []int
		from, to := move.from.In(t.sessions[index]), move.to.In(t.sessions[index])
		span, owned := t.now(file, index, from)
		temporary := owned && span.temporary
		if owned {
			makers = append(slices.Clone(span.makers), index)
		}
		t.end(index, from)
		t.end(index, to)
		if owned && !t.swaps[index] {
			t.open(ownSpan{name: to, temporary: temporary, after: index, makers: makers})
		}
	}
}

// end stops every span name may mean at the statement at index.
func (t *ownTables) end(index int, name lintkit.TableName) {
	if name.IsZero() {
		return
	}
	spans := t.spans[name.Last()]
	for i := range spans {
		if spans[i].mayBe(name) {
			spans[i].until = min(spans[i].until, index)
		}
	}
}

// exchange follows ClickHouse's EXCHANGE TABLES. A rebuild there creates its
// copy, fills it and swaps it in, so the DROP TABLE that ends it names the old
// table and its rows.
func (t *ownTables) exchange(file *File, index int, a, b lintkit.TableReference) {
	first, second := t.name(file, index, a), t.name(file, index, b)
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

// forgetAll ends every span.
func (t *ownTables) forgetAll(index int) {
	for _, spans := range t.spans {
		for i := range spans {
			spans[i].until = min(spans[i].until, index)
		}
	}
}

// tableMoves reads the tables stmt gives another name or another schema. It
// reports false for a statement that may do so and was not read.
func tableMoves(dialect string, stmt *Statement) ([]tableMove, bool) {
	w, source := stmt.Words, stmt.sourceWords
	if arguments, here, ok := renameCall(stmt); ok {
		if !here {
			return nil, false
		}
		return procedureRename(dialect, w[arguments:])
	}
	switch {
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
		case lintkit.HasWordPrefix(clause, "SET", "SCHEMA"):
			schema, _ := lintkit.TableRefAt(w, source, at+2)
			moves = append(moves, tableMove{from: table, to: table.InSchema(lintkit.TableNameOf(dialect, schema))})
			continue
		case !lintkit.HasWordPrefix(clause, "RENAME") || len(clause) < 2:
			continue
		}
		target := at + 1
		if clause[1] == "TO" || clause[1] == "AS" {
			target++
		} else if len(clause) > 3 {
			// RENAME a TO b renames a column, and RENAME INDEX a TO b an index.
			continue
		}
		to, _ := lintkit.TableRefAt(w, source, target)
		if table.IsZero() || to.Normalized == "" {
			return nil, false
		}
		renamed := table.Renamed(lintkit.TableNameOf(dialect, to))
		if renamed.IsZero() {
			return nil, false
		}
		moves = append(moves, tableMove{from: table, to: renamed})
	}
	return moves, true
}

// renameCall reads a call of SQL Server's sp_rename, with or without an EXEC
// and a variable for its status, and returns the index of its arguments. here
// is false where the name starts with a database: the procedure renames an
// object of that one.
func renameCall(stmt *Statement) (arguments int, here, ok bool) {
	w, at := stmt.Words, 0
	if w[0] == "EXEC" || w[0] == "EXECUTE" {
		at++
	}
	if len(w) > at+2 && w[at] == "@" && w[at+2] == "=" {
		at += 3
	}
	// The name may leave parts out, in front of its first one too.
	at = skipWords(w, at, ".")
	procedure, dots := at, 0
	for i := at; i+1 < len(w); i++ {
		if w[i] == "." {
			procedure, dots = i+1, dots+1
		} else if w[i+1] != "." {
			break
		}
	}
	name, next := lintkit.TableRefAt(w, stmt.sourceWords, procedure)
	if !strings.EqualFold(name.Normalized, "sp_rename") {
		return 0, false, false
	}
	return next, dots < 2, true
}

// procedureRename reads the arguments of sp_rename 'a', 'b' [, 'OBJECT'].
func procedureRename(dialect string, w []string) ([]tableMove, bool) {
	var arguments []string
	for _, word := range w {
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
		at = skipWords(w, at+colons, ":")
	}
	table, _ := lintkit.TableRefAt(w, source, at)
	if schema.Normalized == "" || table.Normalized == "" {
		return nil, false
	}
	from := lintkit.TableNameOf(dialect, table)
	return []tableMove{{from: from, to: from.InSchema(lintkit.TableNameOf(dialect, schema))}}, true
}

// tableLink is a table whose rows a statement puts under parent as well, so a
// removal from parent takes them too.
type tableLink struct{ table, parent lintkit.TableReference }

// linkedTables reads PostgreSQL's ALTER TABLE parent ATTACH PARTITION t and
// ALTER TABLE t INHERIT parent, and the UNION = (t, ...) of MySQL's MERGE
// tables. ClickHouse's ATTACH PARTITION names no table, or copies one with FROM.
func linkedTables(stmt *Statement) []tableLink {
	w, source := stmt.Words, stmt.sourceWords
	if !lintkit.IsAlterTable(w) {
		return mergedTables(w, source, lintkit.CreatedTable(w, source))
	}
	altered := lintkit.AlterTableReference(w, source)
	links := mergedTables(w, source, altered)
	for _, at := range lintkit.ClauseStarts(w) {
		switch {
		case lintkit.HasWordPrefix(w[at:], "ATTACH", "PARTITION"):
			table, next := lintkit.TableRefAt(w, source, at+2)
			if next < len(w) && (w[next] == "FOR" || w[next] == "DEFAULT") {
				links = append(links, tableLink{table: table, parent: altered})
			}
		case lintkit.HasWordPrefix(w[at:], "INHERIT"):
			parent, _ := lintkit.TableRefAt(w, source, at+1)
			links = append(links, tableLink{table: altered, parent: parent})
		}
	}
	return links
}

// mergedTables reads the tables that the UNION option gives the table parent.
// The UNION of a query has a query behind its parenthesis, or none.
func mergedTables(w, source []string, parent lintkit.TableReference) []tableLink {
	if parent.Normalized == "" {
		return nil
	}
	var links []tableLink
	for at, word := range w {
		if word != "UNION" {
			continue
		}
		open := skipWords(w, at+1, "=")
		if open >= len(w) || w[open] != "(" {
			continue
		}
		for next := open; next < len(w) && w[next] != ")"; {
			table, after := lintkit.TableRefAt(w, source, next+1)
			if table.Normalized == "" || after >= len(w) || w[after] != "," && w[after] != ")" {
				break
			}
			links = append(links, tableLink{table: table, parent: parent})
			next = after
		}
	}
	return links
}

// emptyTable is stronger than ownership. A query may create a populated
// table and an earlier backfill can introduce duplicates or nulls.
func (f *File) emptyTable(index int, ref lintkit.TableReference) bool {
	if !f.ownsTable(index, ref) {
		return false
	}
	if f.own == nil {
		f.own = ownTablesOf(f)
	}
	span, ok := f.own.at(f, index, f.own.name(f, index, ref))
	if !ok {
		return true
	}
	start := span.after
	if len(span.makers) > 0 {
		start = span.makers[0]
	}
	if lintkit.CreatesTableFromQuery(f.Statements[start].Words) {
		return false
	}
	for n := start + 1; n < index; n++ {
		if writesRows(&f.Statements[n], ref) || n <= span.after && writesAnyRows(f.Statements[n].Words) {
			return false
		}
	}
	return true
}

func writesAnyRows(words []string) bool {
	return slices.ContainsFunc(words, func(w string) bool {
		switch w {
		case "INSERT", "UPDATE", "MERGE", "COPY", "REPLACE", "LOAD", "UPSERT":
			return true
		}
		return false
	})
}

func writesRows(stmt *Statement, table lintkit.TableReference) bool {
	w := stmt.Words
	if len(w) == 0 {
		return false
	}
	switch w[0] {
	case "INSERT", "UPDATE", "MERGE", "COPY", "REPLACE", "UPSERT":
		i := skipWords(w, 1, "INTO", "ONLY", "IGNORE")
		ref, _ := lintkit.TableRefAt(w, stmt.sourceWords, i)
		return ref.Name == "" || lintkit.LastComponent(ref.Normalized) == lintkit.LastComponent(table.Normalized)
	case "WITH", "LOAD":
		return writesAnyRows(w)
	}
	return false
}
