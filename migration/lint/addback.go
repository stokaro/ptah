package lint

import (
	"cmp"
	"slices"
	"strings"
	"unicode"

	"ptah.run/core/lintext"
	"ptah.run/core/platform"
	"ptah.run/internal/lintkit"
	"ptah.run/internal/sqlserverexec"
)

// constraintRef is a constraint an ALTER TABLE clause drops or adds: by its
// normalized name, or as the table's primary key, which the MySQL-family
// DROP PRIMARY KEY names by its kind alone. An added one carries its kind and
// its definition: the normalized columns of a key, whether a unique one is
// NULLS NOT DISTINCT, a CHECK's condition, and what a foreign key
// references. unchecked marks one added without checking the rows the table
// holds: SQL Server's WITH NOCHECK ADD, or PostgreSQL's NOT VALID on a
// foreign key. opaque marks a key whose definition goes on past its column
// list, such as SQL Server's WITH (IGNORE_DUP_KEY = ON), which this reading
// does not compare and which restores nothing.
type constraintRef struct {
	name             string
	primaryKey       bool
	kind             lintext.BaselineConstraintKind
	columns          []string
	nullsNotDistinct bool
	check            string
	foreign          foreignRef
	unchecked        bool
	opaque           bool
}

// foreignRef is what an added foreign key references: the table, as the
// file's tables are keyed ([addBackScope.referencedKey]), its normalized
// columns, the referential actions, normalized by [referentialAction], and
// the MATCH type, normalized by [matchType]. opaque marks a definition with a
// part this reading does not know, such as NOT FOR REPLICATION or a column
// list after SET NULL, which restores nothing.
type foreignRef struct {
	table    string
	columns  []string
	onDelete string
	onUpdate string
	match    string
	opaque   bool
}

// addBackScope is what an add-back is judged against: the state the file
// starts from, and how its table names and the file's meet.
type addBackScope struct {
	state        lintkit.State
	bracketNames bool
	// ownerSchema reports a dialect that reads a referenced table written
	// without a schema in the schema of the table that references it, as
	// MySQL does, rather than in the session's default schema
	// ([descriptor.Schemas.BareReferenceInSessionSchema]).
	ownerSchema bool
	// restrictIsNoAction reports a dialect on which a RESTRICT action means
	// what NO ACTION means ([descriptor.Comparison.RestrictIsNoAction]).
	// MariaDB reports a key declared without an action as RESTRICT, so an
	// add-back that writes none restores it there.
	restrictIsNoAction bool
}

// action is a foreign key action in the spelling [referentialAction] gives
// it, with RESTRICT read as NO ACTION where the dialect treats the two as
// one.
func (s addBackScope) action(spelled string) string {
	normalized := referentialAction(spelled)
	if normalized == "RESTRICT" && s.restrictIsNoAction {
		return ""
	}
	return normalized
}

// addBackScopeOf is the scope a drop of table in file is judged in, the name
// the state files the table under, and whether that name was found. The state
// is the one the run read for the file's version, or else the constraints a
// live database reports ([Options.ConstraintsAtStart]): the apply gate of
// `ptah migrations up` reads the target's for the first pending version,
// which starts from the target as it stands. A live database is read as a
// whole, so a reference is looked up as written, the state resolving one
// without a schema in the connection's default schema. Where neither was read
// the scope holds an empty state and the name is not found.
func addBackScopeOf(file *File, table string) (addBackScope, string, bool) {
	described, known := platform.Lookup(file.dialect)
	scope := addBackScope{
		bracketNames:       !known || described.Lexical.BracketIdentifiers,
		ownerSchema:        known && !described.Schemas.BareReferenceInSessionSchema,
		restrictIsNoAction: known && described.Comparison.RestrictIsNoAction,
	}
	switch {
	case !file.baseline.Unread():
		scope.state = file.baseline
		lookup, resolvable := stateRef(file, table)
		return scope, lookup, resolvable
	case !file.atStart.Unread():
		scope.state = file.atStart
		return scope, table, table != ""
	default:
		return scope, "", false
	}
}

// tableKey is ref, a normalized table reference, as a table of the file and
// a table of the state compare: a reference without a schema is the table
// the server resolves it to, qualified by its schema
// ([lintkit.State.ResolveTable]). So [dbo].[t], dbo.t and t are one table on
// a SQL Server connection that resolves t in dbo. A reference the state
// cannot resolve stays as written, and matches no qualified one.
func (s addBackScope) tableKey(ref string) string {
	if resolved, found := s.state.ResolveTable(ref); found {
		return resolved
	}
	return ref
}

// referencedKey is ref, the table a foreign key of the table owner references,
// keyed as [addBackScope.tableKey] keys it. A reference without a schema is
// in owner's schema where the dialect reads it there.
func (s addBackScope) referencedKey(owner, ref string) string {
	if schema, _, qualified := strings.Cut(owner, "."); s.ownerSchema && qualified && !strings.Contains(ref, ".") {
		ref = schema + "." + ref
	}
	return s.tableKey(ref)
}

// heldReferencedKey is the table held, a foreign key of the state,
// references, keyed as [addBackScope.tableKey] keys it. A row written without
// a schema is in the schema of the read's rows written without one
// ([lintext.Baseline.DefaultSchema]).
func (s addBackScope) heldReferencedKey(held lintext.BaselineConstraint) string {
	table := lintkit.NormalizeIdent(held.ForeignTable)
	schema := cmp.Or(lintkit.NormalizeIdent(held.ForeignSchema), s.state.DefaultSchema())
	if schema == "" {
		return table
	}
	return schema + "." + table
}

// constraintsAddedBack reports whether a later statement of file adds back,
// on the same table, every constraint the statement at index drops: of the
// same name, or a primary key for DROP PRIMARY KEY, of the kind and with the
// definition the starting state holds for it.
//
// A planner writes that shape on purpose. SQL Server refuses ALTER COLUMN
// while a CHECK or a foreign key reads the column, and MySQL refuses a type
// change under a foreign key, so a type change drops the constraint, alters
// the column and adds the constraint back. Nothing is lost: the table holds
// the constraint after the file as before it (stokaro/ptah#7379).
//
// The name alone does not say the constraint came back: a foreign key added
// back as CHECK (1 = 1) under its name leaves orphan rows unchecked. So the
// state must have been read, and must hold the dropped constraint. A primary
// key or a unique constraint comes back on the same columns, a CHECK with the
// same condition, compared with the spaces outside string literals and any
// parentheses around the whole taken out, and a foreign key on the same
// columns, referencing the same table and columns, with the same ON DELETE
// and ON UPDATE actions. A CHECK or a foreign key added back without checking
// the rows the table holds restores only one the state holds unchecked
// ([lintext.BaselineConstraint.NotValid]): over a trusted one it keeps a row
// the file wrote in between that the constraint refuses. Every drop of a run
// that read no state stays reported.
//
// The drop SQL Server writes for a constraint the server named is matched by
// definition ([generatedDropAddedBack]).
//
// No reading of the file can prove that the statements between the drop and
// the add-back run no code a user wrote, so the apply gate verifies each
// add-back this clears on the server before the migration commits
// ([Analysis.AddedBack]).
func constraintsAddedBack(file *File, index int) bool {
	if createdConstraintsOnly(file, index) {
		return true
	}
	_, restored := restoredConstraints(file, index)
	return restored
}

// restoredConstraints returns the constraints the statement at index drops,
// as the starting state holds them, and whether a later statement adds every
// one of them back ([constraintsAddedBack]).
func restoredConstraints(file *File, index int) ([]lintext.BaselineConstraint, bool) {
	stmt := &file.Statements[index]
	if generated, ok := sqlserverexec.ReadGeneratedDrop(stmt.SQL); ok {
		return generatedDropAddedBack(file, index, generated)
	}
	table := lintkit.AlterTableReference(stmt.Words, stmt.sourceWords).Normalized
	scope, lookup, resolvable := addBackScopeOf(file, table)
	drops := droppedConstraints(file.dialect, stmt)
	if table == "" || !resolvable || len(drops) == 0 || cascades(stmt.Words) {
		return nil, false
	}
	var added []constraintRef
	for _, later := range laterAdds(file, index, scope, table) {
		added = append(added, later.add)
	}
	restored := make([]lintext.BaselineConstraint, 0, len(drops))
	for _, drop := range drops {
		held, found := drop.heldIn(scope.state, lookup)
		if !found || !slices.ContainsFunc(added, func(add constraintRef) bool { return drop.addedBackBy(add, held, scope) }) {
			return nil, false
		}
		restored = append(restored, held)
	}
	return restored, true
}

// addedBack returns the constraints the selected up files drop and add back
// ([Analysis.AddedBack]), each with the version of its file.
func addedBack(files []File) []lintext.BaselineConstraint {
	var restored []lintext.BaselineConstraint
	for i := range files {
		file := &files[i]
		if !file.Selected || !file.IsUp || file.baseline.Unread() && file.atStart.Unread() {
			continue
		}
		for index := range file.Statements {
			stmt := &file.Statements[index]
			if _, generated := sqlserverexec.ReadGeneratedDrop(stmt.SQL); !generated && !lintkit.IsAlterTable(stmt.Words) {
				continue
			}
			held, ok := restoredConstraints(file, index)
			if !ok {
				continue
			}
			for _, constraint := range held {
				constraint.Version = file.Version
				restored = append(restored, constraint)
			}
		}
	}
	return restored
}

// addBackVersions returns the versions of the selected up files that hold a
// drop only a starting state can clear, sorted ([Analysis.AddBackVersions]).
func addBackVersions(files []File) []int64 {
	var versions []int64
	for i := range files {
		file := &files[i]
		if file.Selected && file.IsUp && file.Version != 0 && len(addBackDropStatements(file)) > 0 {
			versions = append(versions, file.Version)
		}
	}
	slices.Sort(versions)
	return slices.Compact(versions)
}

// addBackDropStatements returns the statements of file that drop a
// constraint a later statement adds a constraint back to the same table for,
// or a column the file adds back as generated ([regeneratedDropStatements]).
// It reads no state, so it compares tables by their last name component and
// lists every drop [constraintsAddedBack] or [regeneratedColumns] could clear
// with one.
func addBackDropStatements(file *File) []int {
	drops := regeneratedDropStatements(file)
	for i := range file.Statements {
		stmt := &file.Statements[i]
		table := lintkit.AlterTableReference(stmt.Words, stmt.sourceWords).Normalized
		if generated, ok := sqlserverexec.ReadGeneratedDrop(stmt.SQL); ok {
			table = generatedTableRef(generated.Table)
		} else if !lintkit.IsAlterTable(stmt.Words) || len(droppedConstraints(file.dialect, stmt)) == 0 || cascades(stmt.Words) {
			continue
		}
		if table != "" && len(addsToTheTableLater(file, i, table)) > 0 {
			drops = append(drops, i)
		}
	}
	slices.Sort(drops)
	return slices.Compact(drops)
}

// addsToTheTableLater lists the constraints the statements of file after
// index add to a table whose last name component is table's, up to a
// statement that may put another table under the name. It reads no state,
// so it decides whether a state is worth reading: `t` and `dbo.t` may be one
// table, and [laterAdds] keys them once the state says so.
func addsToTheTableLater(file *File, index int, table string) []constraintRef {
	var adds []constraintRef
	end := tableBarrier(file, index, table)
	for i := index + 1; i < end; i++ {
		later := &file.Statements[i]
		if lintkit.IsAlterTable(later.Words) &&
			lastComponent(lintkit.AlterTableReference(later.Words, later.sourceWords).Normalized) == lastComponent(table) {
			adds = append(adds, addedConstraints(later)...)
		}
	}
	return adds
}

// cascades reports whether a statement that drops a constraint cascades. A
// cascade also drops what depends on the constraint, such as the foreign keys
// of other tables that reference a primary key, and no add-back of the
// constraint restores those.
func cascades(words []string) bool {
	return slices.ContainsFunc(words, func(word string) bool { return strings.EqualFold(word, "CASCADE") })
}

// laterAdd is a constraint a statement of a file adds, and the statement's
// position.
type laterAdd struct {
	at  int
	add constraintRef
}

// laterAdds lists the constraints the statements of file after index add to
// table, as scope keys it, with the table a foreign key among them references
// keyed too, up to the first statement that may change what the add-back
// lands on ([breaksAddBack]). A statement the server may skip where it runs
// the one at index ([lintext.Statement.RunsWith]) adds nothing back. An ALTER TABLE ONLY adds nothing back: on a
// partitioned or inherited table it leaves the partitions and children
// without the constraint, and on PostgreSQL a unique constraint added that
// way stands on an invalid index that refuses no duplicate.
func laterAdds(file *File, index int, scope addBackScope, table string) []laterAdd {
	key := scope.tableKey(table)
	var adds []laterAdd
	end := tableBarrier(file, index, table)
	for i := index + 1; i < end; i++ {
		later := &file.Statements[i]
		if !lintkit.IsAlterTable(later.Words) {
			continue
		}
		owner := lintkit.AlterTableReference(later.Words, later.sourceWords).Normalized
		if scope.tableKey(owner) != key || index >= 0 && !later.runsWith(&file.Statements[index]) {
			continue
		}
		for _, add := range addedConstraints(later) {
			if add.kind == lintext.BaselineForeignKey {
				add.foreign.table = scope.referencedKey(owner, add.foreign.table)
			}
			adds = append(adds, laterAdd{at: i, add: add})
		}
	}
	return adds
}

// breaksAddBack reports whether stmt, standing between a constraint's drop
// and a statement that adds a constraint back, means the add-back cannot be
// trusted to restore the drop. The rule is a list of what may stand there,
// and anything else breaks it: a statement off the list may change where the
// server resolves a bare name (SET search_path, EXECUTE AS, CREATE SCHEMA,
// ALTER SCHEMA ... RENAME), whether the later statements run at all
// (SET NOEXEC ON), or what the name means. On the list are an ALTER TABLE
// without ONLY that renames or moves no table, CREATE INDEX and DROP INDEX,
// COMMENT ON and the SQL Server procedures that set a comment, and the lookup
// batches Ptah writes for SQL Server ([sqlserverexec]). No statement that
// reads or writes rows is on it: INSERT, UPDATE, DELETE and MERGE run user
// code with no call in their text, through a trigger, a rule, a column
// default, a view, an operator or a function a bare name resolves to.
// Measured on PostgreSQL 17, a BEFORE INSERT trigger that calls
// set_config('search_path', 's1', true) moves the add-back to s1.t, and a
// SQL Server trigger may run DDL. A planner writes no such statement between
// a drop and its add-back, so a data fix written there needs
// --allow-destructive. An ALTER TABLE that attaches or detaches a partition,
// or adds or removes a parent, is not on it, whatever table it names: it
// changes which tables a constraint of a partitioned or inherited table
// covers, and an add-back after it covers another set than the drop did. A
// drop with anything else before its add-back stays reported, which
// over-reports and never lets a loss through. A statement on the list that
// calls a function the list does not know ends the search after it
// ([lintkit.CallsUnknownFunction], [tableBarrier]).
//
// The search for an add-back asks this of each statement before it reads the
// statement as an add-back, so an ALTER TABLE ONLY that adds the constraint
// back ends the search unread: on a partitioned or inherited table it adds
// the constraint to the parent alone, and the partitions keep none.
func breaksAddBack(stmt *Statement, table string) bool {
	return !allowedBetweenDropAndAddBack(stmt) || replacesTable(stmt, table)
}

// allowedBetweenDropAndAddBack reports whether stmt is on the list
// [breaksAddBack] holds.
func allowedBetweenDropAndAddBack(stmt *Statement) bool {
	w := stmt.Words
	switch {
	case stmt.partial:
		return false
	case lintkit.IsAlterTable(w):
		return !alterTableOnly(w) && !movesPartitionsOrParents(w)
	case lintkit.HasWordPrefix(w, "COMMENT", "ON"), lintkit.HasWordPrefix(w, "DROP", "INDEX"):
		return true
	case lintkit.CreatesIndex(w), setsCommentProperty(w):
		return true
	}
	return writtenLookupBatch(stmt.SQL)
}

// alterTableOnly reports an ALTER TABLE w that names its table with ONLY,
// which leaves the partitions and children of the table out.
func alterTableOnly(w []string) bool {
	if !lintkit.IsAlterTable(w) {
		return false
	}
	at := lintkit.SkipIfExists(w, 2)
	return at < len(w) && w[at] == "ONLY"
}

// setsCommentProperty reports an EXEC of the SQL Server procedure that adds,
// updates or drops the extended property a comment is held in, which is how
// SQL Server spells COMMENT ON.
func setsCommentProperty(w []string) bool {
	if !lintkit.HasWordPrefix(w, "EXEC") && !lintkit.HasWordPrefix(w, "EXECUTE") {
		return false
	}
	return slices.ContainsFunc(w[1:min(len(w), 4)], func(word string) bool {
		return word == "SP_ADDEXTENDEDPROPERTY" || word == "SP_UPDATEEXTENDEDPROPERTY" || word == "SP_DROPEXTENDEDPROPERTY"
	})
}

// writtenLookupBatch reports one of the batches Ptah writes for SQL Server
// that finds a constraint or a default by what identifies it when it runs.
func writtenLookupBatch(sql string) bool {
	if _, ok := sqlserverexec.ReadGeneratedDrop(sql); ok {
		return true
	}
	if _, ok := sqlserverexec.ReadGeneratedState(sql); ok {
		return true
	}
	if _, ok := sqlserverexec.ReadDefaultDrop(sql); ok {
		return true
	}
	_, ok := sqlserverexec.ReadDefaultReplace(sql)
	return ok
}

// replacesTable reports whether stmt may leave another table, or none, under
// the name table: it renames a table, moves one to another schema, or drops
// or creates a table of table's name. An add-back after it lands on whatever
// the name then means, so it restores nothing on the table the constraint was
// dropped from: `ALTER TABLE t RENAME TO t_old; CREATE TABLE t (...)` and an
// ADD CONSTRAINT on t leave t_old without the constraint. A table is compared
// by its last name component, and every rename and move counts, whichever
// table it names: a rename reads several spellings, and a wrong match only keeps
// a drop reported. SQL Server's sp_rename never gets here, because
// [allowedBetweenDropAndAddBack] allows no EXEC of it.
func replacesTable(stmt *Statement, table string) bool {
	w := stmt.Words
	switch {
	case lintkit.HasWordPrefix(w, "ALTER", "SCHEMA") && lintkit.ContainsWord(w, "TRANSFER"):
		return true
	case lintkit.IsAlterTable(w) && lintkit.AnyAlterClause(w, func(clause []string) bool {
		return lintkit.HasWordPrefix(clause, "SET", "SCHEMA")
	}):
		return true
	case slices.ContainsFunc(renamedNames(w, stmt.sourceWords), func(name renamedName) bool { return name.kind == SubjectTable }):
		return true
	}
	name := lastComponent(table)
	if created := lintkit.CreatedTable(w, stmt.sourceWords).Normalized; created != "" {
		return lastComponent(created) == name
	}
	return slices.ContainsFunc(droppedTableRefs(stmt), func(dropped string) bool { return lastComponent(dropped) == name })
}

// droppedTableRefs are the normalized tables a DROP TABLE statement names.
func droppedTableRefs(stmt *Statement) []string {
	w := stmt.Words
	if !lintkit.HasWordPrefix(w, "DROP", "TABLE") {
		return nil
	}
	var refs []string
	for at := lintkit.SkipIfExists(w, 2); at < len(w); at++ {
		ref, next := lintkit.TableRefAt(w, stmt.sourceWords, at)
		if ref.Normalized == "" {
			break
		}
		refs, at = append(refs, ref.Normalized), next
		if at >= len(w) || w[at] != "," {
			break
		}
	}
	return refs
}

// generatedDropAddedBack reports whether a later statement of file adds back
// the constraint the SQL Server batch at index drops by a lookup
// ([sqlserverexec.GeneratedDrop]). The batch names no constraint: it finds
// the table's primary key, or the CHECK whose definition is the one it
// carries, when it runs. So an add-back is matched by definition under any
// name or none, as the planner writes one: under the name the target
// declares, or unnamed for the server to name.
//
// The starting state identifies the constraint the runtime will check.
// Without a single matching constraint, the drop stays reported even
// when the batch carries its definition.
//
// One add-back restores one drop. Two server-named CHECKs of one definition
// dropped and one added back leave the second drop reported, and a
// constraint added under a name the file drops on the table is that drop's
// add-back, not this one's.
func generatedDropAddedBack(file *File, index int, drop sqlserverexec.GeneratedDrop) ([]lintext.BaselineConstraint, bool) {
	table := generatedTableRef(drop.Table)
	scope, lookup, resolved := addBackScopeOf(file, table)
	if !resolved || lookup == "" {
		return nil, false
	}
	key := scope.tableKey(table)
	namedDrops := namesDroppedOn(file, scope, key)
	adds := slices.DeleteFunc(laterAdds(file, -1, scope, table), func(later laterAdd) bool {
		return later.add.name != "" && namedDrops[later.add.name]
	})
	used := make([]bool, len(adds))
	for i := range file.Statements {
		twin, ok := sqlserverexec.ReadGeneratedDrop(file.Statements[i].SQL)
		if !ok || scope.tableKey(generatedTableRef(twin.Table)) != key || !sameGeneratedKind(twin, drop) {
			continue
		}
		held, found := generatedHeld(scope, lookup, twin)
		barrier := tableBarrier(file, i, table)
		for k, later := range adds {
			if !used[k] && later.at > i && later.at < barrier && found && restores(later.add, held, scope) &&
				file.Statements[later.at].runsWith(&file.Statements[i]) {
				if i == index {
					return []lintext.BaselineConstraint{held}, true
				}
				used[k] = true
				break
			}
		}
		if i == index {
			return nil, false
		}
	}
	return nil, false
}

// namesDroppedOn are the names of the constraints the statements of file
// drop on the table whose key in scope is key.
func namesDroppedOn(file *File, scope addBackScope, key string) map[string]bool {
	named := make(map[string]bool)
	for i := range file.Statements {
		stmt := &file.Statements[i]
		if lintkit.IsAlterTable(stmt.Words) && scope.tableKey(lintkit.AlterTableReference(stmt.Words, stmt.sourceWords).Normalized) == key {
			for _, drop := range droppedConstraints(file.dialect, stmt) {
				named[drop.name] = true
			}
		}
	}
	return named
}

// sameGeneratedKind reports whether two generated drops find constraints of
// one kind and one definition: the table's primary key, a CHECK of one
// condition, or a foreign key on one column list.
func sameGeneratedKind(a, b sqlserverexec.GeneratedDrop) bool {
	switch {
	case a.PrimaryKey || b.PrimaryKey:
		return a.PrimaryKey && b.PrimaryKey
	case len(a.Columns) > 0 || len(b.Columns) > 0:
		return slices.Equal(normalizedIdents(a.Columns), normalizedIdents(b.Columns))
	default:
		return sameCondition(a.Definition, b.Definition, true)
	}
}

// tableBarrier is the position of the first statement of file after index
// that an add-back of a constraint of table cannot follow, or the number of
// statements where every one can: a statement that breaks the add-back
// ([breaksAddBack]), or the one after a statement that calls a function the
// list does not know ([lintkit.CallsUnknownFunction]). Such a function may run any
// statement, set_config('search_path', ...) or a DETACH PARTITION among them,
// so a later add-back may resolve another table or cover other partitions.
// The statement that calls it may still be the add-back: the server resolves
// its names before its expressions run. The drop statement is read the same
// way: `ALTER TABLE t DROP CONSTRAINT ck, ALTER COLUMN n TYPE bigint USING
// (f(n))` runs f before any later statement, so no add-back can follow it.
func tableBarrier(file *File, index int, table string) int {
	if index >= 0 && lintkit.CallsUnknownFunction(file.Statements[index].Words) {
		return index + 1
	}
	for i := index + 1; i < len(file.Statements); i++ {
		stmt := &file.Statements[i]
		switch {
		case readsCommentSchema(stmt):
		case breaksAddBack(stmt, table):
			return i
		case lintkit.CallsUnknownFunction(stmt.Words):
			return i + 1
		}
	}
	return len(file.Statements)
}

// readsCommentSchema reports the declaration a SQL Server comment batch
// reads its table's schema with ([sqlserverexec.ReadSchemaDeclaration]). It
// reads the catalog and nothing else, and the call after it is the
// procedure that sets the comment.
func readsCommentSchema(stmt *Statement) bool {
	_, ok := sqlserverexec.ReadSchemaDeclaration(stmt.SQL)
	return ok
}

// generatedTableRef is the table a [sqlserverexec.GeneratedDrop] names, in
// the linter's normalized form.
func generatedTableRef(parts []string) string {
	normalized := make([]string, 0, len(parts))
	for _, part := range parts {
		normalized = append(normalized, lintkit.NormalizeIdent(part))
	}
	return strings.Join(normalized, ".")
}

// generatedHeld finds the one starting constraint that can account for a
// generated drop. The selected trust must agree with the baseline. That
// baseline records disabled and untrusted together, so where it has two
// candidates of that state it cannot identify the one the batch selects.
func generatedHeld(scope addBackScope, lookup string, drop sqlserverexec.GeneratedDrop) (lintext.BaselineConstraint, bool) {
	columns := normalizedIdents(drop.Columns)
	recorded := lintkit.NormalizeIdent(drop.Name)
	candidate := func(held lintext.BaselineConstraint) bool {
		if !held.GeneratedName && (recorded == "" || lintkit.NormalizeIdent(held.Name) != recorded) {
			return false
		}
		if drop.State != nil && held.NotValid != (drop.State.Disabled || drop.State.Untrusted) {
			return false
		}
		switch {
		case drop.PrimaryKey:
			return held.Kind == lintext.BaselinePrimaryKey
		case drop.Unique:
			return held.Kind == lintext.BaselineUnique && slices.Equal(normalizedIdents(held.Columns), columns)
		case len(columns) != 0:
			// A referenced bare name resolves on the applying session. If
			// there are two keys on these columns, the read cannot prove
			// which one the batch will select.
			return held.Kind == lintext.BaselineForeignKey && slices.Equal(normalizedIdents(held.Columns), columns)
		default:
			return held.Kind == lintext.BaselineCheck && sameCondition(held.Check, drop.Definition, scope.bracketNames)
		}
	}
	held, found := scope.state.FindTableConstraint(lookup, candidate)
	if !found || held.Table == "" || held.Name == "" {
		return lintext.BaselineConstraint{}, false
	}
	if _, other := scope.state.FindTableConstraint(lookup, func(constraint lintext.BaselineConstraint) bool {
		return candidate(constraint) && constraint.Name != held.Name
	}); other {
		return lintext.BaselineConstraint{}, false
	}
	// The batch can find a constraint explicitly added under its recorded
	// name. Its add-back still matches by definition, just as on the
	// database where the server chose the name.
	held.GeneratedName = true
	return held, true
}

// heldIn is the constraint r drops as state records it on the table lookup
// names.
func (r constraintRef) heldIn(state lintkit.State, lookup string) (lintext.BaselineConstraint, bool) {
	if r.primaryKey {
		return state.TablePrimaryKey(lookup)
	}
	return state.TableConstraint(lookup, r.name)
}

// addedBackBy reports whether add restores held, the constraint r drops: a
// primary key for DROP PRIMARY KEY, which names the key by its kind alone,
// and a constraint of the name r drops otherwise, a primary key dropped by
// its name among them.
func (r constraintRef) addedBackBy(add constraintRef, held lintext.BaselineConstraint, scope addBackScope) bool {
	if r.primaryKey && !add.primaryKey || !r.primaryKey && (r.name == "" || add.name != r.name) {
		return false
	}
	return restores(add, held, scope)
}

// restores reports whether add defines held again: the same kind, and the
// definition [constraintsAddedBack] compares. A held constraint with a part
// the add-back is not compared on, such as WITHOUT OVERLAPS, INCLUDE or
// DEFERRABLE, is restored by none: an add-back that leaves the part out keeps
// a weaker constraint under the same name.
func restores(add constraintRef, held lintext.BaselineConstraint, scope addBackScope) bool {
	switch {
	case add.kind != held.Kind || uncomparedPart(held):
		return false
	case add.unchecked && !held.NotValid && (held.Kind == lintext.BaselineCheck || held.Kind == lintext.BaselineForeignKey):
		return false
	case held.Kind == lintext.BaselineCheck:
		return held.Check != "" && sameCondition(add.check, held.Check, scope.bracketNames)
	case held.Kind == lintext.BaselinePrimaryKey, held.Kind == lintext.BaselineUnique:
		return len(held.Columns) > 0 && slices.Equal(add.columns, normalizedIdents(held.Columns)) &&
			!add.opaque && add.nullsNotDistinct == held.NullsNotDistinct
	case held.Kind == lintext.BaselineForeignKey:
		return restoresForeignKey(add, held, scope)
	default:
		return false
	}
}

// restoresForeignKey reports whether add, a foreign key, restores held: on
// the same columns, referencing the same table and columns, with the same
// actions and MATCH type, and nothing after them it does not compare.
func restoresForeignKey(add constraintRef, held lintext.BaselineConstraint, scope addBackScope) bool {
	return len(held.Columns) > 0 && slices.Equal(add.columns, normalizedIdents(held.Columns)) &&
		!add.foreign.opaque && held.ForeignTable != "" && add.foreign.table == scope.heldReferencedKey(held) &&
		slices.Equal(add.foreign.columns, normalizedIdents(held.ForeignColumns)) &&
		scope.action(add.foreign.onDelete) == scope.action(held.OnDelete) &&
		scope.action(add.foreign.onUpdate) == scope.action(held.OnUpdate) &&
		add.foreign.match == matchType(held.Match)
}

// uncomparedPart reports a held constraint with a part [restores] does not
// compare.
func uncomparedPart(held lintext.BaselineConstraint) bool {
	return held.WithoutOverlaps || held.Period || len(held.Include) > 0 || held.Deferrable || held.NotEnforced
}

// matchType is a foreign key's MATCH type in one spelling: upper case, and
// empty for MATCH SIMPLE, which a key without the clause takes and MySQL
// reports as NONE.
func matchType(match string) string {
	normalized := strings.ToUpper(strings.TrimSpace(match))
	if normalized == "SIMPLE" || normalized == "NONE" {
		return ""
	}
	return normalized
}

// referentialAction is a foreign key action in one spelling: upper case,
// words separated by one space, and empty for NO ACTION, which a key without
// the clause takes. RESTRICT stays apart from NO ACTION: PostgreSQL checks the
// two at different times.
func referentialAction(action string) string {
	normalized := strings.Join(strings.Fields(strings.ReplaceAll(strings.ToUpper(action), "_", " ")), " ")
	if normalized == "NO ACTION" {
		return ""
	}
	return normalized
}

// normalizedIdents is names in the linter's normalized form.
func normalizedIdents(names []string) []string {
	normalized := make([]string, 0, len(names))
	for _, name := range names {
		normalized = append(normalized, lintkit.NormalizeIdent(name))
	}
	return normalized
}

// sameCondition reports whether two CHECK conditions are the same text once
// the spaces outside string literals and quoted identifiers, and parentheses
// around the whole, are taken out. A condition written in another spelling
// than the server holds, such as n > 0 for ([n]>(0)), is not the same, and
// neither is [my col] > 0 and [mycol] > 0, which read two columns.
func sameCondition(a, b string, bracketNames bool) bool {
	return a != "" && bareCondition(a, bracketNames) == bareCondition(b, bracketNames)
}

// bareCondition is condition without the spaces outside quoted spans
// ([quotedSpans]), without parentheses around the whole, and with each name
// in backticks that needs none written bare ([unquotedBacktickNames]).
func bareCondition(condition string, bracketNames bool) string {
	condition = unquotedBacktickNames(condition)
	var b strings.Builder
	inside := quotedSpans(condition, bracketNames)
	for i, r := range condition {
		if inside[i] || !unicode.IsSpace(r) {
			b.WriteRune(r)
		}
	}
	text := b.String()
	for len(text) >= 2 && text[0] == '(' && closingParen(text, bracketNames) == len(text)-1 {
		text = text[1 : len(text)-1]
	}
	return text
}

// unquotedBacktickNames is condition with the backticks taken off each name
// that reads the same without them: letters, digits, `_` and `$`, not
// beginning with a digit. MySQL and MariaDB write every column of a CHECK
// they report in backticks: for CHECK (p_id > 0), measured on MySQL 8.4 and
// MariaDB 11.4, they report the column as `p_id`, and a column name is the
// same name in either spelling. A name that needs its backticks keeps them,
// and a string literal, a name in double quotes and one in brackets are
// copied as written.
func unquotedBacktickNames(condition string) string {
	var b strings.Builder
	for i := 0; i < len(condition); {
		closing, quoted := spanClosers[condition[i]]
		if !quoted {
			b.WriteByte(condition[i])
			i++
			continue
		}
		end, closed := spanEnd(condition, i, closing)
		if closed && condition[i] == '`' && bareName(condition[i+1:end-1]) {
			b.WriteString(condition[i+1 : end-1])
		} else {
			b.WriteString(condition[i:end])
		}
		i = end
	}
	return b.String()
}

// spanClosers maps each character that opens a quoted span to the one that
// closes it, as [quotedSpans] reads them.
var spanClosers = map[byte]byte{'\'': '\'', '"': '"', '`': '`', '[': ']'}

// spanEnd is the index just after the character that closes the span text
// opens at start, a closer doubled inside it staying inside, and whether
// one closes it: where none does, the span runs to the end of text.
func spanEnd(text string, start int, closing byte) (int, bool) {
	for i := start + 1; i < len(text); i++ {
		switch {
		case text[i] != closing:
		case i+1 < len(text) && text[i+1] == closing:
			i++
		default:
			return i + 1, true
		}
	}
	return len(text), false
}

// bareName reports a name that reads the same without its backticks.
func bareName(name string) bool {
	for i := 0; i < len(name); i++ {
		c := name[i]
		letter := c == '_' || c == '$' || (c|0x20 >= 'a' && c|0x20 <= 'z')
		if !letter && (i == 0 || c < '0' || c > '9') {
			return false
		}
	}
	return name != ""
}

// quotedSpans marks each byte of text that stands inside a quoted span, the
// quotes included: a string literal in single quotes, and an identifier in
// brackets, double quotes or backticks. A quote doubled inside a span of its
// kind, as ” and ]] are, stays inside it.
func quotedSpans(text string, bracketNames bool) []bool {
	inside := make([]bool, len(text))
	var closing byte
	for i := 0; i < len(text); i++ {
		c := text[i]
		switch {
		case closing == 0 && (c == '\'' || c == '"' || c == '`'):
			closing = c
		case closing == 0 && bracketNames && c == '[':
			closing = ']'
		case closing != 0 && c == closing && i+1 < len(text) && text[i+1] == closing:
			inside[i] = true
			i++
		case closing != 0 && c == closing:
			closing = 0
			inside[i] = true
			continue
		case closing == 0:
			continue
		}
		inside[i] = true
	}
	return inside
}

// closingParen is the index of the parenthesis that closes the one text
// opens with, outside quoted spans, or -1.
func closingParen(text string, bracketNames bool) int {
	depth := 0
	inside := quotedSpans(text, bracketNames)
	for i, r := range text {
		switch {
		case inside[i]:
		case r == '(':
			depth++
		case r == ')':
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

// addedConstraints lists the constraints the clauses of stmt add: ADD
// CONSTRAINT name, ADD PRIMARY KEY with or without a name, and ADD CHECK and
// the other kinds without one, each with its kind and definition, and
// CONSTRAINT name in the list a SQL Server ADD opens. SQL Server writes WITH
// CHECK or WITH NOCHECK in front of ADD, for the constraints the statement
// adds checked or unchecked, and the choice holds for every one after it.
func addedConstraints(stmt *Statement) []constraintRef {
	var adds []constraintRef
	starts := lintkit.ClauseStarts(stmt.Words)
	unchecked := addsUnchecked(stmt.Words[:starts[0]])
	listing := false
	for _, start := range starts {
		at := start
		// SQL Server adds several constraints in one clause, ADD CONSTRAINT
		// a ..., CONSTRAINT b ...; every one is added as the WITH says.
		switch {
		case lintkit.HasWordPrefix(stmt.Words[at:], "ADD"):
			at, listing = at+1, true
		case listing && lintkit.HasWordPrefix(stmt.Words[at:], "CONSTRAINT"):
		default:
			listing = false
			continue
		}
		var name string
		if lintkit.HasWordPrefix(stmt.Words[at:], "CONSTRAINT") {
			ident, next, ok := lintkit.IdentifierAt(stmt.Words, stmt.sourceWords, at+1)
			if !ok {
				continue
			}
			name, at = ident.Normalized, next
		}
		add := addedDefinition(stmt, at)
		add.name, add.primaryKey = name, lintkit.HasWordPrefix(stmt.Words[at:], "PRIMARY", "KEY")
		add.unchecked = add.unchecked || unchecked
		if add.name != "" || add.kind != lintext.BaselineOtherConstraint {
			adds = append(adds, add)
		}
	}
	return adds
}

// addsUnchecked reports whether the words before an ALTER TABLE's first clause
// end in WITH NOCHECK.
func addsUnchecked(head []string) bool {
	return len(head) >= 2 && slices.Equal(head[len(head)-2:], []string{"WITH", "NOCHECK"})
}

// addedDefinition reads the kind and the definition of the constraint whose
// kind word stands at index at of stmt: the normalized key columns of a
// primary key or a unique constraint, the source text of a CHECK's condition,
// parentheses included, and the columns and reference of a foreign key.
func addedDefinition(stmt *Statement, at int) constraintRef {
	w := stmt.Words
	var kind lintext.BaselineConstraintKind
	switch {
	case lintkit.HasWordPrefix(w[at:], "PRIMARY", "KEY"):
		kind, at = lintext.BaselinePrimaryKey, at+2
	case lintkit.HasWordPrefix(w[at:], "UNIQUE"):
		kind, at = lintext.BaselineUnique, at+1
	case lintkit.HasWordPrefix(w[at:], "FOREIGN", "KEY"):
		return addedForeignKey(stmt, at+2)
	case lintkit.HasWordPrefix(w[at:], "CHECK"):
		end := lintkit.ClauseEndFrom(w, at+1)
		return constraintRef{kind: lintext.BaselineCheck, check: strings.Join(stmt.sourceWords[at+1:min(end, len(stmt.sourceWords))], " ")}
	default:
		return constraintRef{kind: lintext.BaselineOtherConstraint}
	}
	end := min(lintkit.ClauseEndFrom(w, at), len(w))
	add := constraintRef{kind: kind}
	for at < end {
		switch {
		case w[at] == "CLUSTERED" || w[at] == "NONCLUSTERED" || w[at] == "KEY" || w[at] == "INDEX":
			at++
			continue
		case lintkit.HasWordPrefix(w[at:end], "NULLS", "NOT", "DISTINCT"):
			add.nullsNotDistinct, at = true, at+3
			continue
		case lintkit.HasWordPrefix(w[at:end], "NULLS", "DISTINCT"):
			at += 2
			continue
		}
		break
	}
	columns, next, ok := lintkit.KeyColumnList(w, stmt.sourceWords, at)
	if !ok {
		return add
	}
	add.columns, add.opaque = normalizedIdents(columns), next < end
	return add
}

// addedForeignKey reads the foreign key whose column list opens at index at
// of stmt: ( columns ) REFERENCES table [( columns )], then the MATCH type and
// the ON DELETE and ON UPDATE actions in any order, and PostgreSQL's NOT
// VALID, which adds the key unchecked. Any other word makes the reference
// opaque.
func addedForeignKey(stmt *Statement, at int) constraintRef {
	w := stmt.Words
	add := constraintRef{kind: lintext.BaselineForeignKey}
	end := min(lintkit.ClauseEndFrom(w, at), len(w))
	columns, next, ok := lintkit.KeyColumnList(w, stmt.sourceWords, at)
	if !ok || !lintkit.HasWordPrefix(w[next:], "REFERENCES") {
		add.foreign.opaque = true
		return add
	}
	add.columns = normalizedIdents(columns)
	table, next := lintkit.TableRefAt(w, stmt.sourceWords, next+1)
	add.foreign.table = table.Normalized
	if referenced, after, ok := lintkit.KeyColumnList(w, stmt.sourceWords, next); ok {
		add.foreign.columns, next = normalizedIdents(referenced), after
	}
	for next < end && !add.foreign.opaque {
		switch {
		case lintkit.HasWordPrefix(w[next:end], "ON", "DELETE"):
			add.foreign.onDelete, next, add.foreign.opaque = actionAt(w[:end], next+2)
		case lintkit.HasWordPrefix(w[next:end], "ON", "UPDATE"):
			add.foreign.onUpdate, next, add.foreign.opaque = actionAt(w[:end], next+2)
		case lintkit.HasWordPrefix(w[next:end], "NOT", "VALID"):
			add.unchecked, next = true, next+2
		case lintkit.HasWordPrefix(w[next:end], "MATCH") && next+1 < end:
			add.foreign.match, next = matchType(w[next+1]), next+2
		default:
			add.foreign.opaque = true
		}
	}
	return add
}

// actionAt reads the referential action at index at of w, normalized by
// [referentialAction], the index after it, and whether it could not be read.
// An action followed by a column list, as PostgreSQL's SET NULL (a) writes,
// is not read.
func actionAt(w []string, at int) (string, int, bool) {
	var words int
	switch {
	case lintkit.HasWordPrefix(w[at:], "CASCADE"), lintkit.HasWordPrefix(w[at:], "RESTRICT"):
		words = 1
	case lintkit.HasWordPrefix(w[at:], "NO", "ACTION"), lintkit.HasWordPrefix(w[at:], "SET", "NULL"),
		lintkit.HasWordPrefix(w[at:], "SET", "DEFAULT"):
		words = 2
	default:
		return "", at, true
	}
	next := at + words
	if next < len(w) && w[next] == "(" {
		return "", next, true
	}
	return referentialAction(strings.Join(w[at:next], " ")), next, false
}

// movesPartitionsOrParents reports an ALTER TABLE w with a clause that
// attaches or detaches a partition, or adds or removes a parent. Measured on
// PostgreSQL 17: `ALTER TABLE pt DETACH PARTITION pt_p1` between a primary
// key's drop and its add-back leaves pt_p1 without the key, and NO INHERIT
// leaves a child without a CHECK its parent adds back.
func movesPartitionsOrParents(w []string) bool {
	return lintkit.AnyAlterClause(w, func(clause []string) bool {
		return lintkit.HasWordPrefix(clause, "ATTACH", "PARTITION") || lintkit.HasWordPrefix(clause, "DETACH", "PARTITION") ||
			lintkit.HasWordPrefix(clause, "INHERIT") || lintkit.HasWordPrefix(clause, "NO", "INHERIT")
	})
}

// A constraint added in this file cannot protect earlier data after the
// file removes it. Refuse ambiguous identities and cascading drops.
func createdConstraintsOnly(file *File, index int) bool {
	drop := &file.Statements[index]
	table := lintkit.AlterTableReference(drop.Words, drop.sourceWords)
	if table.Name == "" || cascades(drop.Words) || drop.partial {
		return false
	}
	if file.ownsTable(index, table) {
		return true
	}
	names := constraintDropNames(file.dialect, drop.Words)
	if len(names) == 0 {
		return false
	}
	fresh := addedConstraintNames(file, index, table.Name)
	for _, at := range names {
		name := lintkit.SourceWordAt(drop.Words, drop.sourceWords, at)
		if !fresh[name] {
			return false
		}
		if _, held := file.baseline.TableConstraint(table.Normalized, lintkit.NormalizeIdent(name)); held {
			return false
		}
	}
	return true
}

func addedConstraintNames(file *File, index int, tableName string) map[string]bool {
	drop := &file.Statements[index]
	fresh := make(map[string]bool)
	for i := range index {
		stmt := &file.Statements[i]
		w := stmt.Words
		if lintkit.HasWordPrefix(w, "DROP", "TABLE") || renames(w) || lintkit.HasWordPrefix(w, "SET") {
			clear(fresh)
			continue
		}
		if !lintkit.IsAlterTable(w) || lintkit.AlterTableReference(w, stmt.sourceWords).Name != tableName {
			continue
		}
		if len(droppedConstraints(file.dialect, stmt)) > 0 {
			clear(fresh)
		}
		if stmt.partial || !stmt.runsWith(drop) {
			continue
		}
		for _, at := range lintkit.ClauseStarts(w) {
			if at+2 < len(w) && lintkit.HasWordPrefix(w[at:], "ADD", "CONSTRAINT") && w[at+2] != "IF" {
				fresh[lintkit.SourceWordAt(w, stmt.sourceWords, at+2)] = true
			}
		}
	}
	return fresh
}
