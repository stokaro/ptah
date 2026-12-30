package pglint

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/lintext"
	"ptah.run/internal/lintkit"
	"ptah.run/internal/lintkit/pgtype"
	"ptah.run/internal/lintscan"
)

// PostgreSQL applies an ALTER COLUMN ... TYPE in one of three ways: as a
// catalog edit, when it can prove the stored bytes are already valid for the
// new type; as a scan that rebuilds every index on the column while the heap
// stays; or as a rewrite of the whole table and every index on it, under
// the ACCESS EXCLUSIVE lock the statement holds throughout. Adding a primary
// key has its own scan question: the constraint sets its columns NOT NULL,
// and a column that is not already NOT NULL is checked row by row on top of
// the index build. The two rules in this file name those costs for the two
// Atlas codes that report them, PG301 and PG304, and fire only where the
// cost is established from the column's current type or nullability.
//
// Every claim below was measured on PostgreSQL 18.6 against a table of a
// thousand rows carrying an index on the column, by comparing the relation's
// and the index's relfilenode before and after the statement and reading
// the heap-scan counter (stokaro/ptah#2942):
//
//	ALTER COLUMN ... TYPE                          table      index      scans
//	integer -> bigint, smallint, numeric, text     rewritten  rebuilt    3
//	uuid -> text, json -> jsonb, USING a * 2       rewritten  rebuilt    3
//	varchar(10) -> varchar(20), varchar, text      kept       kept       0
//	varchar(20) -> varchar(10)                     rewritten  rebuilt    3
//	varchar(20) -> varchar(2), a value too long    aborted: value too long for type
//	text -> varchar                                kept       kept       0
//	text -> varchar(10), char(10) -> char(20)      rewritten  rebuilt    3
//	numeric(10,2) -> numeric(12,2), numeric        kept       kept       0
//	numeric(10,2) -> numeric(10,3), numeric(10)    rewritten  rebuilt    3
//	numeric(12,2) -> numeric(10,2)                 rewritten  rebuilt    3
//	numeric -> numeric(10,2)                       rewritten  rebuilt    3
//	timestamp(3) -> timestamp(6), timestamp        kept       kept       0
//	timestamp(6) -> timestamp(3)                   rewritten  rebuilt    3
//	timestamp -> timestamptz, TimeZone=UTC         kept       rebuilt    1
//	timestamp -> timestamptz, TimeZone=Prague      rewritten  rebuilt    3
//	interval -> interval(3)                        rewritten  rebuilt    3
//	bit varying(8) -> bit varying(16)              kept       kept       0
//	bit(8) -> bit(16)                              aborted: bit string length 8 does not match
//	text -> text COLLATE "C"                       kept       rebuilt    1
//	  (with no index on the column)                kept       -          0
//	integer[] -> bigint[], varchar(10)[] -> (20)[] rewritten  rebuilt    3
//	integer -> smallint, a value out of range      aborted: smallint out of range
//	same type, or SET DATA TYPE spelling           kept       kept       0
//
//	ADD PRIMARY KEY                                            scans
//	(a), a nullable                                            2
//	(a), a NOT NULL                                            1
//	(a, id), one of them nullable                              2
//	USING INDEX, a nullable                                    1
//	USING INDEX, a NOT NULL                                    0
//	USING INDEX, a nullable but a validated CHECK proves it    0
//	(a) with a NULL in a                                       aborted: contains null values
//
// The collation half was measured again with the column's indexes and its
// current collation in hand (stokaro/ptah#2957), by relfilenode on the
// same server, an index on the column throughout:
//
//	ALTER COLUMN ... TYPE, collation only          table      index on the column
//	"C" -> "C", the collation restated             kept       kept
//	default -> COLLATE "default"                   kept       kept
//	"C" -> "en-US-x-icu", default -> "C"           kept       rebuilt
//	"C" -> no COLLATE clause (resets to default)   kept       rebuilt
//	domain dc with C, no COLLATE clause            kept       kept
//	dc COLLATE "POSIX" -> no COLLATE (resets to C) kept       rebuilt
//	name, C from the type, no COLLATE clause       kept       kept
//	name[] or dc[], no COLLATE clause              kept       kept
//	dc with C -> COLLATE "default"                 kept       rebuilt
//	varchar(20) -> varchar(40) COLLATE "POSIX"     kept       rebuilt (the widening is in place)
//	default -> "C" with no index on the column     kept       -
//	text -> varchar(20) COLLATE "C", "C" before    rewritten  rebuilt (the narrowing decides)
//
// So a widening that keeps every stored byte valid -- a longer varchar, an
// unlimited varchar or text, a higher numeric precision at the same scale,
// a longer fractional-seconds precision, a longer bit varying -- is a
// catalog edit, and everything else is the rewrite. A change of collation
// keeps the heap and rebuilds every index on the column, reading the table
// once per index; on a column no index covers it is a catalog edit, and a
// collation restated, or "default" on a column with none, changes nothing.
// A clause that names no COLLATE resets the column to the type's default
// collation, so on a column declared with one it is a change too, and on a
// column that takes its type's default, a domain's included, it is none. A USING
// expression on a change that would otherwise be in place is still left to
// data-dependent/alter-column-type, since only the expression decides.
//
// A change into or out of a domain reads the domain from the baseline, and
// was measured the same way on PostgreSQL 17.11, dd a domain over text with
// no collation, dc one with C, dchk one with a CHECK and dnn one with a NOT
// NULL:
//
//	ALTER COLUMN ... TYPE, no COLLATE clause       table      index on the column
//	text -> dd, dchk restated                      kept       kept
//	dd -> text                                     kept       kept
//	text COLLATE "C" -> dd                         kept       rebuilt
//	text -> dc, dd -> dc, dc -> text               kept       rebuilt
//	text -> dchk, text -> dnn                      rewritten  rebuilt
//
// A change between a domain and the type it is built on, or between two
// domains over one type, keeps every stored byte, so only the collation
// decides; a change into a domain with a NOT NULL or a CHECK rewrites the
// table, since every stored value is tested against it. A domain the
// baseline does not hold is compared by name alone.
//
// The rules read the column's current type, collation and nullability, the
// indexes on it and the domains it names, from the schema state the version
// starts from ([lintext.BaselineColumn.ColumnType] as the report composes it
// from the catalog, [lintext.BaselineColumn.Collation],
// [lintext.BaselineColumn.NotNull], [lintext.BaselineIndex] and
// [lintext.BaselineObject]); without that state rewrite/alter-column-type leaves data-dependent/alter-column-type to
// report the statement, locking/add-primary-key-on-nullable leaves locking/add-primary-key, and migration lint names them as
// inputs the run did not supply.

// pgClauseCollation reads the COLLATE clause of one ALTER COLUMN ... TYPE
// clause, spelled as the source spells it: a quoted name keeps its case, an
// unquoted one folds to lower case the way the server folds it, and a schema
// qualifier is dropped, since pg_catalog."C" and "C" name one collation.
// The second result reports whether the clause names one at all.
func pgClauseCollation(w, sourceWords []string, start, end int) (string, bool) {
	for k := start; k+1 < end; k++ {
		if w[k] != "COLLATE" {
			continue
		}
		name := k + 1
		for name+2 < end && w[name+1] == "." {
			name += 2
		}
		return pgCollationName(lintkit.SourceWordAt(w, sourceWords, name)), true
	}
	return "", false
}

func pgCollationName(word string) string {
	if strings.HasPrefix(word, `"`) {
		return strings.Trim(word, `"`)
	}
	return strings.ToLower(word)
}

// pgCollationTarget is what decides the collation an ALTER COLUMN ... TYPE
// leaves a column with: the column, the type the clause names, and, where
// that type is a domain the baseline holds, the domain.
type pgCollationTarget struct {
	column   lintext.BaselineColumn
	updated  pgtype.Type
	domain   lintext.BaselineObject
	isDomain bool
}

// change compares the collation the column has with the one the clause
// leaves it with. A clause that names a collation gives the column that one,
// and "default" names the database default. One that names none gives the
// column the default collation of its new type: a domain's own, C for name,
// the database default for every other type pgtype knows. Any other type
// reaches here only restated, since pgtype.Compare finds no outcome between
// two types where one is unknown, so the column keeps the collation it has
// unless it names one of its own. A column that does differs from its type's
// default, since a column that restates the default reads as one that takes
// it, so the clause changes it. The two spellings returned are for the
// message.
func (t pgCollationTarget) change(clause string, named bool) (from, to string, changed bool) {
	target := clause
	switch {
	case named && clause == "default":
		target = ""
	case named:
	case t.isDomain:
		target = t.domain.Collation
	case t.updated.Known:
		target = pgKnownTypeCollation(t.updated)
	case !t.column.OwnCollation:
		return "", "", false
	default:
		return pgCollationLabel(t.column.Collation), "the default collation of " + t.updated.Spell(), true
	}
	if t.column.Collation == target {
		return "", "", false
	}
	return pgCollationLabel(t.column.Collation), pgCollationLabel(target), true
}

// pgDomainOf returns the domain t names, where the baseline holds one by
// that name. An array of a domain is left to the comparison of the names.
func pgDomainOf(baseline lintkit.State, t pgtype.Type) (lintext.BaselineObject, bool) {
	if t.Known || t.Array {
		return lintext.BaselineObject{}, false
	}
	object, ok := baseline.Object(lintext.BaselineType, lintkit.NormalizeIdent(t.Base))
	if !ok || !object.Domain {
		return lintext.BaselineObject{}, false
	}
	return object, true
}

// pgDomainBase is t, or the base type of the domain t names where the
// baseline holds it, which is what PostgreSQL converts a stored value
// between.
func pgDomainBase(baseline lintkit.State, t pgtype.Type) pgtype.Type {
	domain, ok := pgDomainOf(baseline, t)
	if !ok {
		return t
	}
	base, ok := pgtype.ParseSpelling(domain.BaseType)
	if !ok {
		return t
	}
	return base
}

// pgDomainTransition compares old with updated, reading a domain either side
// names as its base type. A change to another type that ends in a domain
// holding a NOT NULL or a CHECK rewrites the table, since PostgreSQL tests
// every stored value against the domain. A change between a domain and the
// type it is built on, or between two domains over one type, keeps every
// stored byte and is a catalog edit.
func pgDomainTransition(baseline lintkit.State, old, updated pgtype.Type) pgtype.Transition {
	_, oldIsDomain := pgDomainOf(baseline, old)
	domain, isDomain := pgDomainOf(baseline, updated)
	if (!oldIsDomain && !isDomain) || old.SameAs(updated) {
		return pgtype.Compare(old, updated)
	}
	if isDomain && domain.Constrained {
		return pgtype.Transition{Outcome: pgtype.Rewrite, Why: fmt.Sprintf(
			"changes the type from %s to the domain %s, whose NOT NULL or CHECK every stored value is tested against",
			old.Spell(), updated.Spell())}
	}
	transition := pgtype.Compare(pgDomainBase(baseline, old), pgDomainBase(baseline, updated))
	if transition.Outcome == pgtype.Unchanged {
		return pgtype.Transition{Outcome: pgtype.InPlace, Why: fmt.Sprintf(
			"changes the type from %s to %s over the same base type", old.Spell(), updated.Spell())}
	}
	return transition
}

// pgKnownTypeCollation is the default collation of a type pgtype knows: C for
// name and for an array of it, and the database default for every other one,
// which either takes it or has no collation at all.
func pgKnownTypeCollation(t pgtype.Type) string {
	if t.Base == "name" {
		return "C"
	}
	return ""
}

func pgCollationLabel(name string) string {
	if name == "" {
		return "the database default"
	}
	return `"` + name + `"`
}

// pgCollationTransition judges a collation change on a column whose type
// change, if any, is in place: with an index on the column the indexes are
// rebuilt, without one the change is a catalog edit.
func pgCollationTransition(from, to string, indexes []lintext.BaselineIndex) pgtype.Transition {
	change := fmt.Sprintf("changes the collation from %s to %s", from, to)
	if len(indexes) == 0 {
		return pgtype.Transition{Outcome: pgtype.InPlace, Why: change + " on a column no index reads, which is a catalog edit"}
	}
	names := make([]string, 0, len(indexes))
	for _, idx := range indexes {
		names = append(names, idx.Name)
	}
	return pgtype.Transition{Outcome: pgtype.IndexRebuild, Why: change, Indexes: names}
}

func pgTypeChangeStatements(file *lintkit.File) []int {
	var indexes []int
	seen := -1
	for _, site := range pgtype.ChangeSites(file.Statements) {
		if site.Statement == seen {
			continue
		}
		seen = site.Statement
		indexes = append(indexes, site.Statement)
	}
	return indexes
}

type resolvedPGTypeChange struct {
	site         pgtype.ChangeSite
	old          pgtype.Type
	updated      pgtype.Type
	transition   pgtype.Transition
	dependencies []string
}

func resolvePGTypeChanges(file *lintkit.File) []resolvedPGTypeChange {
	if !file.IsUp {
		return nil
	}
	var resolved []resolvedPGTypeChange
	for _, site := range pgtype.ChangeSites(file.Statements) {
		column, ok := file.Baseline.Column(site.Table.Normalized, lintkit.NormalizeIdent(site.Column))
		if !ok {
			continue
		}
		old, ok := pgtype.ParseSpelling(column.ColumnType)
		if !ok {
			continue
		}
		stmt := &file.Statements[site.Statement]
		updated, ok := pgtype.ParseAt(stmt.Words, site.TypeStart, site.TypeEnd)
		if !ok {
			continue
		}
		domain, isDomain := pgDomainOf(file.Baseline, updated)
		change := resolvedPGTypeChange{
			site:       site,
			old:        old,
			updated:    updated,
			transition: pgDomainTransition(file.Baseline, old, updated),
		}
		if change.transition.Outcome == pgtype.Unchanged || change.transition.Outcome == pgtype.InPlace {
			clause, named := pgClauseCollation(stmt.Words, stmt.SourceWords, site.TypeStart, site.TypeEnd)
			target := pgCollationTarget{column: column, updated: updated, domain: domain, isDomain: isDomain}
			if from, to, changed := target.change(clause, named); changed {
				change.transition = pgCollationTransition(from, to,
					file.Baseline.ColumnIndexes(site.Table.Normalized, lintkit.NormalizeIdent(site.Column)))
			}
		}
		if change.transition.Outcome == pgtype.InPlace || change.transition.Outcome == pgtype.IndexRebuild {
			change.dependencies = pgPossibleRechecks(file.Baseline, site)
		}
		resolved = append(resolved, change)
	}
	return resolved
}

// postgresCostRules is the family: the two costs Atlas names for
// PostgreSQL, each fired only where it is established.
func postgresCostRules() []lintkit.Rule {
	return []lintkit.Rule{postgresTypeRewriteRule(), postgresPrimaryKeyScanRule()}
}

const pgRewriteConsequence = "PostgreSQL rewrites the whole table and rebuilds every index on it under the " +
	"ACCESS EXCLUSIVE lock the statement holds, blocking reads and writes until the rewrite finishes"

func postgresTypeRewriteRule() lintkit.Rule {
	return lintkit.Rule{
		Rule: lintext.Rule{
			Name:     "rewrite/alter-column-type",
			Title:    "column type change rewrites the table",
			Severity: lintext.Warning,
			Targets:  []string{"postgres"},
			Subsumes: []string{"data-dependent/alter-column-type"},
			Input:    lintext.InputBaselineSchema,
		},
		BaselineSubjects: pgTypeChangeStatements,
		File: func(file *lintkit.File) []lintext.Violation {
			var findings []lintext.Violation
			for _, change := range resolvePGTypeChanges(file) {
				message, ok := pgRewriteMessage(change)
				if !ok {
					continue
				}
				findings = append(findings, lintext.Violation{Statement: change.site.Statement, Message: message,
					Subjects: []lintext.Subject{{Kind: lintext.SubjectColumn, Name: change.site.Column, Parent: change.site.Table.Name,
						DataType: change.updated.Spell()}}})
			}
			return findings
		},
	}
}

// pgRewriteMessage composes the finding for a change that rewrites.
func pgRewriteMessage(change resolvedPGTypeChange) (string, bool) {
	head := fmt.Sprintf("ALTER COLUMN %s.%s TYPE %s %s; ", change.site.Table.Name, change.site.Column, change.updated.Spell(), change.transition.Why)
	if len(change.dependencies) > 0 && change.transition.Outcome == pgtype.InPlace {
		return fmt.Sprintf("ALTER COLUMN %s.%s TYPE %s keeps the table. PostgreSQL may rebuild dependent indexes or scan rows to validate CHECK constraints under ACCESS EXCLUSIVE. Review (%s)",
			change.site.Table.Name, change.site.Column, change.updated.Spell(), strings.Join(change.dependencies, ", ")), true
	}
	switch change.transition.Outcome {
	case pgtype.Rewrite:
		message := head + pgRewriteConsequence
		if change.transition.Abort != "" {
			message += fmt.Sprintf(", and a stored value the new type cannot hold aborts the statement (%s)", change.transition.Abort)
		}
		return message + ". A widening PostgreSQL can prove safe is a catalog edit instead: a longer or unlimited varchar, " +
			"a higher numeric precision at the same scale, a longer fractional-seconds precision. Where the change cannot be " +
			"expressed that way, add a new column, backfill it in batches, and swap the two", true
	case pgtype.RewriteUnlessUTC:
		return head + "every stored value is reinterpreted in the session TimeZone, so PostgreSQL rewrites the whole table " +
			"unless TimeZone is UTC when the statement runs, and rebuilds every index on the column either way, under the " +
			"ACCESS EXCLUSIVE lock the statement holds. Run it with TimeZone set to UTC if the values are UTC, or add a new " +
			"column, backfill it in batches, and swap the two", true
	case pgtype.IndexRebuild:
		return head + fmt.Sprintf("PostgreSQL keeps the table but rebuilds every index on the column (%s), reading the table "+
			"once per index, under the ACCESS EXCLUSIVE lock the statement holds; the same change on a column no index reads "+
			"is a catalog edit. Where the table cannot be locked for that long, add a new column with the collation, backfill "+
			"it in batches, index it CONCURRENTLY, and swap the two", strings.Join(change.transition.Indexes, ", ")), true
	default:
		return "", false
	}
}

// pgPrimaryKeySite is one ADD [CONSTRAINT name] PRIMARY KEY (columns), or
// ADD [CONSTRAINT name] PRIMARY KEY USING INDEX name, whose columns are the
// index's and are resolved against the file and the baseline.
type pgPrimaryKeySite struct {
	statement  int
	table      lintkit.TableReference
	columns    []string
	usingIndex string
}

func pgPrimaryKeySites(file *lintkit.File) []pgPrimaryKeySite {
	var sites []pgPrimaryKeySite
	for index := range file.Statements {
		stmt := &file.Statements[index]
		w := stmt.Words
		if !lintkit.IsAlterTable(w) {
			continue
		}
		table := lintkit.AlterTableReference(w, stmt.SourceWords)
		for _, i := range lintkit.ClauseStarts(w) {
			columns, usingIndex, ok := primaryKeyClause(w, stmt.SourceWords, i)
			if !ok {
				continue
			}
			sites = append(sites, pgPrimaryKeySite{statement: index, table: table, columns: columns, usingIndex: usingIndex})
		}
	}
	return sites
}

// primaryKeyClause reads an ADD PRIMARY KEY clause: the column list it
// names, or the index a USING INDEX form attaches.
func primaryKeyClause(w, sourceWords []string, i int) (columns []string, usingIndex string, ok bool) {
	end := lintkit.ClauseEnd(w, i)
	j := i
	if j >= end || w[j] != "ADD" {
		return nil, "", false
	}
	j++
	if j+1 < end && w[j] == "CONSTRAINT" && lintkit.IdentLike(w[j+1]) {
		j += 2
	}
	if j+2 >= end || w[j] != "PRIMARY" || w[j+1] != "KEY" {
		return nil, "", false
	}
	j += 2
	if j+2 < end && w[j] == "USING" && w[j+1] == "INDEX" && lintkit.IdentLike(w[j+2]) {
		return nil, lintkit.SourceWordAt(w, sourceWords, j+2), true
	}
	if w[j] != "(" {
		return nil, "", false
	}
	for k := j + 1; k < end && w[k] != ")"; k++ {
		if w[k] == "," {
			continue
		}
		if !lintkit.IdentLike(w[k]) {
			return nil, "", false
		}
		columns = append(columns, lintkit.SourceWordAt(w, sourceWords, k))
	}
	return columns, "", len(columns) > 0
}

// primaryKeyColumns resolves the columns a site sets NOT NULL: the ones it
// lists, or for a USING INDEX form the key columns of the index it names,
// found among the unique indexes the file builds earlier or in the state
// the version starts from. An index the file cannot find resolves nothing.
func primaryKeyColumns(file *lintkit.File, site pgPrimaryKeySite) []string {
	if site.usingIndex == "" {
		return site.columns
	}
	name := lintkit.NormalizeIdent(lintkit.LastComponent(site.usingIndex))
	for _, built := range lintkit.UniqueIndexSites(file.Statements) {
		if built.Statement < site.statement && built.Table.Normalized == site.table.Normalized &&
			lintkit.NormalizeIdent(lintkit.LastComponent(built.Name)) == name {
			return built.Columns
		}
	}
	idx, ok := file.Baseline.IndexNamed(site.table.Normalized, name)
	if !ok {
		return nil
	}
	columns := make([]string, 0, len(idx.Parts))
	for _, part := range idx.Parts {
		if part.Column == "" {
			return nil
		}
		columns = append(columns, part.Column)
	}
	return columns
}

func pgPrimaryKeyStatements(file *lintkit.File) []int {
	var indexes []int
	seen := -1
	for _, site := range pgPrimaryKeySites(file) {
		if site.statement == seen {
			continue
		}
		seen = site.statement
		indexes = append(indexes, site.statement)
	}
	return indexes
}

func postgresPrimaryKeyScanRule() lintkit.Rule {
	return lintkit.Rule{
		Rule: lintext.Rule{
			Name:     "locking/add-primary-key-on-nullable",
			Title:    "primary key over nullable columns scans the table",
			Severity: lintext.Warning,
			Targets:  []string{"postgres"},
			Input:    lintext.InputBaselineSchema,
		},
		BaselineSubjects: pgPrimaryKeyStatements,
		File: func(file *lintkit.File) []lintext.Violation {
			if !file.IsUp {
				return nil
			}
			var findings []lintext.Violation
			for _, site := range pgPrimaryKeySites(file) {
				columns := primaryKeyColumns(file, site)
				nullable := nullablePrimaryKeyColumns(file, site, columns)
				if len(nullable) == 0 {
					continue
				}
				message := primaryKeyScanMessage(site, columns, nullable)
				subjects := make([]lintext.Subject, 0, len(nullable))
				for _, column := range nullable {
					subjects = append(subjects, lintext.Subject{Kind: lintext.SubjectColumn, Name: column, Parent: site.table.Name})
				}
				findings = append(findings, lintext.Violation{Statement: site.statement, Message: message, Subjects: subjects})
			}
			return findings
		},
	}
}

// primaryKeyScanMessage says what the scan costs for the form the clause
// took. A key built over a column list builds the index and checks the NOT
// NULL; one attached USING INDEX has the index already, so the check is the
// only scan left, and a validated CHECK removes it.
func primaryKeyScanMessage(site pgPrimaryKeySite, columns, nullable []string) string {
	list := strings.Join(nullable, ", ")
	if site.usingIndex != "" {
		return fmt.Sprintf("ADD PRIMARY KEY USING INDEX %s on %s sets %s NOT NULL: the index is already built, so the scan "+
			"PostgreSQL still runs is the one that checks %s, under the ACCESS EXCLUSIVE lock the constraint takes, and a row "+
			"holding NULL aborts the statement (column contains null values). Prove the NOT NULL first with a CHECK "+
			"(%s IS NOT NULL) added NOT VALID and then validated: measured, the attach then scans nothing while the lock is held",
			site.usingIndex, site.table.Name, list, pluralColumns(nullable), nullable[0])
	}
	return fmt.Sprintf("ADD PRIMARY KEY (%s) on %s sets %s NOT NULL, so besides building the unique index PostgreSQL "+
		"scans every row to check %s, both under the ACCESS EXCLUSIVE lock the constraint takes, and a row holding NULL "+
		"aborts the statement (column contains null values). Prove the NOT NULL first with a CHECK (%s IS NOT NULL) "+
		"added NOT VALID and then validated, build the unique index CONCURRENTLY, and attach it with ADD PRIMARY KEY "+
		"USING INDEX: measured, that path scans nothing while the lock is held",
		strings.Join(columns, ", "), site.table.Name, list, pluralColumns(nullable), nullable[0])
}

// nullablePrimaryKeyColumns are the key's columns the baseline knows and
// reports as nullable, in key order.
func nullablePrimaryKeyColumns(file *lintkit.File, site pgPrimaryKeySite, columns []string) []string {
	var nullable []string
	for _, name := range columns {
		column, ok := file.Baseline.Column(site.table.Normalized, lintkit.NormalizeIdent(name))
		if !ok || column.NotNull || provenNotNull(file, site.statement, site.table.Normalized, name) {
			continue
		}
		nullable = append(nullable, name)
	}
	return nullable
}

func pluralColumns(columns []string) string {
	if len(columns) == 1 {
		return "it"
	}
	return "them"
}

// The baseline records an expression or predicate without its text.
// Include possible dependencies without claiming that every index is rebuilt.
func pgPossibleRechecks(state lintkit.State, site pgtype.ChangeSite) []string {
	var names []string
	for _, idx := range state.TableIndexes(site.Table.Normalized) {
		if idx.Partial || idx.Incomplete || slices.ContainsFunc(idx.Parts, func(part lintext.BaselineIndexPart) bool { return part.Column == "" }) {
			names = append(names, idx.Name)
		}
	}
	for _, con := range state.TableConstraints(site.Table.Normalized) {
		if con.Kind != lintext.BaselineCheck {
			continue
		}
		words := lintscan.Words(con.Check, lintscan.ForDialect("postgres"))
		if slices.ContainsFunc(words, func(word string) bool { return lintkit.NormalizeIdent(word) == lintkit.NormalizeIdent(site.Column) }) {
			names = append(names, con.Name)
		}
	}
	return names
}
