package mssqldiff

import (
	"slices"
	"strings"
	"unicode"

	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/dialect/mssql/mssqlschema"
)

// Edit is what a change does to the policy, statement by statement. The
// renderer writes it, and the planner runs a change of more than one
// statement in one transaction, so the two read one answer. Measured on SQL
// Server 2025:
//
//   - schema binding and NOT FOR REPLICATION cannot be altered (`ALTER
//     SECURITY POLICY ... WITH (SCHEMABINDING = OFF)` and `... NOT FOR
//     REPLICATION` are syntax errors), so a change to either drops the policy
//     and creates it again;
//   - otherwise one ALTER SECURITY POLICY drops, alters and adds predicates,
//     finding each by its table, type and operation, so a block predicate
//     whose operation changes is a drop and an addition;
//   - one statement may not drop and add one slot: SQL Server refuses it with
//     Msg 33262 however the table is spelled, while drops of other slots
//     apply before the additions. A drop that may free a slot an addition
//     takes under another spelling of its table ([mayBeOneTable]) therefore
//     goes into a statement of its own, first. The two work as separate
//     batches, which is how the migrator runs statements; sent as one batch,
//     the addition is refused before the drop runs;
//   - the state is set by its own ALTER: before the predicates when it
//     disables the policy, after them when it enables it, so the policy never
//     enforces a predicate set it holds only halfway.
type Edit struct {
	// Drop and Create drop the observed policy and create the declared one.
	// Both are set for a replacement.
	Drop, Create bool
	// Disable and Enable set the state around the predicate statements.
	Disable, Enable bool
	// Drops, Alters and Adds are the predicate clauses, each in canonical
	// order. An alteration carries the declared invocation.
	Drops, Alters, Adds []mssqlschema.Predicate
	// SeparateDrops puts Drops in a statement before the one holding Alters
	// and Adds.
	SeparateDrops bool
}

// Statements counts the statements the edit renders to.
func (e Edit) Statements() int {
	if e.Drop || e.Create {
		return count(e.Drop, e.Create)
	}
	clauses := len(e.Alters)+len(e.Adds) > 0 || !e.SeparateDrops && len(e.Drops) > 0
	return count(e.Disable, e.Enable, e.SeparateDrops && len(e.Drops) > 0, clauses)
}

// Edit derives the statements of a valid change. Predicates are paired by the
// exact spelling of their slot: SQL Server finds a predicate to alter or drop
// by its table under the database collation, which an offline reading does not
// know, so a slot spelled differently on the two sides is dropped and added
// rather than altered. A paired predicate is altered unless its invocation is
// the same by [mssqlschema.CompareInvocation], read in the server's spelling
// where the declaration carries it.
func (v *SecurityPolicy) Edit() Edit {
	switch {
	case v.Before == nil:
		return Edit{Create: true}
	case v.After == nil:
		return Edit{Drop: true}
	}
	enabled, schemaBinding, notForReplication := v.After.Resolved()
	if schemaBinding != v.Before.SchemaBinding || notForReplication != v.Before.NotForReplication {
		return Edit{Drop: true, Create: true}
	}
	edit := Edit{Disable: v.Before.Enabled && !enabled, Enable: !v.Before.Enabled && enabled}
	semantics := identifier.ForDialect(platform.SQLServer)
	after := mssqlschema.SortedPredicates(v.After.Predicates)
	for _, old := range mssqlschema.SortedPredicates(v.Before.Predicates) {
		index := slices.IndexFunc(after, func(candidate mssqlschema.Predicate) bool { return sameSpelledSlot(old, candidate) })
		switch {
		case index < 0:
			edit.Drops = append(edit.Drops, old)
		case !v.unchanged(semantics, old):
			edit.Alters = append(edit.Alters, after[index])
		}
	}
	for _, added := range after {
		if !slices.ContainsFunc(v.Before.Predicates, func(old mssqlschema.Predicate) bool { return sameSpelledSlot(old, added) }) {
			edit.Adds = append(edit.Adds, added)
		}
	}
	for _, dropped := range edit.Drops {
		edit.SeparateDrops = edit.SeparateDrops || slices.ContainsFunc(edit.Adds, func(added mssqlschema.Predicate) bool {
			return dropped.Type == added.Type && dropped.Operation == added.Operation && mayBeOneTable(dropped.Table, added.Table)
		})
	}
	return edit
}

func sameSpelledSlot(a, b mssqlschema.Predicate) bool {
	return a.Type == b.Type && a.Operation == b.Operation && a.Table == b.Table
}

// mayBeOneTable reports whether some collation of SQL Server has a and b as one
// name. The database's own collation decides, and an offline reading does not
// know it.
func mayBeOneTable(a, b mssqlschema.ObjectName) bool {
	a, b = a.ConflictKey(), b.ConflictKey()
	return mayBeOneName(a.Schema, b.Schema) && mayBeOneName(a.Name, b.Name)
}

// mayBeOneName is [mayBeOneTable] for one part of the name, in the spelling
// [mssqlschema.ObjectName.ConflictKey] gives it. A name with a letter outside
// ASCII may be any other: Latin1_General_CI_AI has Café and Cafe as one name.
// ASCII names that differ in more than letter case are two names under every
// collation of SQL Server 2022, except for [jointLetters].
func mayBeOneName(a, b string) bool {
	return !ascii(a) || !ascii(b) || jointLetters.Replace(a) == jointLetters.Replace(b)
}

// jointLetters gives one spelling to the ASCII letters that a collation can have
// as one, measured over all of sys.fn_helpcollations() on SQL Server 2022: v and
// w in Estonian and Finnish_Swedish collations that ignore accents, i and y in
// such Frisian ones, and f and g in Welsh ones. Hungarian_100 has a doubled
// digraph and its short form as one, so ccs is cscs; each short form is here
// before the letters, with its long form as they spell it. Over every string of
// up to four letters no collation joins any other two.
var jointLetters = strings.NewReplacer(
	"ddzs", "dzsdzs", "ccs", "cscs", "ddz", "dzdz", "ggy", "fifi", "lly", "lili", "nny", "nini", "ssz", "szsz", "tty", "titi", "zzs", "zszs",
	"w", "v", "y", "i", "g", "f",
)

func ascii(name string) bool {
	return !strings.ContainsFunc(name, func(r rune) bool { return r > unicode.MaxASCII })
}

// unchanged reports whether the declaration invokes in old's slot what the
// database holds there.
func (v *SecurityPolicy) unchanged(semantics identifier.Semantics, old mssqlschema.Predicate) bool {
	return slices.ContainsFunc(v.After.ServerPredicates(), func(declared mssqlschema.Predicate) bool {
		return sameSpelledSlot(old, declared) && mssqlschema.CompareInvocation(semantics, declared, old) == mssqlschema.Agree
	})
}

func count(flags ...bool) int {
	n := 0
	for _, flag := range flags {
		if flag {
			n++
		}
	}
	return n
}
