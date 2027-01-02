package atlasfilter

import (
	"cmp"
	"strings"

	"ptah.run/catalog"
	"ptah.run/internal/tableref"
)

// An unread table is already outside the description, as reserved storage
// is. An exclusion can name it, but cannot make the database lose it, so the
// filter keeps the record and only notes the match.
func (s *exclusionState) noteUnreadTables(tables []catalog.UnreadTable) {
	for _, table := range tables {
		s.matches("table", s.nameCandidates(table.Identity.Schema.Authored(), table.Identity.Name.Source)...)
	}
}

// A table an earlier filter took out is outside the description as well, and
// the database still holds it: an exclusion that names it again, as the second
// pass of a positive selection does, is not reported as matching nothing.
func (s *exclusionState) noteTablesOutOfScope(tables []string) {
	for _, table := range tables {
		if ref, ok := tableref.Parse(table); ok {
			s.matches("table", s.nameCandidates(ref.Schema, ref.Name)...)
		}
	}
}

// An object that blocks a table's removal is outside the description too: an
// exclusion that names it keeps it, since the database still holds it, and is
// not reported as matching nothing. Spanner keeps a change stream in the
// table's database rather than in a schema of its own, so the object is named
// as it is or under its table's schema.
func (s *exclusionState) noteRemovalBlockers(blockers []catalog.RemovalBlocker) {
	for _, blocker := range blockers {
		s.matches(blocker.Kind, s.nameCandidates(blocker.Schema, blocker.Name)...)
	}
}

// noteHeldState asks the patterns about what the database holds beside the
// description and a filter keeps whole: the objects that exist on a view, by the
// names their kinds go by, the roles default privileges reach, and the roles
// the connection does not inherit. A pattern
// that names a rule of a view or extended statistics matches something, though
// no other list holds it.
func (s *exclusionState) noteHeldState(views []catalog.ViewParts, privileges []catalog.CreationPrivilege, notInherited []string) {
	for _, view := range views {
		for _, part := range view.Attached {
			s.matches(strings.ToLower(string(part.Kind)), s.childNameCandidates(view.Schema, view.Name, part.Name)...)
		}
	}
	for _, privilege := range privileges {
		s.matches("role", privilege.Role)
	}
	for _, role := range notInherited {
		s.matches("role", role)
	}
}

// An object that reads a table's columns and blocks a change of them is
// outside the description for the same reason, and kept the same way.
// Statistics are named under their table's schema; a schema-bound view's name
// carries its own. A policy and a trigger are part of the description, which
// answers for them.
func (s *exclusionState) noteColumnDependents(dependents []catalog.ColumnDependent) {
	for _, dependent := range dependents {
		if dependent.Host != "" {
			continue
		}
		s.matches(string(dependent.Kind), s.nameCandidates(dependent.Schema, dependent.Name)...)
	}
}

// The caller of a function may be a routine the read does not describe, such as
// an aggregate of another schema, and is kept the same way: the server refuses
// to drop the function whatever a selection leaves out. Its selector type is
// the first word of its label.
func (s *exclusionState) noteRoutineUses(uses []catalog.RoutineUse) {
	for _, use := range uses {
		kind, _, _ := strings.Cut(use.Label, " ")
		s.matches(kind, s.nameCandidates(use.By.Schema.Authored(), use.By.Name.Source)...)
	}
}

// An object of a kind Ptah does not model is outside the description, and a
// report names it so that nobody reads the report as covering it. A selection
// that leaves the object out says the run is not about it, so the report does
// not name it either: the object leaves when a selector names it or the schema
// it names, and a property of a table or another object leaves with it. A record of every
// object of a kind names no object, so only its schema can take it out. No
// schema selector takes out an object that names no schema: a read of one
// MySQL database names none, since the database is the read's, and a
// PostgreSQL role setting is in no schema. A selector that names an object
// here is matched, so it is not reported as matching nothing.
func (s *exclusionState) filterUnmodeledObjects(objects []catalog.UnmodeledObject) []catalog.UnmodeledObject {
	return keep(objects, func(object catalog.UnmodeledObject) bool {
		if object.Table != "" {
			return !s.tableExcluded(object.Schema, object.Table)
		}
		if object.Schema != "" && s.schemaExcluded(object.Schema) {
			return false
		}
		return object.Name == "" || !s.matches(cmp.Or(object.PropertyOf, object.Kind), s.nameCandidates(object.Schema, object.Name)...)
	})
}
