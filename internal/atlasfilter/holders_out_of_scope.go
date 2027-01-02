package atlasfilter

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/internal/constraintscope"
)

// keepHoldersInContext moves each feature object of read that holds its name
// in the object namespace of its schema ([schemaext.SchemaNameHolder]), and
// that filtered leaves out, into the planning context of filtered, on a
// dialect that keeps the constraints of a schema in that namespace. The plan
// changes nothing a selection hides, so such an object stays beside the
// constraints the plan names, and a constraint name Ptah derives has to pass
// over its name: measured on SQL Server 2025, ADD CONSTRAINT t_n_check fails
// with error 2714 beside a synonym t_n_check that --exclude t_n_check hides.
// The comparison never reads the planning context, so the object neither
// appears nor disappears in the diff. A filter that kept every holder, and a
// filtered state that is read itself, are left as they are.
func keepHoldersInContext(read, filtered *catalog.Database, dialect string) error {
	if read == nil || filtered == nil || read == filtered || !sharesConstraintNamespace(dialect) {
		return nil
	}
	kept := make(map[objectidentity.Key]bool)
	for _, ref := range filtered.FeatureObjects.Refs() {
		kept[ref.Key()] = true
	}
	for _, ref := range filtered.PlanningContextObjects.Refs() {
		kept[ref.Key()] = true
	}
	hidden := make(map[objectidentity.Key]bool)
	for _, ref := range schemaext.SchemaNames(read.FeatureObjects) {
		if !kept[ref.Key()] {
			hidden[ref.Key()] = true
		}
	}
	if len(hidden) == 0 {
		return nil
	}
	context, err := filtered.PlanningContextObjects.Merge(read.FeatureObjects.Select(func(ref objectidentity.ID) bool {
		return hidden[ref.Key()]
	}))
	if err != nil {
		return fmt.Errorf("keep the objects the selection hides beside the plan: %w", err)
	}
	filtered.PlanningContextObjects = context
	return nil
}

// namesOutOfScope names each object of read that holds a name in the object
// namespace of its schema and that filtered leaves out, after the names read
// recorded already, on a dialect that keeps the constraints of a schema in
// that namespace. The names include the DEFAULT constraints of columns the
// selection hides, even where it keeps their table
// ([catalog.Database.NamesOutOfScope]). The plan changes nothing a selection
// hides, so a constraint name Ptah derives has to pass over each: measured on
// SQL Server 2025, ADD CONSTRAINT t_n_check fails with error 2714 beside the
// CHECK t_n_check of a table --exclude u hides, and beside a view, a table or
// a function t_n_check --exclude t_n_check hides. The names are sorted
// without case and without repeats. On a dialect where the constraints of a
// schema alone hold the names a primary key can be renamed to
// ([constraintscope.SharesKeyNames]), the constraints are named and nothing else,
// and on any other dialect read's names are kept as they are.
func namesOutOfScope(read, filtered *catalog.Database, dialect string) []catalog.ObjectName {
	if read == nil || filtered == nil || read == filtered {
		return slices.Clone(read.NamesOutOfScope)
	}
	if !sharesConstraintNamespace(dialect) {
		return sortedNames(slices.Concat(read.NamesOutOfScope, keyNamesOutOfScope(read, filtered, dialect)))
	}
	names := slices.Concat(
		read.NamesOutOfScope,
		leftOut(read.Tables, filtered.Tables, func(table catalog.Table) catalog.ObjectName {
			return catalog.ObjectName{Schema: table.Schema, Name: table.Name, Kind: "table"}
		}),
		leftOut(read.Constraints, filtered.Constraints, constraintName),
		leftOut(read.Views, filtered.Views, func(view catalog.View) catalog.ObjectName {
			return catalog.ObjectName{Schema: view.Schema, Name: view.Name, Kind: "view"}
		}),
		leftOut(read.Functions, filtered.Functions, func(function catalog.Function) catalog.ObjectName {
			return catalog.ObjectName{Schema: function.Schema, Name: function.Name, Kind: "function"}
		}),
		leftOut(read.Sequences, filtered.Sequences, func(sequence catalog.Sequence) catalog.ObjectName {
			return catalog.ObjectName{Schema: sequence.Schema, Name: sequence.Name, Kind: "sequence"}
		}),
		leftOut(read.Triggers, filtered.Triggers, func(trigger catalog.Trigger) catalog.ObjectName {
			return catalog.ObjectName{Schema: trigger.Schema, Table: trigger.Table, Name: trigger.Name, Kind: "trigger"}
		}),
	)
	type tableName struct{ schema, name string }
	keptColumns := make(map[tableName][]catalog.Column, len(filtered.Tables))
	for _, table := range filtered.Tables {
		keptColumns[tableName{table.Schema, table.Name}] = table.Columns
	}
	for _, table := range read.Tables {
		names = append(names, leftOut(table.Columns, keptColumns[tableName{table.Schema, table.Name}], func(column catalog.Column) catalog.ObjectName {
			return catalog.ObjectName{Schema: table.Schema, Table: table.Name, Name: column.DefaultConstraintName, Kind: "default"}
		})...)
	}
	return sortedNames(names)
}

// keyNamesOutOfScope names the constraints of read that filtered leaves out and
// that hold a name against a primary key the plan renames in place.
func keyNamesOutOfScope(read, filtered *catalog.Database, dialect string) []catalog.ObjectName {
	described, _ := platform.Lookup(dialect)
	holding := slices.DeleteFunc(slices.Clone(read.Constraints), func(constraint catalog.Constraint) bool {
		return !constraintscope.SharesKeyNames(described, constraint.Type)
	})
	return leftOut(holding, filtered.Constraints, constraintName)
}

func constraintName(constraint catalog.Constraint) catalog.ObjectName {
	return catalog.ObjectName{Schema: constraint.Schema, Table: constraint.TableName, Name: constraint.Name, Kind: "constraint"}
}

// sortedNames is names sorted without case, without repeats and without the
// objects that have no name.
func sortedNames(names []catalog.ObjectName) []catalog.ObjectName {
	names = slices.DeleteFunc(names, func(name catalog.ObjectName) bool { return strings.TrimSpace(name.Name) == "" })
	slices.SortFunc(names, func(a, b catalog.ObjectName) int {
		return strings.Compare(objectNameKey(a), objectNameKey(b))
	})
	return slices.Compact(names)
}

// leftOut names each object of read that kept does not hold, as name gives
// it; two objects are the same when name gives them the same schema, table
// and name.
func leftOut[T any](read, kept []T, name func(T) catalog.ObjectName) []catalog.ObjectName {
	held := make(map[catalog.ObjectName]bool, len(kept))
	for _, object := range kept {
		held[name(object)] = true
	}
	var names []catalog.ObjectName
	for _, object := range read {
		if named := name(object); !held[named] {
			names = append(names, named)
		}
	}
	return names
}

// objectNameKey orders names out of scope by schema, name, kind and table,
// without case.
func objectNameKey(name catalog.ObjectName) string {
	return strings.ToLower(strings.Join([]string{name.Schema, name.Name, name.Kind, name.Table}, "\x00"))
}

// noteNamesOutOfScope asks the selectors about the objects an earlier filter
// took out of the description, which the database still holds, as
// noteTablesOutOfScope asks them about its tables. A constraint and a DEFAULT
// of a table out of scope are answered by that table.
func (s *exclusionState) noteNamesOutOfScope(names []catalog.ObjectName) {
	for _, name := range names {
		switch name.Kind {
		case "table", "view", "function", "sequence":
			s.matches(name.Kind, s.nameCandidates(name.Schema, name.Name)...)
		case "trigger":
			s.matches(name.Kind, s.childNameCandidates(name.Schema, name.Table, name.Name)...)
		}
	}
}

// sharesConstraintNamespace reports whether dialect keeps the constraints of
// a schema in the object namespace its tables and synonyms share; see
// [ptah.run/core/platform/descriptor.Comparison.SharedObjectNamespace].
func sharesConstraintNamespace(dialect string) bool {
	target, found := platform.Lookup(dialect)
	return found && target.Comparison.SharedObjectNamespace.Constraints
}
