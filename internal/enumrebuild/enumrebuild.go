// Package enumrebuild plans around an enum type that is created again because
// it loses a value or its values change their order. PostgreSQL has no
// statement for either, so the type is renamed out of the way, created as
// declared, and every column of the old type is converted before the old type
// is dropped. The forward planner and the reversal of a migration ask this
// package, so an added value and the rollback that takes it out again follow
// the same rules.
package enumrebuild

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"

	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/internal/pgtypename"
	"ptah.run/internal/routineargs"
	"ptah.run/internal/tableref"
)

// WithConversions returns diff with the type changes that convert the columns
// of each enum rebuilds accepts, as ordinary changes of their tables. The plan
// then treats such a column as any other whose type changes: the views and the
// generated columns that read it leave and come back, and its default is
// released and set again.
//
// A column diff removes, one it gives another type, and a column of a table it
// removes need no conversion: each stops using the old type on its own. diff is
// not changed.
func WithConversions(diff *difftypes.SchemaDiff, rebuilds func(difftypes.EnumDiff) bool, semantics identifier.Semantics) *difftypes.SchemaDiff {
	result := diff
	for _, enum := range diff.EnumsModified {
		if !rebuilds(enum) {
			continue
		}
		for _, conversion := range enum.Conversions {
			result = withTable(result, conversion, semantics)
		}
	}
	return result
}

func withTable(diff *difftypes.SchemaDiff, conversion difftypes.TableDiff, semantics identifier.Semantics) *difftypes.SchemaDiff {
	table := semantics.QualifiedTableIdentityKey(conversion.TableName)
	same := func(name string) bool { return semantics.QualifiedTableIdentityKey(name) == table }
	if slices.ContainsFunc(diff.TablesRemoved.Names(), same) {
		return diff
	}
	result := *diff
	result.TablesModified = slices.Clone(diff.TablesModified)
	at := slices.IndexFunc(result.TablesModified, func(tableDiff difftypes.TableDiff) bool { return same(tableDiff.TableName) })
	if at < 0 {
		result.TablesModified = append(result.TablesModified, conversion)
		slices.SortStableFunc(result.TablesModified, func(a, b difftypes.TableDiff) int { return cmp.Compare(a.TableName, b.TableName) })
		return &result
	}
	tableDiff := &result.TablesModified[at]
	tableDiff.ColumnsModified = slices.Clone(tableDiff.ColumnsModified)
	if !tableDiff.Current.HasTable() {
		tableDiff.Current = conversion.Current
	}
	for _, converted := range conversion.ColumnsModified {
		tableDiff.ColumnsModified = withColumn(*tableDiff, converted, semantics)
	}
	return &result
}

// withColumn is the changed columns of table with converted among them, or as
// they are where the table's changes drop the column. A column they give another
// type has that change already, and converted is the same one: it goes from the
// held type to the declared one.
func withColumn(table difftypes.TableDiff, converted difftypes.ColumnDiff, semantics identifier.Semantics) []difftypes.ColumnDiff {
	column := semantics.ColumnIdentityKey(converted.ColumnName)
	same := func(name string) bool { return semantics.ColumnIdentityKey(name) == column }
	if slices.ContainsFunc(table.ColumnsRemoved.Names(), same) {
		return table.ColumnsModified
	}
	at := slices.IndexFunc(table.ColumnsModified, func(changed difftypes.ColumnDiff) bool { return same(changed.ColumnName) })
	if at < 0 {
		columns := slices.Concat(table.ColumnsModified, []difftypes.ColumnDiff{converted})
		slices.SortStableFunc(columns, func(a, b difftypes.ColumnDiff) int { return cmp.Compare(a.ColumnName, b.ColumnName) })
		return columns
	}
	changed := table.ColumnsModified[at]
	changed.Changes = maps.Clone(changed.Changes)
	if changed.Changes == nil {
		changed.Changes = make(map[string]string, 1)
	}
	changed.Changes["type"], changed.PreviousType = converted.Changes["type"], converted.PreviousType
	table.ColumnsModified[at] = changed
	return table.ColumnsModified
}

// Blockers names what else keeps the old type of enum in use after diff, and
// PostgreSQL has no statement to convert: a domain, a composite type or a range
// built from it, a routine whose signature names it, a foreign key over a
// converted column, which the server refuses while its two ends have different
// types, a key that holds one where target converts no such column, and what
// else reads one; see [tableReaders]. An object diff removes, or rebuilds
// without the enum, is none.
func Blockers(diff *difftypes.SchemaDiff, enum difftypes.EnumDiff, target Target) ([]string, error) {
	names := nameOf(enum, target.Semantics)
	var blockers []string
	for _, routine := range diff.RoutinesKept {
		if names.routine(routine.Parameters, routine.Returns) {
			blockers = append(blockers, "function "+routine.Name)
		}
	}
	for _, routine := range diff.FunctionsModified {
		if names.routine(routine.Desired.Parameters, routine.Desired.Returns) {
			blockers = append(blockers, "function "+routine.FunctionName)
		}
	}
	blockers = slices.Concat(names.types(diff), blockers, foreignKeys(diff, enum, target.Semantics))
	for _, conversion := range enum.Conversions {
		if columns := converted(diff, conversion, target.Semantics); len(columns) > 0 {
			readers, err := tableReaders(conversion, columns, target.Semantics)
			if err != nil {
				return nil, err
			}
			blockers = slices.Concat(blockers, heldKeys(conversion, columns, target), readers)
		}
	}
	return blockers, nil
}

// Refused is the refusal of a plan that creates enum again while blockers use
// it.
func Refused(enum difftypes.EnumDiff, blockers []string) *RefusedError {
	return &RefusedError{Enum: enum.EnumName, Reason: fmt.Sprintf(
		"enum %s %s, so the plan creates the type again, and what uses the old type and cannot be converted stops it: %s; "+
			"take the enum out of each of these in a migration of its own first, or leave the enum as it is with --exclude '%s[type=enum]'",
		enum.EnumName, loss(enum), strings.Join(blockers, ", "), enum.EnumName)}
}

// loss says what an enum's change does to its values.
func loss(enum difftypes.EnumDiff) string {
	if len(enum.ValuesRemoved) > 0 {
		return "loses " + quotedValues(enum.ValuesRemoved)
	}
	return fmt.Sprintf("changes the order of its values from (%s) to (%s)", quotedValues(enum.HeldValues), quotedValues(enum.DeclaredValues))
}

func quotedValues(values []string) string {
	quoted := make([]string, 0, len(values))
	for _, value := range values {
		quoted = append(quoted, "'"+strings.ReplaceAll(value, "'", "''")+"'")
	}
	return strings.Join(quoted, ", ")
}

// enumName is an enum as a signature or a definition may name it.
type enumName struct {
	schema, name string
	// bare reports that the name without a schema means the enum.
	bare bool
}

// nameOf is the name of enum. A name without a schema means the type of the
// default schema where one has that name, and otherwise the enum: a database
// that finds it in another schema has that schema in its search path.
func nameOf(enum difftypes.EnumDiff, semantics identifier.Semantics) enumName {
	ref, ok := tableref.Parse(enum.EnumName)
	if !ok {
		ref = tableref.Ref{Name: enum.EnumName}
	}
	schema := cmp.Or(enum.Schema, ref.Schema, semantics.DefaultSchema)
	return enumName{schema: schema, name: ref.Name, bare: schema == semantics.DefaultSchema || !slices.Contains(enum.Namesakes, semantics.DefaultSchema)}
}

func (n enumName) in(spellings []string) bool {
	return slices.ContainsFunc(spellings, func(spelling string) bool {
		ref, ok := pgtypename.Parse(spelling)
		if !ok || ref.Name != n.name || pgtypename.BuiltIn(spelling) {
			return false
		}
		return ref.Schema == "" && n.bare || ref.Schema != "" && ref.Schema == n.schema
	})
}

func (n enumName) routine(parameters, returns string) bool {
	return n.in(routineargs.ArgumentTypes(parameters)) || n.in(routineargs.ResultTypes(returns))
}

// Renamed is signature, the argument list that addresses a held routine, with
// the enum's type called name. A routine the plan drops keeps the type it was
// created with, which has that name from the rename on.
func Renamed(signature string, enum difftypes.EnumDiff, name string, semantics identifier.Semantics) string {
	names := nameOf(enum, semantics)
	arguments := routineargs.Split(signature)
	for i, argument := range arguments {
		types := routineargs.ArgumentTypes(argument)
		if !names.in(types) {
			continue
		}
		ref, _ := pgtypename.Parse(types[0])
		ref.Name = name
		arguments[i] = strings.TrimSuffix(argument, types[0]) + ref.String()
	}
	return strings.Join(arguments, ", ")
}

// types names the domains, composite types and ranges that are built from the
// enum before and after diff.
func (n enumName) types(diff *difftypes.SchemaDiff) []string {
	changed := make(map[objectidentity.Key]schemaext.ChangeRecord, len(diff.FeatureChanges))
	for _, change := range diff.FeatureChanges {
		if observer, ok := change.Value.(schemaext.TypeObserver); ok {
			if held, found := observer.ObservedType(change.Subject); found {
				changed[held.ID.Key()] = change
			}
		}
	}
	var blockers []string
	for _, held := range schemaext.DefinedTypes(diff.Features.CurrentObjects) {
		if !n.in(held.References) {
			continue
		}
		if change, ok := changed[held.ID.Key()]; ok {
			creator, creates := change.Value.(schemaext.TypeCreator)
			after, stays := schemaext.DefinedType{}, false
			if creates {
				after, stays = creator.CreatedType(change.Subject)
			}
			if !stays || !n.in(after.References) {
				continue
			}
		}
		blockers = append(blockers, fmt.Sprintf("%s %s", kinds[held.ID.Kind], tableref.Canonical(held.ID.Schema.Authored(), held.ID.Name.Source)))
	}
	return blockers
}

// kinds names each kind of defined type in a message.
var kinds = map[objectidentity.Kind]string{
	objectidentity.KindDomain: "domain", objectidentity.KindComposite: "composite type", objectidentity.KindRange: "range type",
}

// foreignKeys names the foreign keys over a converted column that diff keeps.
func foreignKeys(diff *difftypes.SchemaDiff, enum difftypes.EnumDiff, semantics identifier.Semantics) []string {
	var blockers []string
	for _, conversion := range enum.Conversions {
		for _, constraint := range conversion.Current.Constraints {
			if !strings.EqualFold(constraint.Type, "FOREIGN KEY") || !readsConverted(constraint.ColumnNamesOrDefault(), conversion, semantics) ||
				removesConstraint(diff, conversion.TableName, constraint.Name, semantics) {
				continue
			}
			blockers = append(blockers, fmt.Sprintf("foreign key %s of table %s", constraint.Name, conversion.TableName))
		}
	}
	return blockers
}

func readsConverted(columns []string, conversion difftypes.TableDiff, semantics identifier.Semantics) bool {
	return slices.ContainsFunc(columns, func(name string) bool {
		return slices.ContainsFunc(conversion.ColumnsModified, func(converted difftypes.ColumnDiff) bool {
			return semantics.ColumnIdentityKey(converted.ColumnName) == semantics.ColumnIdentityKey(name)
		})
	})
}

func removesConstraint(diff *difftypes.SchemaDiff, table, name string, semantics identifier.Semantics) bool {
	key := semantics.QualifiedTableIdentityKey(table)
	return slices.ContainsFunc(diff.TablesRemoved.Names(), func(removed string) bool { return semantics.QualifiedTableIdentityKey(removed) == key }) ||
		slices.ContainsFunc(diff.ConstraintsRemoved, func(removed difftypes.ConstraintRemovalInfo) bool {
			return removed.Name == name && semantics.QualifiedTableIdentityKey(removed.TableName) == key
		})
}
