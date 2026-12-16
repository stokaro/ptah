// Package sqlservercolumnchange decides what stands in the way of a column
// change on SQL Server: which CHECK constraints a plan takes out of the way and
// adds back, the name each comes back under, and which dependents refuse the
// change outright.
//
// It is a package of its own because two callers have to agree on it. The SQL
// Server planner drops and adds the CHECKs, and the rollback projects the table
// the forward plan leaves. A CHECK the server named comes back under a name Ptah
// derives, so the projection has to hold that name, or the rollback drops a
// name the database no longer has. Two copies of the rule agree when the second
// is written and stop agreeing when the first changes.
package sqlservercolumnchange

import (
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/constraintscope"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// Columns is what the column changes of one table ask of the objects that read
// those columns. Each set holds column identity keys.
//
// Measured on SQL Server 2025, ALTER COLUMN fails with Msg 5074 and Msg 4922
// while an object that reads the column stands, for the changes each set
// names.
type Columns struct {
	// Released holds the columns whose type or collation changes. A CHECK
	// that reads one is dropped ahead of the change and added back after it:
	// the server refuses int to bigint, varchar to nvarchar, a move to max and
	// a collation change under a CHECK, enabled or disabled alike.
	Released map[string]bool
	// IndexBlocked holds the columns whose change an index or a unique
	// constraint refuses, as a key or an included column: a collation change,
	// a type change [indexTakesTypeChange] does not accept, and NULL to NOT
	// NULL.
	IndexBlocked map[string]bool
	// PrimaryKeyBlocked holds the columns whose change a primary key refuses:
	// what an index refuses, and NOT NULL to NULL.
	PrimaryKeyBlocked map[string]bool
	// ComputedBlocked holds every column whose type, collation or nullability
	// changes. A computed column takes none of them, not even a longer varchar.
	ComputedBlocked map[string]bool
}

// ColumnsOf answers what the column changes of table ask of the objects that
// read the columns.
func ColumnsOf(table difftypes.TableDiff, semantics identifier.Semantics) Columns {
	columns := Columns{
		Released:          make(map[string]bool),
		IndexBlocked:      make(map[string]bool),
		PrimaryKeyBlocked: make(map[string]bool),
		ComputedBlocked:   make(map[string]bool),
	}
	for _, column := range table.ColumnsModified {
		typeChange := strings.TrimSpace(column.Changes["type"])
		collationChange := strings.TrimSpace(column.Changes["collation"])
		nullableChange := strings.TrimSpace(column.Changes["nullable"])
		if typeChange == "" && collationChange == "" && nullableChange == "" {
			continue
		}
		key := semantics.ColumnIdentityKey(column.ColumnName)
		columns.ComputedBlocked[key] = true
		keyRefused := collationChange != "" || (typeChange != "" && !indexTakesTypeChange(typeChange))
		if typeChange != "" || collationChange != "" {
			columns.Released[key] = true
		}
		if keyRefused || nullableChange == "true -> false" {
			columns.IndexBlocked[key] = true
		}
		if keyRefused || nullableChange == "false -> true" {
			columns.PrimaryKeyBlocked[key] = true
		}
	}
	return columns
}

// indexTakesTypeChange reports whether a column's type change, written as
// `held -> declared`, may meet an index, a primary key or a unique constraint
// that reads the column, as a key or as an included column.
//
// Measured on SQL Server 2025, the server takes a longer length of varchar,
// nvarchar or varbinary short of max, and refuses with Msg 5074 a shorter
// one, a move to max, char(10) to char(20), decimal(10,2) to decimal(12,2)
// and datetime2(7) to datetime2(3). A shorter length passes here all the
// same: it is the rollback of every longer one, so refusing it refuses the
// migration that widens the column, and the server refuses it when the
// rollback runs.
func indexTakesTypeChange(change string) bool {
	held, declared, found := strings.Cut(change, " -> ")
	if !found {
		return false
	}
	heldBase, heldArgs := splitType(held)
	declaredBase, declaredArgs := splitType(declared)
	if heldBase != declaredBase || !slices.Contains([]string{"varchar", "nvarchar", "varbinary"}, heldBase) {
		return false
	}
	_, heldErr := strconv.Atoi(heldArgs)
	_, declaredErr := strconv.Atoi(declaredArgs)
	return heldErr == nil && declaredErr == nil
}

// splitType answers the base name of a type and its arguments, both in lower
// case: `VARCHAR(MAX)` is `varchar` and `max`.
func splitType(spelled string) (base, args string) {
	spelled = strings.ToLower(strings.TrimSpace(spelled))
	base, args, _ = strings.Cut(spelled, "(")
	return strings.TrimSpace(base), strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(args), ")"))
}

// Reads reports whether the SQL Server expression names one of the columns,
// given as identity keys. It reads every identifier the expression holds,
// bracketed, quoted or bare, so a function name that is also a column name
// counts: the cost of a wrong match is a CHECK dropped and added back.
func Reads(expression string, columns map[string]bool, semantics identifier.Semantics) bool {
	return len(readColumns(expression, func(key string) bool { return columns[key] }, semantics)) > 0
}

// maxNameLength is the longest name SQL Server takes for a constraint, in
// characters. A longer one is refused with error 103.
const maxNameLength = 128

// ReleasedCheckName answers the name the CHECK held on table comes back under
// when the plan takes it out of the way of a column change, and false where
// the plan has none to give it.
//
//   - A CHECK the declaration names under the name the database holds keeps
//     it.
//   - A CHECK the server named, CK__t__n__4AB81AF0, comes back under the name
//     of the declared CHECK the comparison paired it with
//     ([difftypes.TableDiff.ServerNamedChecks]): t_n_check for one written on
//     n in a SQL file, t_check for a check block of the document schema
//     inspect writes. The next plan pairs the two by name, and the rollback
//     drops a name the plan wrote. Added back unnamed, the server names it
//     again with a hash no file can know, and the rollback's drop of the old
//     name fails with error 3728. Where the comparison paired it with no
//     named declaration, or the name is not free ([free]), there is none,
//     and [RefusalOf] says why.
//   - A CHECK the forward plan added back under a name of its own comes back,
//     on the rollback, unnamed, so the server names it again as the database
//     held it, which [RestoredCheckNames] records the same way.
//   - Any other CHECK comes back under its own name.
//
// diff is the change table belongs to: a constraint of another table can hold
// the name.
func ReleasedCheckName(diff *difftypes.SchemaDiff, table difftypes.TableDiff, held catalog.Constraint, semantics identifier.Semantics) (string, bool) {
	if declaresName(table, held.Name) {
		return held.Name, true
	}
	declared, paired := table.ServerNamedChecks[held.Name]
	switch {
	case paired && held.GeneratedName:
		return declared, declared != "" && free(diff, table, declared, semantics)
	case paired:
		return declared, true
	case held.GeneratedName:
		return "", false
	default:
		return held.Name, true
	}
}

// ProjectReleasedChecks renames, in constraints, each CHECK the server named
// that a SQL Server column change of table takes out of the way, to the name
// [ReleasedCheckName] gives it: the table the forward plan leaves holds it
// under that name. constraints is the projection of table's held
// constraints, and diff the change table belongs to; on any other dialect it
// is left as it stands.
func ProjectReleasedChecks(
	dialect string,
	diff *difftypes.SchemaDiff,
	table difftypes.TableDiff,
	constraints []catalog.Constraint,
	semantics identifier.Semantics,
) {
	renamed := releasedCheckNames(dialect, diff, table, semantics)
	for i, constraint := range constraints {
		if name, found := renamed[constraint.Name]; found {
			constraints[i].Name, constraints[i].GeneratedName = name, false
		}
	}
}

// RestoredCheckNames answers the pairing a rollback of the forward change of
// table reads ([difftypes.TableDiff.ServerNamedChecks]): for each CHECK the
// server named that a SQL Server column change of table adds back under a
// name of its own, keyed by that name, an empty name, so the rollback adds it
// back unnamed and the server names it again, as the database held it. One
// the database held disabled is disabled by its condition after it comes
// back ([ast.DisableConstraintOperation.GeneratedName]): the name the server
// gave it in the database the migration was made from is one no other
// database gave it (stokaro/ptah#7461). diff is the forward change table
// belongs to. It answers nil on any other dialect and where the change moves
// no such CHECK.
func RestoredCheckNames(
	dialect string,
	diff *difftypes.SchemaDiff,
	table difftypes.TableDiff,
	semantics identifier.Semantics,
) map[string]string {
	var restored map[string]string
	for _, name := range releasedCheckNames(dialect, diff, table, semantics) {
		if restored == nil {
			restored = make(map[string]string)
		}
		restored[name] = ""
	}
	return restored
}

// releasedCheckNames answers, keyed by the name the server gave it, the name
// each CHECK the server named that a SQL Server column change of table takes
// out of the way comes back under ([ReleasedCheckName]). The CHECK is read as
// the database holds it, before the forward plan enables or disables it, as
// the planner reads it.
func releasedCheckNames(dialect string, diff *difftypes.SchemaDiff, table difftypes.TableDiff, semantics identifier.Semantics) map[string]string {
	if dialect != platform.SQLServer {
		return nil
	}
	released := ColumnsOf(table, semantics).Released
	if len(released) == 0 {
		return nil
	}
	renamed := make(map[string]string)
	for _, held := range table.Current.Constraints {
		if !held.GeneratedName || !strings.EqualFold(held.Type, "CHECK") || held.CheckClause == nil ||
			!Reads(*held.CheckClause, released, semantics) {
			continue
		}
		if name, ok := ReleasedCheckName(diff, table, held, semantics); ok {
			renamed[held.Name] = name
		}
	}
	return renamed
}

// Refusal says why [ReleasedCheckName] gives a CHECK the server named no name
// to come back under.
type Refusal struct {
	// Name is the name of the declared CHECK the comparison pairs the CHECK
	// with. It is empty where the comparison pairs it with no named
	// declaration.
	Name string
	// TooLong reports that Name is longer than the 128 characters SQL Server
	// takes for a constraint. A comparison over a connection refuses such a
	// name before a plan exists, whether a SQL file, an HCL file or Go
	// entities declare it. A diff compared without one, from a catalog read
	// earlier, reaches the planner with it.
	TooLong bool
	// Holder is the constraint that still holds Name when the CHECK comes
	// back, where one does ([free]). Its Name is empty where none does.
	Holder Holder
}

// Holder is a constraint that holds a name in the schema of a table.
type Holder struct {
	// Table is the table the constraint is on, as the diff spells it.
	Table string
	// Name is the name of the constraint as the database holds it.
	Name string
	// Type is the type of the constraint, such as CHECK, UNIQUE or DEFAULT.
	Type string
	// Kept reports that the name stays held past the column change: the plan
	// keeps the constraint, or drops it and adds a constraint under its name
	// again. Dropping it in a change of its own then frees nothing. Where Kept
	// is false, the plan drops the constraint, or its table, only after the
	// column change.
	Kept bool
}

// RefusalOf answers why [ReleasedCheckName] gives held, a CHECK of table, no
// name to come back under. It is meant for a CHECK that ReleasedCheckName
// refuses, and diff is the change table belongs to.
func RefusalOf(diff *difftypes.SchemaDiff, table difftypes.TableDiff, held catalog.Constraint, semantics identifier.Semantics) Refusal {
	declared, paired := table.ServerNamedChecks[held.Name]
	if !paired || declared == "" {
		return Refusal{}
	}
	refusal := Refusal{Name: declared, TooLong: utf8.RuneCountInString(declared) > maxNameLength}
	refusal.Holder, _ = nameHolder(diff, table, declared, semantics)
	return refusal
}

// NameHolders answers, in the order diff lists its removals, the constraints
// diff removes from one table that hold, in the schema of another, the name a
// CHECK the server named comes back under there ([ReleasedCheckName]). A plan
// drops each ahead of the column changes, with the foreign keys diff removes
// that reference a key among them: SQL Server holds constraint names per
// schema and refuses the second of a name with error 2714, and the plan drops
// the constraints the declaration leaves out only after the column changes
// add their CHECKs back. It answers nil on any other dialect.
func NameHolders(dialect string, diff *difftypes.SchemaDiff, semantics identifier.Semantics) []difftypes.ConstraintRemovalInfo {
	if diff == nil || dialect != platform.SQLServer {
		return nil
	}
	taken := takenNames(dialect, diff, semantics)
	var holders []difftypes.ConstraintRemovalInfo
	for _, info := range diff.ConstraintsRemoved {
		if releasable(diff, info, semantics) && holdsTakenName(info, taken, semantics) {
			holders = append(holders, info)
		}
	}
	return holders
}

// DefaultNameHolders answers, in the order diff lists its removals, the
// constraints diff removes that hold, in the schema of their table, the name
// a DEFAULT takes that the column changes write: the default of a column a
// modified table adds, and the default of a column whose default, its name or
// its type changes, each under the name the declaration gives it. A plan
// drops each ahead of the column changes, as it drops the holders
// [NameHolders] answers: SQL Server holds the names of constraints and
// defaults in one namespace per schema and refuses the second of a name with
// error 2714, and the plan drops the constraints the declaration leaves out
// only after the column changes. Measured on SQL Server 2025: the rollback of
// a change that drops u.m CONSTRAINT t_n_check DEFAULT 0 and adds a CHECK
// t_n_check to t adds the default back while the CHECK stands, and fails
// (stokaro/ptah#7467). It answers nil on any other dialect.
func DefaultNameHolders(dialect string, diff *difftypes.SchemaDiff, semantics identifier.Semantics) []difftypes.ConstraintRemovalInfo {
	if diff == nil || dialect != platform.SQLServer {
		return nil
	}
	var taken []difftypes.ConstraintIdentity
	takes := func(table string, field schemamodel.Field) {
		if field.DefaultConstraintName != "" && (field.Default != "" || field.DefaultExpr != "" || field.DefaultSet) {
			taken = append(taken, constraintscope.Identity(semantics, table, field.DefaultConstraintName))
		}
	}
	for _, table := range diff.TablesModified {
		for _, column := range table.ColumnsAdded {
			takes(table.TableName, column)
		}
		for _, column := range table.ColumnsModified {
			if slices.ContainsFunc([]string{"default", "default_expr", "default_name", "type"}, func(key string) bool {
				_, changed := column.Changes[key]
				return changed
			}) {
				takes(table.TableName, column.Desired)
			}
		}
	}
	if len(taken) == 0 {
		return nil
	}
	var holders []difftypes.ConstraintRemovalInfo
	for _, info := range diff.ConstraintsRemoved {
		holder := constraintscope.Identity(semantics, info.TableName, info.Name)
		if releasable(diff, info, semantics) && slices.ContainsFunc(taken, func(name difftypes.ConstraintIdentity) bool {
			return sameName(holder, name)
		}) {
			holders = append(holders, info)
		}
	}
	return holders
}

// RenamedNameHolders answers, in the order diff lists its removals, the
// additions that rename in place a constraint of one table holding, in the
// schema of another, the name a CHECK the server named comes back under there
// ([ReleasedCheckName]). The plan renames such a key ahead of the column
// changes rather than where it renames keys, after the CHECKs come back:
// SQL Server refuses the CHECK while the key holds the name, with error 2714,
// and a plan that dropped the key instead would leave the table without one
// and rename the CHECK. It answers nil on any other dialect.
func RenamedNameHolders(dialect string, diff *difftypes.SchemaDiff, semantics identifier.Semantics) []difftypes.ConstraintAdditionInfo {
	if diff == nil || dialect != platform.SQLServer {
		return nil
	}
	taken := takenNames(dialect, diff, semantics)
	removed := make(map[difftypes.ConstraintIdentity]difftypes.ConstraintRemovalInfo, len(diff.ConstraintsRemoved))
	for _, info := range diff.ConstraintsRemoved {
		removed[constraintscope.Identity(semantics, info.TableName, info.Name)] = info
	}
	var renames []difftypes.ConstraintAdditionInfo
	// Primary key renames arrive in dependency order. Walking backward
	// also moves each key that must free a name for an early rename.
	for i := len(diff.ConstraintsAdded) - 1; i >= 0; i-- {
		rename := diff.ConstraintsAdded[i]
		source := constraintscope.Identity(semantics, rename.TableName, rename.RenamedFrom)
		info, found := removed[source]
		if !found || !holdsTakenName(info, taken, semantics) {
			continue
		}
		renames = append(renames, rename)
		if constraintscope.PrimaryKeyRename(rename) {
			taken = append(taken, constraintscope.Identity(semantics, rename.TableName, rename.Name))
		}
	}
	slices.Reverse(renames)
	return renames
}

// takenNames answers the names the CHECKs the server named that a SQL Server
// column change takes out of the way come back under, where each differs from
// the name the server gave, each in the schema of its table.
func takenNames(dialect string, diff *difftypes.SchemaDiff, semantics identifier.Semantics) []difftypes.ConstraintIdentity {
	var taken []difftypes.ConstraintIdentity
	for _, name := range TakenNames(dialect, diff, semantics) {
		taken = append(taken, name.identity)
	}
	return taken
}

// holdsTakenName reports whether info, a constraint diff removes, holds one
// of taken on a table other than the one that name comes back on.
func holdsTakenName(info difftypes.ConstraintRemovalInfo, taken []difftypes.ConstraintIdentity, semantics identifier.Semantics) bool {
	holder := constraintscope.Identity(semantics, info.TableName, info.Name)
	return slices.ContainsFunc(taken, func(name difftypes.ConstraintIdentity) bool {
		return holder.Table != name.Table && sameName(holder, name)
	})
}

// free reports whether name, the name a CHECK of table is to come back under,
// is one SQL Server takes when the CHECK comes back after the column change:
// at most 128 characters long, and held by no constraint at that point
// ([nameHolder]).
func free(diff *difftypes.SchemaDiff, table difftypes.TableDiff, name string, semantics identifier.Semantics) bool {
	if utf8.RuneCountInString(name) > maxNameLength {
		return false
	}
	_, taken := nameHolder(diff, table, name, semantics)
	return !taken
}

// nameHolder answers the constraint that still holds name in the schema of
// table when a CHECK of table comes back under it, after the column change,
// and false where none does. SQL Server holds constraint names per schema,
// without regard to case under the default collation, and refuses a second
// constraint of a name with error 2714 while the first stands. The CHECK
// itself never holds name: one declared under its own name, in any case, keeps
// that name ([declaresName]) and is not asked about.
//
// It reads every constraint the database holds: those of table, of the
// tables diff changes or drops, and of the tables diff does not touch, which
// the comparison records ([difftypes.TableDiff.CheckNameHolders]), defaults
// included. Each holds the name unless [fate] finds the plan drops it ahead
// of the column changes, or, for a default, [defaultLeaves] finds the column
// changes drop or rename it.
func nameHolder(diff *difftypes.SchemaDiff, table difftypes.TableDiff, name string, semantics identifier.Semantics) (Holder, bool) {
	wanted := constraintscope.Identity(semantics, table.TableName, name)
	candidates := make([]Holder, 0, len(table.Current.Constraints))
	for _, constraint := range table.Current.Constraints {
		candidates = append(candidates, Holder{Table: table.TableName, Name: constraint.Name, Type: constraint.Type})
	}
	if diff != nil {
		for _, other := range diff.TablesModified {
			for _, constraint := range other.Current.Constraints {
				candidates = append(candidates, Holder{Table: other.TableName, Name: constraint.Name, Type: constraint.Type})
			}
		}
		for _, info := range diff.ConstraintsRemoved {
			candidates = append(candidates, Holder{Table: info.TableName, Name: info.Name, Type: info.Type})
		}
		for _, removed := range diff.TablesRemoved {
			for _, constraint := range removed.Current.Constraints {
				candidates = append(candidates, Holder{Table: removed.Name, Name: constraint.Name, Type: constraint.Type})
			}
		}
	}
	for _, constraint := range table.CheckNameHolders[name] {
		if strings.EqualFold(constraint.Type, "DEFAULT") && defaultLeaves(diff, constraint, semantics) {
			continue
		}
		candidates = append(candidates, Holder{Table: constraint.QualifiedTableName(), Name: constraint.Name, Type: constraint.Type})
	}
	for _, candidate := range candidates {
		identity := constraintscope.Identity(semantics, candidate.Table, candidate.Name)
		if !sameName(identity, wanted) {
			continue
		}
		released, kept := fate(diff, candidate.Table, candidate.Name, identity.Table != wanted.Table, semantics)
		if !released {
			candidate.Kept = kept
			return candidate, true
		}
	}
	return Holder{}, false
}

// defaultLeaves reports whether the plan takes the default held, which holds
// the name a CHECK comes back under, out of the way ahead of the CHECKs: the
// declaration drops the default of its column, or gives it another name. The
// plan drops or renames a default with the column changes,
// on whichever table, and adds the CHECKs back after them. A default the
// declaration leaves unnamed keeps the name it holds.
//
// A default whose column the declaration drops leaves too, with its column.
// The SQL Server planner refuses that drop, and says why; counted as kept,
// the default would be refused here first, under a reason that is not the
// one that stops the plan.
func defaultLeaves(diff *difftypes.SchemaDiff, held catalog.Constraint, semantics identifier.Semantics) bool {
	if diff == nil {
		return false
	}
	holder := constraintscope.Identity(semantics, held.QualifiedTableName(), held.Name)
	for _, table := range diff.TablesModified {
		owner := constraintscope.Identity(semantics, table.TableName, held.Name)
		if owner.Schema != holder.Schema || owner.Table != holder.Table {
			continue
		}
		if slices.ContainsFunc(table.ColumnsRemoved, func(field schemamodel.Field) bool {
			return semantics.ColumnIdentityKey(field.Name) == semantics.ColumnIdentityKey(held.ColumnName)
		}) {
			return true
		}
		for _, column := range table.ColumnsModified {
			if !strings.EqualFold(column.ColumnName, held.ColumnName) {
				continue
			}
			// A name the declaration gives the default is never the name the
			// CHECK comes back under: a derived CHECK name is numbered past
			// every name the schema declares, in any case.
			if _, declared, renamed := strings.Cut(column.Changes["default_name"], " -> "); renamed && declared != "" {
				return true
			}
			return slices.ContainsFunc([]string{"default", "default_expr"}, func(key string) bool {
				change, changed := column.Changes[key]
				_, declared, _ := strings.Cut(change, " -> ")
				return changed && strings.TrimSpace(declared) == ""
			})
		}
	}
	return false
}

// fate answers what the plan does with the constraint name of table, which
// holds the name a CHECK comes back under. released reports that the plan
// takes it out of the way ahead of the column changes, which it does for a
// constraint of another table (elsewhere) that diff removes: it drops one
// [releasable] accepts and renames one diff renames in place
// ([RenamedNameHolders]). kept reports that the name stays held past the
// column changes ([Holder.Kept]): the plan keeps the constraint, adds one
// under its name again, or renames one of the CHECK's own table only where it
// renames keys, after the CHECKs come back.
//
// A constraint of a table the plan drops holds the name until the table goes,
// after the column changes. The plan cannot drop the table earlier either:
// its rollback creates the table, constraint included, before the rollback's
// own column change drops the CHECK that took the name. Another constraint of
// the CHECK's own table is not released either, whatever the plan does with
// it.
func fate(diff *difftypes.SchemaDiff, table, name string, elsewhere bool, semantics identifier.Semantics) (released, kept bool) {
	if diff == nil {
		return false, true
	}
	identity := constraintscope.Identity(semantics, table, name)
	if slices.ContainsFunc(diff.TablesRemoved, func(removed difftypes.TableRemoval) bool {
		dropped := constraintscope.Identity(semantics, removed.Name, name)
		return dropped.Schema == identity.Schema && dropped.Table == identity.Table
	}) {
		return false, false
	}
	for _, info := range diff.ConstraintsRemoved {
		if constraintscope.Identity(semantics, info.TableName, info.Name) != identity {
			continue
		}
		_, renamed := renamedAway(diff, info, semantics)
		switch {
		case addedAgain(diff, info, semantics):
			return false, true
		case renamed:
			return elsewhere, !elsewhere
		case releasable(diff, info, semantics):
			return elsewhere, false
		default:
			return false, false
		}
	}
	return false, true
}

// renamedAway answers the addition of diff that renames in place the
// constraint info removes: a key the declaration gives another name keeps its
// columns, and the plan renames it with sp_rename rather than dropping it
// ([difftypes.ConstraintAdditionInfo.RenamedFrom]). The old name stays held
// until the rename runs.
func renamedAway(diff *difftypes.SchemaDiff, info difftypes.ConstraintRemovalInfo, semantics identifier.Semantics) (difftypes.ConstraintAdditionInfo, bool) {
	removed := constraintscope.Identity(semantics, info.TableName, info.Name)
	for _, add := range diff.ConstraintsAdded {
		if add.RenamedFrom != "" && constraintscope.Identity(semantics, add.TableName, add.RenamedFrom) == removed {
			return add, true
		}
	}
	return difftypes.ConstraintAdditionInfo{}, false
}

// addedAgain reports whether diff adds a constraint under the name info
// removes, on its table. A key the declaration renames in place is not added
// again: diff removes it under its old name and adds it under the new one,
// with [difftypes.ConstraintAdditionInfo.RenamedFrom] naming the old one, and
// the plan moves the name away with sp_rename ([renamedAway]).
func addedAgain(diff *difftypes.SchemaDiff, info difftypes.ConstraintRemovalInfo, semantics identifier.Semantics) bool {
	removed := constraintscope.Identity(semantics, info.TableName, info.Name)
	return slices.ContainsFunc(diff.ConstraintsAdded, func(add difftypes.ConstraintAdditionInfo) bool {
		return constraintscope.Identity(semantics, add.TableName, add.Name) == removed
	})
}

// releasableTypes are the constraint types a plan may drop ahead of the column
// changes when the diff removes one. Nothing depends on a CHECK or a foreign
// key. A primary key or a unique constraint goes with the foreign keys the
// diff removes that reference its table, which the plan drops ahead too; SQL
// Server refuses to drop a key a foreign key still references with error
// 3725.
var releasableTypes = []string{"CHECK", "FOREIGN KEY", "PRIMARY KEY", "UNIQUE"}

// releasable reports whether the plan may drop the constraint info removes
// ahead of the column changes: it is of a type [releasableTypes] holds, diff
// adds nothing under its name on its table again, and diff does not rename it
// in place, which keeps it ([renamedAway]). [NameHolders] drops what this
// accepts on another table, and [fate] takes what it accepts there for gone,
// so the two read the one predicate.
func releasable(diff *difftypes.SchemaDiff, info difftypes.ConstraintRemovalInfo, semantics identifier.Semantics) bool {
	_, renamed := renamedAway(diff, info, semantics)
	return slices.ContainsFunc(releasableTypes, func(kind string) bool { return strings.EqualFold(info.Type, kind) }) &&
		!addedAgain(diff, info, semantics) && !renamed
}

// sameName reports whether two constraints share a name in one schema. SQL
// Server compares names without regard to case under its default collation.
func sameName(a, b difftypes.ConstraintIdentity) bool {
	return a.Schema == b.Schema && strings.EqualFold(a.Name, b.Name)
}

// declaresName reports whether the declaration of table holds a CHECK under
// name.
func declaresName(table difftypes.TableDiff, name string) bool {
	if slices.ContainsFunc(table.Desired.Constraints, func(declared schemamodel.Constraint) bool {
		return strings.EqualFold(declared.Type, "CHECK") && !declared.NameDerived && strings.EqualFold(declared.Name, name)
	}) {
		return true
	}
	return slices.ContainsFunc(table.Desired.Fields, func(field schemamodel.Field) bool {
		return field.Check != "" && strings.EqualFold(field.CheckName, name)
	})
}

// readColumns answers, in order and once each, the identity keys of the
// identifiers the expression holds that known accepts.
func readColumns(expression string, known func(key string) bool, semantics identifier.Semantics) []string {
	var read []string
	lex := lexer.NewLexerWithOptions(expression, dialectlexer.Options(platform.SQLServer))
	for {
		token := lex.NextToken()
		switch token.Type {
		case lexer.TokenEOF:
			return read
		case lexer.TokenIdentifier:
			key := semantics.ColumnIdentityKey(unquoteIdentifier(token.Value))
			if known(key) && !slices.Contains(read, key) {
				read = append(read, key)
			}
		}
	}
}

// unquoteIdentifier removes the brackets or double quotes around an
// identifier, undoing the doubled closing character inside.
func unquoteIdentifier(spelled string) string {
	switch {
	case len(spelled) >= 2 && spelled[0] == '[' && spelled[len(spelled)-1] == ']':
		return strings.ReplaceAll(spelled[1:len(spelled)-1], "]]", "]")
	case len(spelled) >= 2 && spelled[0] == '"' && spelled[len(spelled)-1] == '"':
		return strings.ReplaceAll(spelled[1:len(spelled)-1], `""`, `"`)
	default:
		return spelled
	}
}
