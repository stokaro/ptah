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
	"ptah.run/core/schemacapture"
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
//     on the rollback, as the declaration of the CHECK the server named has
//     it, which [RestoredCheckNames] records the same way: unnamed, so the
//     server names it again as the database held it, or, for one the
//     database held disabled, under the name the server gave it, since the
//     statement that disables it names it.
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
		return declared, declared != "" && free(diff, table, held, declared, semantics)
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
// name of its own, keyed by that name, the name prior, the declaration of the
// table before the change, gives the CHECK; diff is the forward change table
// belongs to. A description of a database read
// leaves such a CHECK unnamed, and names one the server holds disabled. It
// answers nil on any other dialect and where the change moves no such CHECK.
func RestoredCheckNames(
	dialect string,
	diff *difftypes.SchemaDiff,
	table difftypes.TableDiff,
	prior schemacapture.TableDeclaration,
	semantics identifier.Semantics,
) map[string]string {
	var restored map[string]string
	for held, name := range releasedCheckNames(dialect, diff, table, semantics) {
		if restored == nil {
			restored = make(map[string]string)
		}
		restored[name] = ""
		if slices.ContainsFunc(prior.Constraints, func(declared schemamodel.Constraint) bool {
			return declared.ServerNamed && strings.EqualFold(declared.Type, "CHECK") && declared.Name == held
		}) {
			restored[name] = held
		}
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
	// takes for a constraint.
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
	// Type is the type of the constraint, such as CHECK or UNIQUE.
	Type string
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
	refusal.Holder, _ = nameHolder(diff, table, held, declared, semantics)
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
	var taken []difftypes.ConstraintIdentity
	for _, table := range diff.TablesModified {
		for held, name := range releasedCheckNames(dialect, diff, table, semantics) {
			if name != held {
				taken = append(taken, constraintscope.Identity(semantics, table.TableName, name))
			}
		}
	}
	var holders []difftypes.ConstraintRemovalInfo
	for _, info := range diff.ConstraintsRemoved {
		holder := constraintscope.Identity(semantics, info.TableName, info.Name)
		if releasable(diff, info, semantics) && slices.ContainsFunc(taken, func(name difftypes.ConstraintIdentity) bool {
			return holder.Table != name.Table && sameName(holder, name)
		}) {
			holders = append(holders, info)
		}
	}
	return holders
}

// free reports whether name, the name held is to come back under on table,
// is one SQL Server takes when the CHECK comes back after the column change:
// at most 128 characters long, and held by no constraint at that point
// ([nameHolder]).
func free(diff *difftypes.SchemaDiff, table difftypes.TableDiff, held catalog.Constraint, name string, semantics identifier.Semantics) bool {
	if utf8.RuneCountInString(name) > maxNameLength {
		return false
	}
	_, taken := nameHolder(diff, table, held, name, semantics)
	return !taken
}

// nameHolder answers the constraint other than held that still holds name in
// the schema of table when held comes back under it, after the column change,
// and false where none does. SQL Server holds constraint names per schema,
// without regard to case under the default collation, and refuses a second
// constraint of a name with error 2714 while the first stands.
//
// Another constraint of table holds the name, whatever the plan does with it.
// A constraint of another table holds it unless the plan removes it
// ([releasable]): [NameHolders] drops that one ahead of the column changes. A
// constraint of a table the plan drops holds it, because the table goes only
// after the column changes. The plan cannot drop the table earlier either:
// its rollback creates the table, constraint included, before the rollback's
// own column change drops the CHECK that took the name.
func nameHolder(
	diff *difftypes.SchemaDiff,
	table difftypes.TableDiff,
	held catalog.Constraint,
	name string,
	semantics identifier.Semantics,
) (Holder, bool) {
	for _, other := range table.Current.Constraints {
		if other.Name != held.Name && strings.EqualFold(other.Name, name) {
			return Holder{Table: table.TableName, Name: other.Name, Type: other.Type}, true
		}
	}
	if diff == nil {
		return Holder{}, false
	}
	wanted := constraintscope.Identity(semantics, table.TableName, name)
	holds := func(tableName, holderName string) bool {
		holder := constraintscope.Identity(semantics, tableName, holderName)
		return holder.Table != wanted.Table && sameName(holder, wanted)
	}
	for _, other := range diff.TablesModified {
		for _, constraint := range other.Current.Constraints {
			if holds(other.TableName, constraint.Name) && !removedReleasable(diff, other.TableName, constraint.Name, semantics) {
				return Holder{Table: other.TableName, Name: constraint.Name, Type: constraint.Type}, true
			}
		}
	}
	for _, info := range diff.ConstraintsRemoved {
		if holds(info.TableName, info.Name) && !releasable(diff, info, semantics) {
			return Holder{Table: info.TableName, Name: info.Name, Type: info.Type}, true
		}
	}
	for _, removed := range diff.TablesRemoved {
		for _, constraint := range removed.Current.Constraints {
			if holds(removed.Name, constraint.Name) {
				return Holder{Table: removed.Name, Name: constraint.Name, Type: constraint.Type}, true
			}
		}
	}
	return Holder{}, false
}

// releasableTypes are the constraint types a plan may drop ahead of the column
// changes when the diff removes one. Nothing depends on a CHECK or a foreign
// key. A primary key or a unique constraint goes with the foreign keys the
// diff removes that reference its table, which the plan drops ahead too; SQL
// Server refuses to drop a key a foreign key still references with error
// 3725.
var releasableTypes = []string{"CHECK", "FOREIGN KEY", "PRIMARY KEY", "UNIQUE"}

// releasable reports whether the plan may drop the constraint info removes
// ahead of the column changes: it is of a type [releasableTypes] holds, and
// diff adds nothing under its name on its table again. [NameHolders] drops
// what this accepts, and [nameHolder] takes what it accepts for gone, so the
// two read the one predicate.
func releasable(diff *difftypes.SchemaDiff, info difftypes.ConstraintRemovalInfo, semantics identifier.Semantics) bool {
	if !slices.ContainsFunc(releasableTypes, func(kind string) bool { return strings.EqualFold(info.Type, kind) }) {
		return false
	}
	removed := constraintscope.Identity(semantics, info.TableName, info.Name)
	return !slices.ContainsFunc(diff.ConstraintsAdded, func(add difftypes.ConstraintAdditionInfo) bool {
		return constraintscope.Identity(semantics, add.TableName, add.Name) == removed
	})
}

// removedReleasable reports whether diff removes the constraint name of table
// as one the plan may drop ahead of the column changes ([releasable]).
func removedReleasable(diff *difftypes.SchemaDiff, table, name string, semantics identifier.Semantics) bool {
	held := constraintscope.Identity(semantics, table, name)
	return slices.ContainsFunc(diff.ConstraintsRemoved, func(info difftypes.ConstraintRemovalInfo) bool {
		return constraintscope.Identity(semantics, info.TableName, info.Name) == held && releasable(diff, info, semantics)
	})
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
