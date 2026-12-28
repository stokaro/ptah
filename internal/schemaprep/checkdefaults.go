package schemaprep

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/pgname"
)

// AssignDefaultCheckNames returns database with a name on every table CHECK it
// leaves unnamed, on a dialect where Ptah writes that name rather than the
// server ([namesTableChecks]). On any other dialect it returns database as it
// is, since that server names the CHECK itself and the comparison looks for
// the name it gives.
//
// A server that refuses a CHECK without a name ([descriptor.CheckNamingRequired])
// takes the name an entry of the table's checks list takes: `<table>_check`,
// then `<table>_check1` and on. A server that would name it with a hash
// ([descriptor.ConstraintNamingServerHash]) takes [WrittenTableCheckName]. Each
// is numbered past the names the table's constraints declare and the names its
// columns' CHECKs take, and on a server that keeps constraint names per schema,
// past the names of every table of the schema. A render, a plan and a
// comparison of the same schema all read the CHECK under that name, so the
// constraint the first apply creates is the one the next comparison finds.
// Left unnamed, the comparison keys the declared CHECK by its definition and
// the one the server holds by the name the server gave it, and the two never
// pair.
//
// On a server that would name a column's CHECK with a hash, each column CHECK
// the declaration leaves unnamed takes a name first, written on the field
// ([schemamodel.Field.CheckNameDerived]): `<table>_<column>_check`, numbered
// `<table>_<column>_check1` and on past the names every table of the schema
// declares and the names the columns before it took, in the order of the
// tables. SQL Server keeps constraint names per schema and refuses a second
// one with error 2714, so a number counted over the table alone gives the
// CHECK a name another table holds. A render, a plan and a comparison read the
// name from the field, so all three number it over the same set.
//
// The input is not modified; a database that needs no name is returned as it
// is, and one that does is a copy with its own constraint and field lists.
func AssignDefaultCheckNames(database *schemamodel.Database, dialect string) *schemamodel.Database {
	// With no pairing there is nothing to fail, and nothing reads the context.
	assigned, _ := assignCheckNames(context.Background(), database, dialect, nil)
	return assigned
}

// HeldCheck is a CHECK constraint a compared database holds on a table.
type HeldCheck struct {
	// Name is the name the database holds the CHECK under.
	Name string
	// Expression is its condition, as the database reports it.
	Expression string
}

// CheckPairing tells [AssignCheckNamesAgainst] which CHECKs a compared
// database holds and which of them a declared CHECK is.
type CheckPairing interface {
	// Held returns the CHECKs the database holds on table, in a fixed order.
	Held(table schemamodel.Table) []HeldCheck
	// Match answers, for each of expressions declared on table, which of
	// candidates is the same CHECK: alike[i][j] reports whether
	// expressions[i] and candidates[j] are one constraint, and alike holds
	// one row of len(candidates) entries for each expression. candidates are
	// CHECKs Held returned that no declaration names. One call answers every
	// unnamed CHECK of the table, so a pairing that asks a server asks it
	// once for the table.
	Match(ctx context.Context, table schemamodel.Table, expressions []string, candidates []HeldCheck) (alike [][]bool, err error)
}

// HeldNamesBesideChecks is implemented by a [CheckPairing] whose database
// holds names a CHECK name Ptah derives passes over beside the ones the
// declaration holds ([NamesBesideChecks]): the names its objects hold when the
// plan starts. A security policy the declaration does not describe keeps its
// name past the plan, and a feature object the plan drops is dropped after the
// tables change, so each holds its name when the CHECK is added
// ([FeatureNamesBesideChecks]).
type HeldNamesBesideChecks interface {
	// HeldNamesBesideChecks returns the names the database holds in the
	// object namespace of schema, empty for the dialect's default schema.
	HeldNamesBesideChecks(schema string) []string
}

// heldNamesBesideChecks returns what pairing answers as
// [HeldNamesBesideChecks] for schema, and nil for a pairing that does not.
func heldNamesBesideChecks(pairing CheckPairing, schema string) []string {
	if held, ok := pairing.(HeldNamesBesideChecks); ok {
		return held.HeldNamesBesideChecks(schema)
	}
	return nil
}

// AssignCheckNamesAgainst is [AssignDefaultCheckNames] for a comparison with a
// database that pairing describes. Before the numbering, each unnamed table
// CHECK takes the name of the first held CHECK of its table that pairing
// matches, among those no declared CHECK names and no other unnamed CHECK has
// taken. The numbering then names the rest past every name taken so far,
// and past the names a pairing that is a [HeldNamesBesideChecks] answers.
//
// Without the pairing, the names follow the order of the declarations, so a
// swap of two unnamed CHECKs, or a named CHECK beside them that takes the first
// name, gives every CHECK after it another name, and the comparison drops and
// adds each one. An error from Match is returned with a nil database.
func AssignCheckNamesAgainst(
	ctx context.Context, database *schemamodel.Database, dialect string, pairing CheckPairing,
) (*schemamodel.Database, error) {
	return assignCheckNames(ctx, database, dialect, pairing)
}

// assignCheckNames names the unnamed table CHECKs of database as
// [AssignCheckNamesAgainst] says, and as [AssignDefaultCheckNames] says when
// pairing is nil.
func assignCheckNames(ctx context.Context, database *schemamodel.Database, dialect string, pairing CheckPairing) (*schemamodel.Database, error) {
	if database == nil || !namesTableChecks(dialect) {
		return database, nil
	}
	namesColumns := writesHashedCheckNames(dialect) && slices.ContainsFunc(database.Fields, unnamedColumnCheck)
	renames := describe(dialect).objectNamespace.Constraints && slices.ContainsFunc(database.Constraints, derivedCheck)
	if !namesColumns && !renames && !slices.ContainsFunc(database.Constraints, unnamedCheck) {
		return database, nil
	}
	assigned := *database
	assigned.Constraints = slices.Clone(database.Constraints)
	takenIn := namesTakenBeforeNaming(&assigned, dialect, pairing)
	if namesColumns {
		assigned.Fields = slices.Clone(database.Fields)
		nameColumnChecks(&assigned, takenIn, dialect)
	}
	// After the columns: the reader passed the table CHECK over the names
	// the columns' CHECKs take, and the columns keep them.
	if renames {
		renameDerivedChecksHeldTwice(&assigned, takenIn, dialect, pairing)
	}
	for _, table := range assigned.Tables {
		scope := checkNameScope(table, dialect)
		for _, name := range ColumnCheckNames(table, assigned.Fields, assigned.Constraints, dialect) {
			takenIn[scope].add(name)
		}
	}
	for _, table := range assigned.Tables {
		taken := takenIn[checkNameScope(table, dialect)]
		if pairing != nil {
			if err := pairHeldChecks(ctx, &assigned, table, taken, pairing); err != nil {
				return nil, err
			}
		}
		nameTableChecks(&assigned, table, taken, dialect)
	}
	return &assigned, nil
}

// namesTakenBeforeNaming answers, for each scope of a CHECK name, the names
// taken there before any CHECK of database is named: the constraint names its
// tables declare, and where the scope is the schema, every name its namespace
// holds, as the SQL reader counts them for a CHECK it names, and the names a
// pairing that is a [HeldNamesBesideChecks] answers.
func namesTakenBeforeNaming(database *schemamodel.Database, dialect string, pairing CheckPairing) map[string]takenNames {
	takenIn := make(map[string]takenNames)
	for _, table := range database.Tables {
		scope := checkNameScope(table, dialect)
		if takenIn[scope].names == nil {
			takenIn[scope] = newTakenNames(dialect)
			for _, name := range NamesBesideChecks(database, table.Schema, dialect) {
				takenIn[scope].add(name)
			}
			for _, name := range heldNamesBesideChecks(pairing, table.Schema) {
				takenIn[scope].add(name)
			}
		}
		for name := range declaredConstraintNames(table, database.Constraints) {
			takenIn[scope].add(name)
		}
		for _, name := range declaredMemberNames(table, database.Fields) {
			takenIn[scope].add(name)
		}
	}
	return takenIn
}

// declaredMemberNames answers the constraint names table declares on itself
// and on its columns rather than as constraints of its own: the name of its
// primary key, and the names of each column's CHECK, foreign key, default and
// NOT NULL constraint. SQL Server keeps every one of them in the namespace of
// the schema, beside the CHECKs, and refuses a second of a name with error
// 2714. Index names are left out: SQL Server keeps them per table, apart from
// the constraints. Measured on SQL Server 2025, a CHECK named t_n_check is
// added beside an index named t_n_check on another table.
func declaredMemberNames(table schemamodel.Table, fields []schemamodel.Field) []string {
	var names []string
	if table.PrimaryKeyName != "" {
		names = append(names, table.PrimaryKeyName)
	}
	for _, field := range fields {
		if field.StructName != table.StructName {
			continue
		}
		if field.Check != "" && field.CheckName != "" {
			names = append(names, field.CheckName)
		}
		for _, name := range []string{field.ForeignKeyName, field.DefaultConstraintName, field.NotNullConstraintName} {
			if name != "" {
				names = append(names, name)
			}
		}
	}
	return names
}

// unnamedColumnCheck reports a column that declares a CHECK without a name.
func unnamedColumnCheck(field schemamodel.Field) bool {
	return field.Check != "" && field.CheckName == ""
}

// nameColumnChecks writes on each field of database whose CHECK the
// declaration leaves unnamed the name [AssignDefaultCheckNames] gives it,
// numbered past the names taken in the scope of its table, and adds the name
// there. The tables are read in order, and the columns of each in order.
func nameColumnChecks(database *schemamodel.Database, takenIn map[string]takenNames, dialect string) {
	for _, table := range database.Tables {
		taken := takenIn[checkNameScope(table, dialect)]
		for i, field := range database.Fields {
			if field.StructName != table.StructName || !unnamedColumnCheck(field) {
				continue
			}
			name := numberedName(DefaultCheckName(table.Name, field.Name), dialect, taken.has)
			taken.add(name)
			database.Fields[i].CheckName, database.Fields[i].CheckNameDerived = name, true
		}
	}
}

// namesTableChecks reports whether Ptah writes the name of a table CHECK a
// declaration leaves unnamed on dialect: where the server refuses such a CHECK
// ([descriptor.CheckNamingRequired]), and where it would name it with a hash
// that differs from one database to the next ([WrittenTableCheckName]). Any
// other server names the CHECK itself in a way the comparison predicts.
func namesTableChecks(dialect string) bool {
	return describe(dialect).checkNaming == descriptor.CheckNamingRequired || writesHashedCheckNames(dialect)
}

// writesHashedCheckNames reports a server that names an unnamed constraint
// with a hash no file can predict ([descriptor.ConstraintNamingServerHash]).
func writesHashedCheckNames(dialect string) bool {
	return describe(dialect).constraintNaming == descriptor.ConstraintNamingServerHash
}

// WrittenTableCheckName answers the name Ptah writes for a table CHECK a
// declaration leaves unnamed, on a server that would otherwise name it with a
// hash that differs from one database to the next
// ([descriptor.ConstraintNamingServerHash]): [pgname.Check] of condition over
// columns, the table's column names, on the bare name of table, numbered past
// every name taken answers true for. taken compares names without case, as
// [takenNames] does on this server. Measured on SQL Server 2025, an unnamed
// CHECK (n > 0) on items is held as CK__items__n__4CA06362, and the name
// written here is items_n_check. It answers false on any other dialect.
//
// Both readers of a declaration name such a CHECK through it: the SQL reader as
// it reads each statement, since a later statement may drop the CHECK by that
// name, and [AssignDefaultCheckNames] for a Go entity or any other source that
// reaches a render, a plan or a comparison with the CHECK unnamed. A rule held
// in each would agree when the second copy is written and part when the first
// changes, and a CHECK that takes two names is added again under one and
// dropped under the other on every plan.
func WrittenTableCheckName(dialect, table, condition string, columns []string, taken func(string) bool) (string, bool) {
	if !writesHashedCheckNames(dialect) {
		return "", false
	}
	return pgname.Check(tableLeaf(table), condition, columns, taken), true
}

// takenNames is the set of constraint names one scope holds
// ([checkNameScope]), compared as a name has to be passed over on the dialect
// that built it.
//
// On a server that would name a constraint with a hash
// ([writesHashedCheckNames]), SQL Server, names compare without case.
// Measured on SQL Server 2025, whether t_n_check and T_N_CHECK are one name
// follows the database's collation, and the default,
// SQL_Latin1_General_CP1_CI_AS, refuses the second with error 2714. Passing
// over a name another case holds is right under every collation: under a
// case-sensitive one it only skips a name that was free. Elsewhere names
// compare exactly.
type takenNames struct {
	fold  bool
	names map[string]struct{}
}

// newTakenNames answers an empty set for dialect.
func newTakenNames(dialect string) takenNames {
	return takenNames{fold: writesHashedCheckNames(dialect), names: make(map[string]struct{})}
}

// has reports whether the set holds name.
func (t takenNames) has(name string) bool {
	_, held := t.names[t.key(name)]
	return held
}

// add puts name in the set.
func (t takenNames) add(name string) {
	t.names[t.key(name)] = struct{}{}
}

// key is name as the set compares it.
func (t takenNames) key(name string) string {
	if t.fold {
		return strings.ToLower(name)
	}
	return name
}

// checkNameScope is the namespace the name of a CHECK of table has to be
// unique in on dialect: the table's schema on a server whose constraint names
// share one ([writesHashedCheckNames]), the table elsewhere.
func checkNameScope(table schemamodel.Table, dialect string) string {
	if !writesHashedCheckNames(dialect) {
		return "table:" + table.QualifiedName()
	}
	schema := table.Schema
	if schema == "" {
		schema = identifier.ForDialect(dialect).DefaultSchema
	}
	return "schema:" + strings.ToLower(schema)
}

// pairHeldChecks gives each unnamed CHECK of table the name of the held CHECK
// pairing matches, as [AssignCheckNamesAgainst] says, and adds the names it
// gives to taken.
func pairHeldChecks(
	ctx context.Context, database *schemamodel.Database, table schemamodel.Table, taken takenNames, pairing CheckPairing,
) error {
	var candidates []HeldCheck
	for _, held := range pairing.Held(table) {
		if !taken.has(held.Name) && strings.TrimSpace(held.Name) != "" {
			candidates = append(candidates, held)
		}
	}
	var unnamed []int
	var expressions []string
	for i, constraint := range database.Constraints {
		if !unnamedCheck(constraint) || !ConstraintBelongsToTable(constraint, table) || strings.TrimSpace(constraint.CheckExpression) == "" {
			continue
		}
		unnamed = append(unnamed, i)
		expressions = append(expressions, constraint.CheckExpression)
	}
	if len(candidates) == 0 || len(unnamed) == 0 {
		return nil
	}
	alike, err := pairing.Match(ctx, table, expressions, candidates)
	if err != nil {
		return err
	}
	if len(alike) != len(expressions) {
		return fmt.Errorf("name the CHECKs of %s: the pairing answered %d of %d declarations", table.QualifiedName(), len(alike), len(expressions))
	}
	paired := make([]bool, len(candidates))
	for k, i := range unnamed {
		for j, held := range candidates {
			if paired[j] || j >= len(alike[k]) || !alike[k][j] {
				continue
			}
			database.Constraints[i].Name = held.Name
			taken.add(held.Name)
			paired[j] = true
			break
		}
	}
	return nil
}

// nameTableChecks names each CHECK of table still unnamed, in declaration
// order, and adds the names to taken: by [WrittenTableCheckName] where it
// answers, and otherwise `<table>_check`, then `<table>_check1` and on, past
// the names in taken. Each name is marked
// [schemamodel.Constraint.NameDerived], so a comparison lets a CHECK the
// server named satisfy it as it lets one satisfy an unnamed declaration. A
// CHECK a description read under a name the server chose
// ([schemamodel.Constraint.ServerNamed]) stays unnamed, as its declaration
// was.
func nameTableChecks(database *schemamodel.Database, table schemamodel.Table, taken takenNames, dialect string) {
	var columns []string
	for _, field := range database.Fields {
		if field.StructName == table.StructName {
			columns = append(columns, field.Name)
		}
	}
	used := taken.has
	ordinal := 0
	for i, constraint := range database.Constraints {
		if !unnamedCheck(constraint) || constraint.ServerNamed || !ConstraintBelongsToTable(constraint, table) {
			continue
		}
		name, written := WrittenTableCheckName(dialect, table.Name, constraint.CheckExpression, columns, used)
		for !written && used(tableCheckConstraintName(table.Name, ordinal, dialect)) {
			ordinal++
		}
		if !written {
			name = tableCheckConstraintName(table.Name, ordinal, dialect)
			ordinal++
		}
		taken.add(name)
		database.Constraints[i].Name = name
		database.Constraints[i].NameDerived = true
	}
}

// AssignDefaultConstraintNames is [AssignDefaultForeignKeyNames] followed by
// [AssignDefaultCheckNames]: the names every path that renders, plans or
// compares a schema for dialect gives the constraints the schema leaves
// unnamed. The input is not modified.
func AssignDefaultConstraintNames(database *schemamodel.Database, dialect string) *schemamodel.Database {
	return AssignDefaultCheckNames(AssignDefaultForeignKeyNames(database, dialect), dialect)
}

// AssignConstraintNamesAgainst is [AssignDefaultConstraintNames] for a
// comparison with the database pairing describes: the foreign keys are named
// as there, past the names a pairing that is a [HeldNamesBesideChecks]
// answers, and the CHECKs as [AssignCheckNamesAgainst] names them. The input
// is not modified.
func AssignConstraintNamesAgainst(
	ctx context.Context, database *schemamodel.Database, dialect string, pairing CheckPairing,
) (*schemamodel.Database, error) {
	held, _ := pairing.(HeldNamesBesideChecks)
	return AssignCheckNamesAgainst(ctx, assignForeignKeyNamesPast(database, dialect, held), dialect, pairing)
}

// AssignConstraintNamesBeside is [AssignDefaultConstraintNames] past the names
// held answers as well ([HeldNamesBesideChecks]): the names a comparison with
// the database held describes gives the foreign keys, and the CHECKs it
// pairs with no CHECK the database holds. A nil held is
// AssignDefaultConstraintNames. The input is not modified.
//
// A comparison reads these names twice before it pairs the CHECKs: once to
// collect the names it asks the server about, and once for the set of CHECKs
// whose spelling it asks the server for. Both call this function, because
// the two reads must agree. Named in two places, a CHECK named before the
// foreign keys takes fk_t_n_check, which the foreign key on t.n_check
// derives, while the plan names the foreign key first and the CHECK
// fk_t_n_check1, and every later plan drops and adds the CHECK again.
//
// The plan itself names the CHECKs with [AssignConstraintNamesAgainst] and
// the pairing of the compared database, not with this function: a CHECK the
// pairing matches with one the database holds keeps the held name, which a
// pairing that holds no CHECK cannot know.
func AssignConstraintNamesBeside(database *schemamodel.Database, dialect string, held HeldNamesBesideChecks) *schemamodel.Database {
	named := assignForeignKeyNamesPast(database, dialect, held)
	if held == nil {
		return AssignDefaultCheckNames(named, dialect)
	}
	// A pairing with no held CHECK never asks Match, which is the only call
	// that can fail or block.
	named, _ = assignCheckNames(context.Background(), named, dialect, heldNamesOnly{held: held})
	return named
}

// heldNamesOnly is a [CheckPairing] whose database holds no CHECK and holds
// the names held answers.
type heldNamesOnly struct{ held HeldNamesBesideChecks }

// Held returns no CHECK.
func (heldNamesOnly) Held(schemamodel.Table) []HeldCheck { return nil }

// Match is never asked: no CHECK is held.
func (heldNamesOnly) Match(context.Context, schemamodel.Table, []string, []HeldCheck) ([][]bool, error) {
	return nil, nil
}

// HeldNamesBesideChecks returns what held answers for schema.
func (p heldNamesOnly) HeldNamesBesideChecks(schema string) []string {
	return p.held.HeldNamesBesideChecks(schema)
}

// derivedCheck reports a table CHECK whose name Ptah derived rather than the
// declaration wrote ([schemamodel.Constraint.NameDerived]).
func derivedCheck(constraint schemamodel.Constraint) bool {
	return constraint.NameDerived && strings.EqualFold(strings.TrimSpace(constraint.Type), "CHECK") && strings.TrimSpace(constraint.Name) != ""
}

// renameDerivedChecksHeldTwice gives each derived table CHECK ([derivedCheck])
// whose name another object of its schema's namespace holds too
// ([NamesBesideChecks]) the name [WrittenTableCheckName] gives it past every
// name taken in the scope, and adds that name there. The SQL reader derives
// the name as it reads the statement that declares the CHECK, past the names
// the statements before it declare; a table, a view or a constraint a later
// statement declares can hold it too, and SQL Server refuses the second of
// the two with error 2714. A name pairing answers as [HeldNamesBesideChecks]
// is held there too. The tables are read in order, and the CHECKs of each in
// order.
func renameDerivedChecksHeldTwice(database *schemamodel.Database, takenIn map[string]takenNames, dialect string, pairing CheckPairing) {
	held := make(map[string]map[string]int)
	for _, table := range database.Tables {
		scope := checkNameScope(table, dialect)
		if held[scope] != nil {
			continue
		}
		held[scope] = make(map[string]int)
		for _, name := range NamesBesideChecks(database, table.Schema, dialect) {
			held[scope][strings.ToLower(name)]++
		}
		for _, name := range heldNamesBesideChecks(pairing, table.Schema) {
			held[scope][strings.ToLower(name)]++
		}
	}
	for _, table := range database.Tables {
		scope := checkNameScope(table, dialect)
		var columns []string
		for _, field := range database.Fields {
			if field.StructName == table.StructName {
				columns = append(columns, field.Name)
			}
		}
		for i, constraint := range database.Constraints {
			key := strings.ToLower(constraint.Name)
			if !derivedCheck(constraint) || !ConstraintBelongsToTable(constraint, table) || held[scope][key] < 2 {
				continue
			}
			held[scope][key]--
			name, _ := WrittenTableCheckName(dialect, table.Name, constraint.CheckExpression, columns, takenIn[scope].has)
			takenIn[scope].add(name)
			database.Constraints[i].Name = name
		}
	}
}

// unnamedCheck reports a CHECK constraint declared without a name.
func unnamedCheck(constraint schemamodel.Constraint) bool {
	return strings.EqualFold(strings.TrimSpace(constraint.Type), "CHECK") && strings.TrimSpace(constraint.Name) == ""
}
