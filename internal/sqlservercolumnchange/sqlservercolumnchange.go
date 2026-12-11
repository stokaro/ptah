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
	"unicode"
	"unicode/utf8"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/schemaprep"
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
// the plan has none to give it. diff is the change table belongs to.
//
//   - A CHECK the declaration names under the name the database holds keeps
//     it.
//   - A CHECK the server named, CK__t__n__4AB81AF0, answers for a CHECK the
//     declaration leaves unnamed, and comes back under the name Ptah gives that
//     declaration: t_n_check for one written on n in a SQL file, t_check for a
//     check block of the document schema inspect writes, each numbered past
//     every name the declaration holds. The next plan pairs the two by name,
//     and the rollback drops a name the plan wrote. Added back unnamed, the
//     server names it again with a hash no file can know, and the rollback's
//     drop of the old name fails with error 3728. Where the held CHECKs and
//     the declarations that answer for them cannot be told apart by their
//     conditions, or the name is held by another constraint of the table or
//     is longer than SQL Server takes, there is none.
//   - A CHECK no declaration names whose declaration is a CHECK the server
//     named with the same condition comes back as that declaration has it: it
//     is the rollback of the case above. Unnamed, the server names it again,
//     as the database held it. One the database held disabled is described
//     under the name the server gave it, since the statement that disables it
//     names it, so it comes back under that name.
//   - Any other CHECK comes back under its own name.
func ReleasedCheckName(diff *difftypes.SchemaDiff, table difftypes.TableDiff, held catalog.Constraint, semantics identifier.Semantics) (string, bool) {
	if declaresName(table, held.Name) {
		return held.Name, true
	}
	if held.GeneratedName {
		name, found := pairedNames(diff, table, semantics)[held.Name]
		return name, found
	}
	if held.CheckClause != nil {
		if declared, found := serverNamedDeclaration(table, *held.CheckClause); found {
			return declared, true
		}
	}
	return held.Name, true
}

// ProjectReleasedChecks renames, in constraints, each CHECK the server named
// that a SQL Server column change of table takes out of the way, to the name
// [ReleasedCheckName] gives it: the table the forward plan leaves holds it
// under that name. constraints is the projection of table's held
// constraints, and diff the forward change; on any other dialect constraints
// is left as it stands.
func ProjectReleasedChecks(dialect string, diff *difftypes.SchemaDiff, table difftypes.TableDiff, constraints []catalog.Constraint, semantics identifier.Semantics) {
	if dialect != platform.SQLServer {
		return
	}
	released := ColumnsOf(table, semantics).Released
	if len(released) == 0 {
		return
	}
	// The name comes from the CHECK as the database holds it, before the
	// forward plan enables or disables it, as the planner reads it.
	held := make(map[string]catalog.Constraint, len(table.Current.Constraints))
	for _, constraint := range table.Current.Constraints {
		held[constraint.Name] = constraint
	}
	for i, constraint := range constraints {
		original, found := held[constraint.Name]
		if !found || !original.GeneratedName || !strings.EqualFold(original.Type, "CHECK") || original.CheckClause == nil ||
			!Reads(*original.CheckClause, released, semantics) {
			continue
		}
		if name, ok := ReleasedCheckName(diff, table, original, semantics); ok {
			constraints[i].Name, constraints[i].GeneratedName = name, false
		}
	}
}

// declaredCheck is a CHECK the declaration of a table leaves unnamed, under the
// name Ptah gives it, with its condition as the declaration writes it.
type declaredCheck struct {
	name       string
	expression string
}

// pairedNames answers, for each CHECK the server named that a column change of
// table takes out of the way, the name of the declared CHECK it answers for.
//
// A declared CHECK answers for one the server named where Ptah named it, it
// reads a column the change releases, the table does not hold its name, and
// the change does not add it: the comparison paired the two. Each held CHECK
// takes the declaration whose condition reads the same once brackets,
// parentheses, spaces and case are set aside; a held CHECK and a declaration
// left over alone, one of each, are paired too, for a condition the server
// spells differently. A CHECK left without a declaration, matched by two, or
// whose name would be longer than SQL Server takes, has no name in the answer.
func pairedNames(diff *difftypes.SchemaDiff, table difftypes.TableDiff, semantics identifier.Semantics) map[string]string {
	released := ColumnsOf(table, semantics).Released
	removed, added := changedNames(diff, table, semantics)
	var servers []catalog.Constraint
	for _, held := range table.Current.Constraints {
		if held.GeneratedName && strings.EqualFold(held.Type, "CHECK") && held.CheckClause != nil &&
			!removed[strings.ToLower(held.Name)] && Reads(*held.CheckClause, released, semantics) {
			servers = append(servers, held)
		}
	}
	heldNames := make(map[string]bool, len(table.Current.Constraints))
	for _, constraint := range table.Current.Constraints {
		heldNames[strings.ToLower(constraint.Name)] = true
	}
	var candidates []declaredCheck
	for _, declared := range unnamedDeclarations(table) {
		key := strings.ToLower(declared.name)
		if !heldNames[key] && !added[key] && Reads(declared.expression, released, semantics) {
			candidates = append(candidates, declared)
		}
	}
	names := matchByCondition(servers, candidates)
	for held, name := range names {
		if utf8.RuneCountInString(name) > maxNameLength {
			delete(names, held)
		}
	}
	return names
}

// changedNames answers, lowercased, the names of the constraints of table diff
// removes and adds.
func changedNames(diff *difftypes.SchemaDiff, table difftypes.TableDiff, semantics identifier.Semantics) (removed, added map[string]bool) {
	removed, added = make(map[string]bool), make(map[string]bool)
	if diff == nil {
		return removed, added
	}
	for _, info := range diff.ConstraintsRemoved {
		if sameTable(info.TableName, table.TableName, semantics) {
			removed[strings.ToLower(info.Name)] = true
		}
	}
	for _, info := range diff.ConstraintsAdded {
		if sameTable(info.TableName, table.TableName, semantics) {
			added[strings.ToLower(info.Name)] = true
		}
	}
	return removed, added
}

// matchByCondition pairs each held CHECK with the one candidate whose
// condition reads the same, and the one held CHECK left over with the one
// candidate left over, as [pairedNames] says. It answers the candidate's name
// by the held CHECK's.
func matchByCondition(servers []catalog.Constraint, candidates []declaredCheck) map[string]string {
	names := make(map[string]string, len(servers))
	used := make([]bool, len(candidates))
	var leftServers []catalog.Constraint
	for _, held := range servers {
		match := onlyMatch(*held.CheckClause, candidates, used)
		if match < 0 {
			leftServers = append(leftServers, held)
			continue
		}
		used[match] = true
		names[held.Name] = candidates[match].name
	}
	left := slices.Index(used, false)
	if len(leftServers) == 1 && left >= 0 && slices.Index(used[left+1:], false) < 0 {
		names[leftServers[0].Name] = candidates[left].name
	}
	return names
}

// onlyMatch answers the index of the one candidate not yet used whose
// condition reads as clause does, and -1 where there is none or more than one.
func onlyMatch(clause string, candidates []declaredCheck, used []bool) int {
	match := -1
	for i, candidate := range candidates {
		if used[i] || condition(candidate.expression) != condition(clause) {
			continue
		}
		if match >= 0 {
			return -1
		}
		match = i
	}
	return match
}

// unnamedDeclarations answers the CHECKs the declaration of table leaves
// unnamed, under the names Ptah gives them on SQL Server: a CHECK written on a
// column under [schemaprep.ColumnCheckNames], one of the table under the name
// a read of the declaration gave it ([schemamodel.Constraint.NameDerived]).
func unnamedDeclarations(table difftypes.TableDiff) []declaredCheck {
	var declared []declaredCheck
	names := schemaprep.ColumnCheckNames(table.Desired.Table, table.Desired.Fields, table.Desired.Constraints, platform.SQLServer)
	for _, field := range table.Desired.Fields {
		if field.Check != "" && field.CheckName == "" && names[field.Name] != "" {
			declared = append(declared, declaredCheck{name: names[field.Name], expression: field.Check})
		}
	}
	for _, constraint := range table.Desired.Constraints {
		if strings.EqualFold(constraint.Type, "CHECK") && constraint.NameDerived && constraint.Name != "" {
			declared = append(declared, declaredCheck{name: constraint.Name, expression: constraint.CheckExpression})
		}
	}
	return declared
}

// condition answers a CHECK condition with brackets, double quotes,
// parentheses and white space removed and the rest lowercased, so a condition
// a file writes, n > 0, reads as the server's ([n]>(0)).
func condition(expression string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r == '[' || r == ']' || r == '(' || r == ')' || r == '"' || unicode.IsSpace(r):
			return -1
		default:
			return unicode.ToLower(r)
		}
	}, expression)
}

// sameTable reports whether two spellings of a table name the same table.
func sameTable(a, b string, semantics identifier.Semantics) bool {
	return semantics.QualifiedTableIdentityKey(a) == semantics.QualifiedTableIdentityKey(b)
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

// serverNamedDeclaration answers the name of the CHECK the server named that
// the declaration of table describes with the condition clause, empty where it
// describes the CHECK unnamed, and false where there is not exactly one.
func serverNamedDeclaration(table difftypes.TableDiff, clause string) (string, bool) {
	name, found := "", 0
	for _, declared := range table.Desired.Constraints {
		if strings.EqualFold(declared.Type, "CHECK") && declared.ServerNamed && condition(declared.CheckExpression) == condition(clause) {
			name = declared.Name
			found++
		}
	}
	return name, found == 1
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
