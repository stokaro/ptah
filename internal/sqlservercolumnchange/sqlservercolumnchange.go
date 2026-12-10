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

// ReleasedCheckName answers the name the CHECK held on table comes back under
// when the plan takes it out of the way of a column change, and false where
// the plan has none to give it.
//
//   - A CHECK the server named, CK__t__n__4AB81AF0, comes back under the name
//     Ptah gives an unnamed CHECK on its column, t_n_check: the one the
//     comparison pairs an unnamed declaration with, and one a rollback can
//     drop. Added back unnamed, the server names it again with a hash no file
//     can know, and the rollback's drop of the old name fails with error 3728.
//     A CHECK the server named over more than one column has no such name.
//     One the database holds disabled takes the same name: the plan's
//     statements that enable or disable it name the CHECK the plan adds back.
//   - A CHECK under that derived name whose declaration is a CHECK the server
//     named on the same column comes back as that declaration has it: it is
//     the rollback of the case above. Unnamed, the server names it again, as
//     the database held it. One the database held disabled is described under
//     the name the server gave it, since the statement that disables it names
//     it, so it comes back under that name and the rollback's disable finds it.
//   - Any other CHECK comes back under its own name.
func ReleasedCheckName(table difftypes.TableDiff, held catalog.Constraint, semantics identifier.Semantics) (string, bool) {
	column, single := singleColumn(table, held, semantics)
	if held.GeneratedName {
		if !single {
			return "", false
		}
		return schemaprep.DefaultCheckName(table.TableName, column), true
	}
	if single && held.Name == schemaprep.DefaultCheckName(table.TableName, column) {
		if declared, found := serverNamedDeclaration(table, column, held.Name, semantics); found {
			return declared, true
		}
	}
	return held.Name, true
}

// ProjectReleasedChecks renames, in constraints, each CHECK the server named
// that a SQL Server column change of table takes out of the way, to the name
// [ReleasedCheckName] gives it: the table the forward plan leaves holds it
// under that name. constraints is the projection of table's held
// constraints; on any other dialect it is left as it stands.
func ProjectReleasedChecks(dialect string, table difftypes.TableDiff, constraints []catalog.Constraint, semantics identifier.Semantics) {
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
		if name, ok := ReleasedCheckName(table, original, semantics); ok {
			constraints[i].Name, constraints[i].GeneratedName = name, false
		}
	}
}

// singleColumn answers the column of table the CHECK held reads, as the table
// spells it, where it reads exactly one.
func singleColumn(table difftypes.TableDiff, held catalog.Constraint, semantics identifier.Semantics) (string, bool) {
	if held.CheckClause == nil {
		return "", false
	}
	spelled := make(map[string]string, len(table.Current.Table.Columns))
	for _, column := range table.Current.Table.Columns {
		spelled[semantics.ColumnIdentityKey(column.Name)] = column.Name
	}
	read := readColumns(*held.CheckClause, func(key string) bool { return spelled[key] != "" }, semantics)
	if len(read) != 1 {
		return "", false
	}
	return spelled[read[0]], true
}

// serverNamedDeclaration answers the name of the CHECK the server named that
// the declaration of table holds over column alone, empty where it describes
// the CHECK unnamed, and false where it holds none or a CHECK named name.
func serverNamedDeclaration(table difftypes.TableDiff, column, name string, semantics identifier.Semantics) (string, bool) {
	key := semantics.ColumnIdentityKey(column)
	declaredName, found := "", false
	for _, declared := range table.Desired.Constraints {
		if !strings.EqualFold(declared.Type, "CHECK") {
			continue
		}
		if declared.Name == name {
			return "", false
		}
		if declared.ServerNamed && slices.Equal(readColumns(declared.CheckExpression, func(candidate string) bool {
			return declaresField(table, candidate, semantics)
		}, semantics), []string{key}) {
			declaredName, found = declared.Name, true
		}
	}
	return declaredName, found
}

// declaresField reports whether the declaration of table holds the column
// whose identity key is key.
func declaresField(table difftypes.TableDiff, key string, semantics identifier.Semantics) bool {
	return slices.ContainsFunc(table.Desired.Fields, func(field schemamodel.Field) bool {
		return semantics.ColumnIdentityKey(field.Name) == key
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
