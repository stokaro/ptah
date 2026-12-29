package safety

import (
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/internal/lintkit"
	"ptah.run/internal/notnullfill"
)

// The reasons a statement that restates a column NOT NULL is reported with.
// Measured on MySQL 26.7, MariaDB 12.3, SQL Server 2022 and Oracle 23.26, each
// over a table holding a NULL in the column.
const (
	// MySQL and MariaDB refuse under their default strict SQL mode, MySQL with
	// error 1138 and MariaDB with 1265. Without STRICT_TRANS_TABLES both
	// rewrite the NULL to the type's zero value -- 0, the empty string -- with
	// a warning, even where the MODIFY declares a DEFAULT. Oracle's MODIFY
	// answers ORA-02296.
	modifyNotNullReason = "MODIFY or CHANGE ... NOT NULL fails when a row holds NULL; " +
		"outside strict SQL mode MySQL and MariaDB rewrite the NULL to the type's zero value instead"
	// SQL Server answers Msg 515, a default constraint on the column or not.
	alterColumnNotNullReason = "ALTER COLUMN ... NOT NULL fails when a row holds NULL"
	// Oracle's NOVALIDATE leaves the rows the table holds unchecked: the NULL
	// stays, and only new rows are held to the constraint.
	novalidateNotNullReason = "NOT NULL ENABLE NOVALIDATE keeps the NULL rows the table holds and refuses new ones"
)

// restatedNotNullReason answers the reason a statement that restates a column
// NOT NULL is a warning for, or an empty one when it restates none.
//
// A restatement repeats the column's whole definition: MySQL's and MariaDB's
// MODIFY and CHANGE, Oracle's MODIFY, and SQL Server's ALTER COLUMN followed
// by a type. PostgreSQL's ALTER COLUMN ... SET NOT NULL changes the one
// property and has a rule of its own. A NOT NULL the statement repeats for a
// column that already had it is read the same way here, because the words
// cannot tell the two apart; AssessRendered, which has the operation, can.
//
// NOT NULL is found by clause, so a CHECK testing IS NOT NULL and a NOT NULL in
// another clause of the same ALTER TABLE are not mistaken for it. Oracle's
// DEFAULT ON NULL makes the column NOT NULL too, and fails on a NULL row the
// same way.
func restatedNotNullReason(words []string) string {
	for _, clause := range alterTableClauses(words) {
		keyword, definition := columnRestatement(clause)
		if keyword == "" || !declaresNotNull(definition) {
			continue
		}
		switch {
		case slices.Contains(definition, "NOVALIDATE"):
			return novalidateNotNullReason
		case keyword == "ALTER":
			return alterColumnNotNullReason
		default:
			return modifyNotNullReason
		}
	}
	return ""
}

// keepsNullability reports whether node is an ALTER TABLE whose one column
// modification states its changes and nullability is not among them. The
// NOT NULL its statement repeats is then the constraint the column has.
func keepsNullability(node ast.Node) bool {
	alter, ok := node.(*ast.AlterTableNode)
	if !ok || len(alter.Operations) != 1 {
		return false
	}
	modify, ok := alter.Operations[0].(*ast.ModifyColumnOperation)
	return ok && modify.HasChanged && !modify.Changed.Nullability
}

// columnRestatement answers the keyword a clause restates a column with --
// MODIFY, CHANGE, or ALTER for SQL Server's ALTER COLUMN -- and the words of
// the definition after it, or an empty keyword when the clause restates
// nothing.
//
// ALTER COLUMN restates only when a type follows the column's name. Followed
// by SET, DROP, TYPE or ADD it changes one property, which is PostgreSQL's and
// MySQL's grammar and SQL Server's for a mask.
func columnRestatement(clause []string) (keyword string, definition []string) {
	switch {
	case len(clause) == 0:
		return "", nil
	case clause[0] == "MODIFY" || clause[0] == "CHANGE":
		return clause[0], clause[1:]
	case !lintkit.HasWordPrefix(clause, "ALTER", "COLUMN"):
		return "", nil
	}
	_, next, named := lintkit.IdentifierAt(clause, clause, 2)
	if !named || next >= len(clause) || slices.Contains([]string{"SET", "DROP", "TYPE", "ADD"}, clause[next]) {
		return "", nil
	}
	return clause[0], clause[next:]
}

// declaresNotNull reports whether the words of a column definition make the
// column NOT NULL: NOT NULL not preceded by IS, or DEFAULT ON NULL.
func declaresNotNull(words []string) bool {
	for i := 1; i < len(words); i++ {
		if words[i-1] == "NOT" && words[i] == "NULL" && (i < 2 || words[i-2] != "IS") {
			return true
		}
		if i >= 2 && words[i-2] == "DEFAULT" && words[i-1] == "ON" && words[i] == "NULL" {
			return true
		}
	}
	return false
}

// alterTableClauses returns the words of each clause of an ALTER TABLE, and
// none for any other statement.
func alterTableClauses(words []string) [][]string {
	if !lintkit.IsAlterTable(words) {
		return nil
	}
	var clauses [][]string
	for _, start := range lintkit.ClauseStarts(words) {
		clauses = append(clauses, words[start:lintkit.ClauseEnd(words, start)])
	}
	return clauses
}

const addedNotNullReason = "ADD COLUMN with NOT NULL can fail on existing rows"

func needsRowValue(column *ast.ColumnNode) bool {
	return column != nil && !column.Nullable && !notnullfill.DeclaresDefault(column) && column.GeneratedExpression == "" && column.IdentityGeneration == "" && !column.AutoInc && !serialType(strings.ToUpper(column.Type))
}

func serialType(name string) bool {
	switch name {
	case "SERIAL", "SMALLSERIAL", "BIGSERIAL", "SERIAL2", "SERIAL4", "SERIAL8":
		return true
	}
	return false
}

// Match one column clause at a time. A default for an adjacent ADD cannot
// supply the missing value, and IS NOT NULL in a CHECK is not a declaration.
func addsUnfilledColumn(words []string) bool {
	for _, clause := range alterTableClauses(words) {
		if len(clause) < 4 || clause[0] != "ADD" || !declaresNotNull(clause) {
			continue
		}
		switch clause[1] {
		case "CONSTRAINT", "CHECK", "FOREIGN", "PRIMARY", "UNIQUE", "NOT":
			continue
		}
		if !slices.ContainsFunc(clause[2:], func(word string) bool {
			switch word {
			case "DEFAULT", "IDENTITY", "AUTO_INCREMENT", "GENERATED", "AS":
				return true
			}
			return serialType(word)
		}) {
			return true
		}
	}
	return false
}
