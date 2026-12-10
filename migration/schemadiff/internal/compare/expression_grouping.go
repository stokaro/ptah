package compare

import (
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/precedence"
)

// checkExpressionsAlike reports whether a declared CHECK condition and the one
// a catalog reports for it are one condition on dialect: equal once
// [normalizeCheckCondition] folds both, or grouped alike by the dialect's
// operator precedence ([expressionsGroupAlike]).
//
// Every comparison that decides whether two CHECKs are the same asks this one
// predicate. The pairing of a server-named CHECK with an unnamed declaration
// and the comparison of the paired constraint must agree: a pairing that
// accepted a spelling the comparison then rejects would plan the constraint
// again on every run.
func checkExpressionsAlike(declared, reported, dialect string) bool {
	return normalizeCheckCondition(declared, dialect) == normalizeCheckCondition(reported, dialect) ||
		expressionsGroupAlike(declared, reported, dialect)
}

// CheckConditionsAlike reports whether a declared CHECK condition and one a
// database reports are one condition on dialect, as the comparison reads two
// CHECKs no target decides.
func CheckConditionsAlike(declared, reported, dialect string) bool {
	return checkExpressionsAlike(declared, reported, dialect)
}

// expressionsGroupAlike reports whether two expressions are the same
// operations under the operator precedence dialect's descriptor names
// ([precedence.Canonical]). MySQL 26.10 stores the CHECK condition
// `id between 1 and 10 and c is not null` as
// `((id between 1 and 10) and (c is not null))` and `c NOT LIKE 'x%'` as
// `(not((c like _utf8mb4'x%')))`, and a generated column's
// `concat(c, 'x')` as `concat(c,_utf8mb4'x')`; read by that
// precedence, each pair is one expression.
//
// It answers false where the dialect names no precedence or the precedence
// cannot read either side, so a caller keeps whatever its textual comparison
// decided: the reading only ever recognizes two spellings as one.
func expressionsGroupAlike(left, right, dialect string) bool {
	alike, _ := expressionsGrouped(left, right, dialect)
	return alike
}

// expressionsGrouped reads two expressions by the operator precedence
// dialect's descriptor names, and reports whether they are then the same
// operations, and whether two keys that differ say the expressions differ:
// both read, and neither holds a cast. A cast the server added to one side
// cannot be taken away to compare the rest; see [precedence.Read].
func expressionsGrouped(left, right, dialect string) (alike, comparable bool) {
	scheme := comparisonOf(dialect).OperatorPrecedence
	if scheme == "" {
		return false, false
	}
	lexing := dialectlexer.Options(dialect)
	groupedLeft, leftCasts, leftRead := precedence.Read(left, scheme, lexing)
	groupedRight, rightCasts, rightRead := precedence.Read(right, scheme, lexing)
	read := leftRead && rightRead
	return read && groupedLeft == groupedRight, read && !leftCasts && !rightCasts
}
