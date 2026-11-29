package compare

import (
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
)

// pairGeneratedNameChecks lets a CHECK the server named answer for the CHECK
// a schema file left unnamed on the same table, at table level or on a column.
//
// Oracle names an unnamed CHECK itself, SYS_C008933, with a number no file can
// predict, and keeps the condition as it was written in
// user_constraints.search_condition. The declared CHECK is keyed by its
// definition and the database one by that name, so left to the keys the
// declaration that created the constraint plans to add it again and drop
// SYS_C008933 on every run.
//
// A CHECK written on a column takes the name Ptah derives for it,
// t1_v_check ([schemamodel.Constraint.NameDerived]), which the server never
// gives the constraint a script created without it, so it is unnamed here too.
//
// So a database CHECK the reader marks [catalog.Constraint.GeneratedName]
// takes the key of an unnamed declared CHECK of the same table whose condition
// is the same ([checkExpressionsAlike]) and whose enforcement and deferral are
// the same, where neither has a counterpart of its own. One the server keeps
// disabled pairs too, and the comparison plans it enabled. A declared
// condition that differs keeps its own key, so the new CHECK is added and the
// old one dropped after it. A CHECK the author named is never paired this
// way: its name is part of what was declared.
func pairGeneratedNameChecks(
	genConstraints map[tableMemberKey]schemamodel.Constraint,
	dbConstraints map[tableMemberKey]catalog.Constraint,
	dialect string,
) {
	declared := unmatchedChecks(genConstraints, dbConstraints, func(constraint schemamodel.Constraint) bool {
		return (strings.TrimSpace(constraint.Name) == "" || constraint.NameDerived) && strings.TrimSpace(constraint.CheckExpression) != ""
	})
	generated := unmatchedChecks(dbConstraints, genConstraints, func(constraint catalog.Constraint) bool {
		return constraint.GeneratedName && strings.TrimSpace(getStringValue(constraint.CheckClause)) != ""
	})
	pairGeneratedNames(declared, generated, genConstraints, dbConstraints, func(wanted schemamodel.Constraint, held catalog.Constraint) bool {
		return wanted.NotEnforced == held.NotEnforced &&
			!deferralChanged(wanted, held) &&
			checkExpressionsAlike(wanted.CheckExpression, getStringValue(held.CheckClause), dialect)
	})
}

// pairGeneratedNames gives each declared key the first generated database
// constraint of its table that alike accepts, and removes the database
// constraint's own key.
//
// A table may hold two server-named constraints of one definition, one in the
// state the declaration asks for and one disabled or not validated. A first
// pass pairs only a constraint that needs no validation ([needsValidation]),
// and a second pairs what is left, so the declaration keeps the constraint
// already in its state and the other is removed rather than validated: a
// validation finds its constraint by definition and state, and pairing the
// disabled one would leave the enabled twin unaccounted for.
func pairGeneratedNames(
	declared, generated []tableMemberKey,
	genConstraints map[tableMemberKey]schemamodel.Constraint,
	dbConstraints map[tableMemberKey]catalog.Constraint,
	alike func(schemamodel.Constraint, catalog.Constraint) bool,
) {
	for _, inState := range []bool{true, false} {
		for _, want := range declared {
			if _, paired := dbConstraints[want]; paired {
				continue
			}
			wanted := genConstraints[want]
			for i, have := range generated {
				held := dbConstraints[have]
				if have.table != want.table || !alike(wanted, held) || inState && needsValidation(wanted, held) {
					continue
				}
				dbConstraints[want] = held
				delete(dbConstraints, have)
				generated = slices.Delete(generated, i, i+1)
				break
			}
		}
	}
}

// unmatchedChecks answers the keys of side's CHECK constraints that other has
// no entry for and that shape accepts, in a fixed order.
func unmatchedChecks[T, U any](
	side map[tableMemberKey]T, other map[tableMemberKey]U, shape func(T) bool,
) []tableMemberKey {
	return unmatchedOfType(side, other, "CHECK", shape)
}
