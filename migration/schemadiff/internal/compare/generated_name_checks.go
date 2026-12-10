package compare

import (
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/mysqlname"
	"ptah.run/internal/pgname"
	"ptah.run/internal/schemaprep"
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
// gives the constraint a script created without it, so it is unnamed here too,
// and so is any other CHECK under a name Ptah chose ([DerivedCheckName]).
//
// So a database CHECK the reader marks [catalog.Constraint.GeneratedName], or
// whose name is the one the server gives an unnamed CHECK of its condition
// ([serverShapedCheckName]), takes the key of an unnamed declared CHECK of the
// same table whose condition is the same ([checkExpressionsAlike]) and whose
// enforcement and deferral are the same, where neither has a counterpart of
// its own. One the server keeps
// disabled pairs too, and the comparison plans it enabled. A declared
// condition that differs keeps its own key, so the new CHECK is added and the
// old one dropped after it. A CHECK the author named apart from Ptah's name is
// never paired this way: its name is part of what was declared.
//
// Where the server spelled the declared condition (checks), the spelling is
// what is compared, as [checkConstraintChanged] compares it once the two are
// paired. SQL Server holds CHECK (n > 0) as ([n]>(0)), which no text rule here
// reads as the declaration, so without the spelling a CHECK the server named
// CK__items__n__4CA06362 is dropped and added again under the name Ptah writes
// for the declaration.
func pairGeneratedNameChecks(
	genConstraints map[tableMemberKey]schemamodel.Constraint,
	dbConstraints map[tableMemberKey]catalog.Constraint,
	database *catalog.Database,
	dialect string,
	checks map[string]config.CheckExpression,
	semantics identifier.Semantics,
) {
	declared := unmatchedChecks(genConstraints, dbConstraints, func(constraint schemamodel.Constraint) bool {
		return strings.TrimSpace(constraint.CheckExpression) != ""
	})
	generated := unmatchedChecks(dbConstraints, genConstraints, func(constraint catalog.Constraint) bool {
		return strings.TrimSpace(getStringValue(constraint.CheckClause)) != "" &&
			(constraint.GeneratedName || serverShapedCheckName(constraint, heldColumns(database, constraint), dialect))
	})
	pairGeneratedNames(declared, generated, genConstraints, dbConstraints, func(wanted schemamodel.Constraint, held catalog.Constraint) bool {
		condition := wanted.CheckExpression
		if resolved, ok := resolvedCheckExpression(checks, wanted, semantics); ok && !resolved.Differs {
			condition = resolved.Expression
		}
		return (strings.TrimSpace(wanted.Name) == "" || DerivedCheckName(wanted, heldColumns(database, held), dialect)) &&
			wanted.NotEnforced == held.NotEnforced &&
			!deferralChanged(wanted, held) &&
			checkExpressionsAlike(condition, getStringValue(held.CheckClause), dialect)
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

// DerivedCheckName reports whether the name of constraint, a declared CHECK on
// a table with columns, is one Ptah chose rather than one an author chose
// apart from it, so the CHECK may pair with one the server named
// ([catalog.Constraint.GeneratedName]): a name Ptah derived
// ([schemamodel.Constraint.NameDerived]), or a written name that is the one
// Ptah writes for the condition on a server that names an unnamed CHECK with a
// hash ([schemaprep.WrittenTableCheckName]). A description of a database
// writes a CHECK the server named, CK__items__n__4CA06362, with no name, and
// the renderer writes it as items_n_check, so the description read back
// declares that name; pairing it by name alone drops the server's CHECK and
// adds the same condition again on the database the description came from.
// An author who writes that very name keeps the server's CHECK for the same
// reason, since the two declarations are one text.
//
// It is the one test, because the comparison pairs by it and the resolver that
// asks the server to spell the declarations it may pair reads it too: a CHECK
// the second skips is compared by its text, which the server rewrites.
func DerivedCheckName(constraint schemamodel.Constraint, columns []string, dialect string) bool {
	if constraint.NameDerived {
		return true
	}
	name := strings.TrimSpace(constraint.Name)
	return name != "" && derivesName(name, func(taken func(string) bool) string {
		written, _ := schemaprep.WrittenTableCheckName(dialect, constraint.Table, constraint.CheckExpression, columns, taken)
		return written
	})
}

// serverShapedCheckName reports whether held, a CHECK the database holds, has
// the name dialect's server gives an unnamed CHECK of its condition, on a
// dialect whose catalog does not record who chose a name. PostgreSQL and MySQL
// keep no such fact, so the name is the only evidence:
//
//   - MySQL: `<table>_chk_<n>` ([mysqlname.IsCheckName]);
//   - MariaDB: `CONSTRAINT_<n>` ([mysqlname.IsMariaDBCheckName]);
//   - CockroachDB: [pgname.CockroachCheck] of the condition over the table's
//     columns, with any number the server adds past a name the table holds;
//   - PostgreSQL: [pgname.Check] of the condition over the table's columns,
//     numbered the same way.
//
// Measured on PostgreSQL 18 and MySQL 8.4, a table declared with two unnamed
// table CHECKs holds `t_v_check` and `t_v_check1`, or `t_chk_1` and
// `t_chk_2`. Without this, each declaration plans its CHECK again on every
// run, and on PostgreSQL the table gains two more CHECKs each time.
//
// An author may write such a name, and the server records no difference. It
// pairs only with a declaration that names no CHECK and asks for the same
// condition, which the CHECK satisfies whoever named it.
func serverShapedCheckName(held catalog.Constraint, columns []string, dialect string) bool {
	table, name := held.TableName, held.Name
	condition := getStringValue(held.CheckClause)
	switch checkNamingOf(dialect) {
	case descriptor.CheckNamingTableNumbered:
		return mysqlname.IsCheckName(table, name)
	case descriptor.CheckNamingColumnOrConstraint:
		return mysqlname.IsMariaDBCheckName(name)
	case descriptor.CheckNamingReferencedColumns:
		return derivesName(name, func(taken func(string) bool) string {
			return pgname.CockroachCheck(table, condition, columns, taken)
		})
	case descriptor.CheckNamingRequired:
		return false
	}
	if constraintNamingOf(dialect) != descriptor.ConstraintNamingTableColumnsSuffix {
		return false
	}
	return derivesName(name, func(taken func(string) bool) string {
		return pgname.Check(table, condition, columns, taken)
	})
}

// heldColumns answers the names of the columns of the table database holds
// held on, and the columns held names when the read has no such table.
func heldColumns(database *catalog.Database, held catalog.Constraint) []string {
	if database != nil {
		for _, table := range database.Tables {
			if table.Name != held.TableName || table.Schema != held.Schema {
				continue
			}
			columns := make([]string, len(table.Columns))
			for i, column := range table.Columns {
				columns[i] = column.Name
			}
			return columns
		}
	}
	return held.ColumnNamesOrDefault()
}

// maxServerCheckNumber bounds the numbers [derivesName] tries. A server adds
// one number per CHECK of the table that already holds the name, so a table
// would need more CHECKs of one condition than this to pass it.
const maxServerCheckNumber = 1000

// derivesName reports whether derive gives name: derive answers the first
// candidate its taken callback declines, and the callback declines every
// candidate before name, so derive reaches name if the server could have
// given it.
func derivesName(name string, derive func(taken func(string) bool) string) bool {
	tries := 0
	return derive(func(candidate string) bool {
		tries++
		return candidate != name && tries <= maxServerCheckNumber
	}) == name
}

// unmatchedChecks answers the keys of side's CHECK constraints that other has
// no entry for and that shape accepts, in a fixed order.
func unmatchedChecks[T, U any](
	side map[tableMemberKey]T, other map[tableMemberKey]U, shape func(T) bool,
) []tableMemberKey {
	return unmatchedOfType(side, other, "CHECK", shape)
}
