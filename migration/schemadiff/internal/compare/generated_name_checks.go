package compare

import (
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/constraintscope"
	"ptah.run/internal/mysqlname"
	"ptah.run/internal/pgname"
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
// So a database CHECK the reader marks [catalog.Constraint.GeneratedName], or
// whose name is the one the server gives an unnamed CHECK of its condition
// ([serverShapedCheckName]), takes the key of an unnamed declared CHECK of the
// same table whose condition is the same ([checkExpressionsAlike]) and whose
// enforcement and deferral are the same, where neither has a counterpart of
// its own. One the server keeps disabled pairs too, and the comparison plans
// it enabled. A declared condition that differs keeps its own key, so the new
// CHECK is added and the old one dropped after it. A CHECK the author named is never paired this
// way: its name is part of what was declared, and a dialect that renames a
// CHECK in place renames the server's to it ([renamedServerNamedChecks]).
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
	unnamed := func(constraint schemamodel.Constraint) bool {
		return (strings.TrimSpace(constraint.Name) == "" || constraint.NameDerived) && strings.TrimSpace(constraint.CheckExpression) != ""
	}
	serverNamed := func(constraint catalog.Constraint) bool {
		return strings.TrimSpace(getStringValue(constraint.CheckClause)) != "" &&
			(constraint.GeneratedName || serverShapedCheckName(constraint, heldColumns(database, constraint), dialect))
	}
	alike := func(wanted schemamodel.Constraint, held catalog.Constraint) bool {
		return sameCheck(wanted, held, dialect, checks, semantics)
	}
	declared := unmatchedChecks(genConstraints, dbConstraints, unnamed)
	generated := unmatchedChecks(dbConstraints, genConstraints, serverNamed)
	pairGeneratedNames(declared, generated, genConstraints, dbConstraints, alike)
	swapDerivedNameCollisions(genConstraints, dbConstraints, unnamed, serverNamed, alike)
}

// recordServerNamedCheck records on the modified table of diff that held, a
// CHECK the server named, answers for wanted, a declared CHECK of another name
// ([difftypes.TableDiff.ServerNamedChecks]), and which constraints of database
// hold that name ([difftypes.TableDiff.CheckNameHolders]). A planner reads the
// pairing from there rather than pairing the conditions again; see that field
// for why. A pair under one name, a held CHECK the author named, and a table
// the diff does not modify record nothing.
func recordServerNamedCheck(
	diff *difftypes.SchemaDiff,
	wanted schemamodel.Constraint,
	held catalog.Constraint,
	database *catalog.Database,
	semantics identifier.Semantics,
) {
	if !held.GeneratedName || !strings.EqualFold(held.Type, "CHECK") || wanted.Name == held.Name {
		return
	}
	key := newQualifiedTableIdentity(held.QualifiedTableName(), semantics)
	for i := range diff.TablesModified {
		table := &diff.TablesModified[i]
		if newQualifiedTableIdentity(table.TableName, semantics) != key {
			continue
		}
		if table.ServerNamedChecks == nil {
			table.ServerNamedChecks = make(map[string]string)
		}
		table.ServerNamedChecks[held.Name] = wanted.Name
		if holders := checkNameHolders(database, wanted.Name, held, semantics); len(holders) > 0 {
			if table.CheckNameHolders == nil {
				table.CheckNameHolders = make(map[string][]catalog.Constraint)
			}
			table.CheckNameHolders[wanted.Name] = holders
		}
		return
	}
}

// checkNameHolders answers, in the order database lists them, the constraints
// and the named defaults of database that hold name in the schema of the table
// of held, a CHECK the server named. A default is answered as a constraint of
// type DEFAULT on the table of its column. Names compare without regard to
// case, as SQL Server compares them under its default collation, so held is
// among them where name is its own in another case; a planner takes a CHECK
// declared under its own name for one it keeps, and reads no holder for it.
func checkNameHolders(database *catalog.Database, name string, held catalog.Constraint, semantics identifier.Semantics) []catalog.Constraint {
	if database == nil {
		return nil
	}
	wanted := constraintscope.Identity(semantics, held.QualifiedTableName(), name)
	holds := func(table, holder string) bool {
		identity := constraintscope.Identity(semantics, table, holder)
		return identity.Schema == wanted.Schema && strings.EqualFold(identity.Name, wanted.Name)
	}
	var holders []catalog.Constraint
	for _, constraint := range database.Constraints {
		if holds(constraint.QualifiedTableName(), constraint.Name) {
			holders = append(holders, constraint)
		}
	}
	for _, table := range database.Tables {
		for _, column := range table.Columns {
			if column.DefaultConstraintName != "" && holds(table.QualifiedName(), column.DefaultConstraintName) {
				holders = append(holders, catalog.Constraint{
					Name: column.DefaultConstraintName, TableName: table.Name, Schema: table.Schema,
					Type: "DEFAULT", ColumnName: column.Name,
				})
			}
		}
	}
	return holders
}

// swapDerivedNameCollisions settles a declared CHECK whose name Ptah derived
// that met, by name alone, a CHECK the server named for another condition.
// PostgreSQL names an unnamed CHECK over two columns of accounts
// accounts_check, the name an unlabeled HCL check block takes too, so the
// two meet though nothing relates them. Where a CHECK the server named for the
// declared condition is left unpaired, and an unnamed declaration of the
// held condition is left unpaired, each takes its counterpart instead: the
// table holds both conditions, and nothing is dropped or added. Otherwise the
// two stay met, and the comparison plans the held CHECK dropped and the
// declared one added under the name, in that order.
func swapDerivedNameCollisions(
	genConstraints map[tableMemberKey]schemamodel.Constraint,
	dbConstraints map[tableMemberKey]catalog.Constraint,
	unnamed func(schemamodel.Constraint) bool,
	serverNamed func(catalog.Constraint) bool,
	alike func(schemamodel.Constraint, catalog.Constraint) bool,
) {
	declared := unmatchedChecks(genConstraints, dbConstraints, unnamed)
	generated := unmatchedChecks(dbConstraints, genConstraints, serverNamed)
	for _, key := range sortedCheckKeys(genConstraints) {
		wanted := genConstraints[key]
		met, found := dbConstraints[key]
		if !found || !wanted.NameDerived || !serverNamed(met) || alike(wanted, met) {
			continue
		}
		have := slices.IndexFunc(generated, func(candidate tableMemberKey) bool {
			return candidate.table == key.table && alike(wanted, dbConstraints[candidate])
		})
		want := slices.IndexFunc(declared, func(candidate tableMemberKey) bool {
			return candidate.table == key.table && alike(genConstraints[candidate], met)
		})
		if have < 0 || want < 0 {
			continue
		}
		dbConstraints[key] = dbConstraints[generated[have]]
		delete(dbConstraints, generated[have])
		dbConstraints[declared[want]] = met
		generated = slices.Delete(generated, have, have+1)
		declared = slices.Delete(declared, want, want+1)
	}
}

// sortedCheckKeys answers the keys of the declared CHECK constraints in a
// fixed order.
func sortedCheckKeys(genConstraints map[tableMemberKey]schemamodel.Constraint) []tableMemberKey {
	return unmatchedChecks(genConstraints, make(map[tableMemberKey]catalog.Constraint), func(schemamodel.Constraint) bool { return true })
}

// sameCheck reports whether wanted, a declared CHECK, and held, one the
// database holds, are one constraint whatever their names: the same condition
// ([checkExpressionsAlike]), compared through the server's spelling of the
// declaration where checks holds one, and the same enforcement and deferral.
func sameCheck(
	wanted schemamodel.Constraint,
	held catalog.Constraint,
	dialect string,
	checks map[string]config.CheckExpression,
	semantics identifier.Semantics,
) bool {
	condition := wanted.CheckExpression
	if resolved, ok := resolvedCheckExpression(checks, wanted, semantics); ok && !resolved.Differs {
		condition = resolved.Expression
	}
	return wanted.NotEnforced == held.NotEnforced &&
		!deferralChanged(wanted, held) &&
		checkExpressionsAlike(condition, getStringValue(held.CheckClause), dialect)
}

// renamedServerNamedChecks pairs each CHECK the author named with a CHECK the
// server named on its table ([catalog.Constraint.GeneratedName]) that is the
// same constraint under another name ([sameCheck]), keyed by the held CHECK's
// table and name, on a dialect that renames a CHECK in place
// ([descriptor.Comparison.CheckRenames]). Each held CHECK pairs once, in a
// fixed order. A dialect that renames no CHECK answers nil, and the CHECK is
// dropped and added under the written name.
//
// A name the author writes is applied. Measured on SQL Server 2025, a table
// created with an unnamed CHECK (n > 0) holds CK__items__n__4AB81AF0. A schema
// that declares CONSTRAINT items_n_check CHECK (n > 0) over it renames that
// CHECK, so a later DROP CONSTRAINT items_n_check finds it. Paired as one
// CHECK instead, the plan reads synced and the name the author wrote is never
// held.
func renamedServerNamedChecks(
	genConstraints map[tableMemberKey]schemamodel.Constraint,
	dbConstraints map[tableMemberKey]catalog.Constraint,
	dialect string,
	checks map[string]config.CheckExpression,
	semantics identifier.Semantics,
) map[tableMemberKey]schemamodel.Constraint {
	if !comparisonOf(dialect).CheckRenames {
		return nil
	}
	declared := unmatchedChecks(genConstraints, dbConstraints, func(constraint schemamodel.Constraint) bool {
		return strings.TrimSpace(constraint.Name) != "" && !constraint.NameDerived && strings.TrimSpace(constraint.CheckExpression) != ""
	})
	generated := unmatchedChecks(dbConstraints, genConstraints, func(constraint catalog.Constraint) bool {
		return constraint.GeneratedName && strings.TrimSpace(getStringValue(constraint.CheckClause)) != ""
	})
	renamed := make(map[tableMemberKey]schemamodel.Constraint)
	for _, want := range declared {
		wanted := genConstraints[want]
		for i, have := range generated {
			if have.table != want.table || !sameCheck(wanted, dbConstraints[have], dialect, checks, semantics) {
				continue
			}
			renamed[have] = wanted
			generated = slices.Delete(generated, i, i+1)
			break
		}
	}
	return renamed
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
