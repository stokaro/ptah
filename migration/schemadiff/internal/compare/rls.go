package compare

import (
	"sort"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/normalize"
	"ptah.run/internal/rlspolicy"
)

// RLSPoliciesWithSemantics compares the row-level security policies of both
// schemas, and records the result on diff. A policy only one side holds goes to
// RLSPoliciesAdded or RLSPoliciesRemoved, and one with another definition to
// RLSPoliciesModified, each list sorted by the table and then by the name.
//
// semantics are the identifier rules the target resolved, so the two sides'
// spellings of the owning table are one identity.
//
// A PostgreSQL policy name is scoped to its table, not to the schema. Measured
// on PostgreSQL 17.10: `CREATE POLICY tenant_isolation` succeeds on
// `public.alpha_orders` and again on `public.zeta_orders`, leaving two rows in
// `pg_policy`, and is refused only when repeated on the same table
// ("policy \"tenant_isolation\" for table \"alpha_orders\" already exists").
// Keying either side by the policy name alone therefore collapses distinct
// policies into one entry, and the loser is compared against the wrong
// counterpart or disappears (stokaro/ptah#1276).
//
// The table component goes through [tableMemberKey] rather than the raw string
// for the reason recorded on that type: the database reports a table's schema
// as empty wherever the engine treats it as implicit, while the desired schema
// carries it explicitly, so `alpha_orders` and `public.alpha_orders` are two
// spellings of one table. Only the MATCHING is normalized -- what each side is
// reported as stays the string that side supplied, because the planner renders
// those names.
//
// dialect names the target, which decides what a policy without a TO clause
// applies to; see [rlspolicy.Roles].
func RLSPoliciesWithSemantics(
	desired *schemamodel.Database,
	database *catalog.Database,
	diff *difftypes.SchemaDiff,
	semantics identifier.Semantics,
	dialect string,
	cov Coverage,
) {
	// Build lookup maps for RLS policy comparison, keyed by the owning table
	// and the policy name together.
	generatedPolicyMap := make(map[tableMemberKey]schemamodel.RLSPolicy, len(desired.RLSPolicies))
	for _, rlsPolicy := range desired.RLSPolicies {
		key := newTableMemberKey(rlsPolicy.Table, rlsPolicy.Name, semantics)
		// Two declarations under one identity are recorded rather than silently
		// reduced to the one the map keeps. A planner refuses the diff on this
		// list; without it the collision is invisible from here on, because the
		// pair has already become a single entry (stokaro/ptah#2440).
		if previous, collides := generatedPolicyMap[key]; collides {
			diff.RLSPolicyIdentityConflicts = append(diff.RLSPolicyIdentityConflicts,
				difftypes.RLSPolicyConflict{First: previous, Second: rlsPolicy})
			continue
		}
		generatedPolicyMap[key] = rlsPolicy
	}

	databasePolicyMap := make(map[tableMemberKey]catalog.RLSPolicy, len(database.RLSPolicies))
	for _, rlsPolicy := range database.RLSPolicies {
		databasePolicyMap[newTableMemberKey(rlsPolicy.Table, rlsPolicy.Name, semantics)] = rlsPolicy
	}

	// Find added policies (inline logic to avoid duplication detection)
	for key, generatedPolicy := range generatedPolicyMap {
		if _, exists := databasePolicyMap[key]; !exists {
			diff.RLSPoliciesAdded = append(diff.RLSPoliciesAdded, difftypes.RLSPolicyRef{
				PolicyName: generatedPolicy.Name,
				TableName:  generatedPolicy.Table,
				Desired:    generatedPolicy,
			})
		}
	}

	// Find removed policies
	for key, dbPolicy := range databasePolicyMap {
		if _, exists := generatedPolicyMap[key]; !exists {
			policyRef := difftypes.RLSPolicyRef{
				PolicyName: dbPolicy.Name,
				TableName:  dbPolicy.Table,
			}
			diff.RLSPoliciesRemoved = append(diff.RLSPoliciesRemoved, policyRef)
		}
	}

	// Detect policy definition modifications
	for key, generatedPolicy := range generatedPolicyMap {
		if databasePolicy, policyExists := databasePolicyMap[key]; policyExists {
			diff.Matched.RLSPolicies++
			policyComparison := RLSPolicyDefinitionsWithDialect(generatedPolicy, databasePolicy, dialect)
			if len(policyComparison.Changes) > 0 {
				policyComparison.Desired = generatedPolicy
				diff.RLSPoliciesModified = append(diff.RLSPoliciesModified, policyComparison)
			}
		}
	}

	// The Atlas-compatible surface omits `policy` blocks the binary it stands in
	// for refuses; a document that left one out has said nothing about it
	// (stokaro/ptah#1276).
	//
	// A declared policy is always planned: the planner emits
	// `DROP POLICY IF EXISTS` immediately followed by `CREATE POLICY`, so the
	// pair converges whether or not the read looked for policies. Nothing is
	// ever withheld here; the withheld list is still passed on rather than
	// discarded, so that a future guard change shows up as a diagnostic instead
	// of as silence.
	kept, withheld := keepPlannedPolicyAdditions(cov, diff.RLSPoliciesAdded, alwaysGuardedCreations())
	diff.RLSPoliciesAdded = kept
	cov.recordUndecidedAdditions(withheld)
	diff.RLSPoliciesRemoved = keepPlannedPolicyRemovals(cov, diff.RLSPoliciesRemoved)

	// Ensure consistent ordering of results. The policy name alone is not a
	// total order once two tables may share one, so the table leads.
	sortRLSPolicyRefs(diff.RLSPoliciesAdded)
	sortRLSPolicyRefs(diff.RLSPoliciesRemoved)
	sort.Slice(diff.RLSPoliciesModified, func(i, j int) bool {
		if diff.RLSPoliciesModified[i].TableName == diff.RLSPoliciesModified[j].TableName {
			return diff.RLSPoliciesModified[i].PolicyName < diff.RLSPoliciesModified[j].PolicyName
		}
		return diff.RLSPoliciesModified[i].TableName < diff.RLSPoliciesModified[j].TableName
	})
}

func sortRLSPolicyRefs(refs []difftypes.RLSPolicyRef) {
	sort.Slice(refs, func(i, j int) bool {
		if refs[i].TableName == refs[j].TableName {
			return refs[i].PolicyName < refs[j].PolicyName
		}
		return refs[i].TableName < refs[j].TableName
	})
}

// keepPlannedPolicyAdditions splits planned policy creations into the ones this
// comparison plans and the ones it withholds, on the same rule as
// [Coverage.keepPlannedAdditions]: the read's silence is authoritative, or the
// creation is guarded and does not need it.
//
// A policy has its own list shape rather than a bare name, so it cannot use the
// shared filter; the owning schema is taken from the policy's table, since a
// policy in a schema nobody read is not described either. The withheld entries
// are reported by policy name, which is how [keepPlannedPolicyRemovals] and the
// coverage record spell one.
func keepPlannedPolicyAdditions(
	cov Coverage,
	planned []difftypes.RLSPolicyRef,
	guarded creationGuard,
) (kept []difftypes.RLSPolicyRef, withheld []coverage.Object) {
	if planned == nil {
		return nil, nil
	}
	kept = make([]difftypes.RLSPolicyRef, 0, len(planned))
	for _, ref := range planned {
		schema, _ := qualifiedName(ref.TableName)
		if cov.PlansAddition(coverage.Policy, schema, ref.PolicyName) || guarded(ref.PolicyName) {
			kept = append(kept, ref)
			continue
		}
		withheld = append(withheld, cov.withheldAddition(
			coverage.Policy, ref.PolicyName, schema, []string{ref.PolicyName}))
	}
	return kept, withheld
}

// keepPlannedPolicyRemovals drops every policy the desired state never claimed
// to describe. A policy has its own list shape rather than a bare name, so it
// cannot use the shared filter; the owning schema is taken from the policy's
// table, since a policy in a schema nobody read is not described either.
func keepPlannedPolicyRemovals(cov Coverage, planned []difftypes.RLSPolicyRef) []difftypes.RLSPolicyRef {
	if planned == nil {
		return nil
	}
	out := make([]difftypes.RLSPolicyRef, 0, len(planned))
	for _, ref := range planned {
		schema, _ := qualifiedName(ref.TableName)
		if cov.PlansRemoval(coverage.Policy, schema, ref.PolicyName) {
			out = append(out, ref)
		}
	}
	return out
}

// RLSEnabledTablesWithSemantics compares which tables have row-level security
// enabled, and records the ones to enable in RLSEnabledTablesAdded and the ones
// to disable in RLSEnabledTablesRemoved, each list sorted by name.
//
// The two sides spell the table differently and could not match until they were
// normalized: the database side comes from [catalog.Table.QualifiedName], which
// carries the schema the reader found, while a declaration carries whatever the
// author wrote. `secured` and `public.secured` were two tables, so an unchanged
// schema planned `ENABLE ROW LEVEL SECURITY` on a table that already had it and
// `DISABLE` on the same table, every run.
//
// Same defect as [tableMemberKey] (stokaro/ptah#1232), in a comparator that
// keys by raw string; one of the instances collected in stokaro/ptah#1276.
//
// The reported names stay the strings each side supplied, because they are what
// the planner renders. Only the matching is normalized.
//
// FORCE is compared too in the dialect-neutral comparison, whose both sides
// come from Ptah's own models. A target's reader has no flag to report here:
// the PostgreSQL family's row-level security belongs to its owner, and no other
// target has FORCE, so a declaration asking for it would differ from the
// database on every run.
func RLSEnabledTablesWithSemantics(
	desired *schemamodel.Database,
	database *catalog.Database,
	diff *difftypes.SchemaDiff,
	semantics identifier.Semantics,
	dialect string,
) {
	// Create sets for comparison
	// The declaration rather than its name: the enablement travels with the
	// change, so a planner that renders a declared comment reads it off the
	// entry (stokaro/ptah#2315).
	genRLSTables := make(map[tableIdentity]schemamodel.RLSEnabledTable)
	for _, rlsTable := range desired.RLSEnabledTables {
		genRLSTables[newQualifiedTableIdentity(rlsTable.Table, semantics)] = rlsTable
	}

	dbRLSTables := make(map[tableIdentity]string)
	for _, table := range database.Tables {
		if table.RLSEnabled {
			dbRLSTables[newTableIdentity(table.Schema, table.Name, semantics)] = table.QualifiedName()
		}
	}

	dbForcedTables := make(map[tableIdentity]bool)
	for _, table := range database.Tables {
		if table.RLSForced {
			dbForcedTables[newTableIdentity(table.Schema, table.Name, semantics)] = true
		}
	}
	comparesForce := dialect == ""

	// Find tables that need RLS enabled, and tables whose FORCE flag moves.
	for identity, declared := range genRLSTables {
		_, enabled := dbRLSTables[identity]
		if !enabled {
			diff.RLSEnabledTablesAdded = append(diff.RLSEnabledTablesAdded, declared)
		} else {
			diff.Matched.RLSEnabledTables++
		}
		// A table this diff enables is enabled with the FORCE its declaration
		// asks for, so only the other direction is left for it: a flag the
		// database kept from an earlier enablement and the declaration does not
		// want. FORCE survives DISABLE in PostgreSQL, so that state is ordinary.
		forced := dbForcedTables[identity]
		if comparesForce && declared.Forced != forced && (enabled || !declared.Forced) {
			diff.RLSForceChanged = append(diff.RLSForceChanged, declared)
		}
	}

	// Find tables that need RLS disabled.
	//
	// A table the description declares POLICIES for is not one of them, even
	// when the description carries no enablement of its own. The planner
	// already reads a declared policy on a new table as a request to enable
	// row-level security -- a policy on a table without it does nothing at all
	// -- so a comparator that read the same silence as a request to DISABLE
	// contradicted the plan one run earlier.
	//
	// Measured on PostgreSQL 17.11 with a document declaring three policies and
	// no `row_security` block: the first apply emitted
	// `ALTER TABLE docs ENABLE ROW LEVEL SECURITY` and the second emitted
	// `DISABLE`, leaving the policies in place and unenforced. Applying the same
	// file twice turned a security control off (stokaro/ptah#2048).
	//
	// The other end was available -- the planner could stop enabling -- and this
	// is the end that keeps the control on. A description that wants row-level
	// security off says so by not declaring policies for the table.
	declaredPolicyTables := make(map[tableIdentity]struct{}, len(desired.RLSPolicies))
	for _, policy := range desired.RLSPolicies {
		declaredPolicyTables[newQualifiedTableIdentity(policy.Table, semantics)] = struct{}{}
	}
	cov := removalCoverage(desired, semantics)
	for identity, tableName := range dbRLSTables {
		if _, declared := genRLSTables[identity]; declared {
			continue
		}
		if schema, _ := qualifiedName(tableName); !cov.PlansRemovalIn(schema) {
			continue
		}
		if _, hasPolicies := declaredPolicyTables[identity]; hasPolicies {
			continue
		}
		// The name alone, and only the name: this enablement is one the database
		// reports and no declaration describes.
		diff.RLSEnabledTablesRemoved = append(diff.RLSEnabledTablesRemoved,
			schemamodel.RLSEnabledTable{Table: tableName})
	}

	// Sort for consistent output
	sortRLSEnabledTables(diff.RLSEnabledTablesAdded)
	sortRLSEnabledTables(diff.RLSEnabledTablesRemoved)
	sort.Slice(diff.RLSForceChanged, func(i, j int) bool {
		return diff.RLSForceChanged[i].Table < diff.RLSForceChanged[j].Table
	})
}

// RLSPolicyDefinitionsWithDialect compares one policy both sides hold, and
// returns each clause that differs under its key in Changes: the command of FOR,
// the roles of TO, PERMISSIVE or RESTRICTIVE, and the USING and WITH CHECK
// expressions. dialect decides what a policy without a TO clause applies to.
func RLSPolicyDefinitionsWithDialect(
	genPolicy schemamodel.RLSPolicy,
	dbPolicy catalog.RLSPolicy,
	dialect string,
) difftypes.RLSPolicyDiff {
	policyDiff := difftypes.RLSPolicyDiff{
		PolicyName: genPolicy.Name,
		TableName:  genPolicy.Table,
		Changes:    make(map[string]string),
	}

	// Compare policy type (FOR clause), folded so an unspecified clause and an
	// explicit ALL are the same value on both sides (stokaro/ptah#2211).
	if rlspolicy.Command(genPolicy.PolicyFor) != rlspolicy.Command(dbPolicy.PolicyFor) {
		policyDiff.Changes["policy_for"] = difftypes.ChangeText(dbPolicy.PolicyFor, genPolicy.PolicyFor)
	}

	// Compare target roles (TO clause), folded so an omitted clause and the
	// PUBLIC the catalog reports for it are one value; see [rlspolicy.Roles].
	if rlspolicy.Roles(dialect, genPolicy.ToRoles) != rlspolicy.Roles(dialect, dbPolicy.ToRoles) {
		policyDiff.Changes["to_roles"] = difftypes.ChangeText(dbPolicy.ToRoles, genPolicy.ToRoles)
	}

	// Compare the AS clause. Permissive and restrictive policies combine
	// differently -- permissive ones are OR-ed, restrictive ones AND-ed over
	// the result -- so a comparison that skipped this reports two policies
	// equal while one grants what the other withholds (stokaro/ptah#3121).
	if genPolicy.Restrictive != dbPolicy.Restrictive {
		policyDiff.Changes["as"] = difftypes.ChangeText(rlspolicy.AsClause(dbPolicy.Restrictive), rlspolicy.AsClause(genPolicy.Restrictive))
	}

	// Compare the two clauses through the textual normalizer. PostgreSQL's
	// row-level security, whose stored parse tree adds casts the declaration
	// never wrote, is compared by its owner; see package pgpolicy.
	declaredUsing, declaredWithCheck := genPolicy.UsingExpression, genPolicy.WithCheckExpression
	if normalize.Expression(declaredUsing) != normalize.Expression(dbPolicy.UsingExpression) {
		policyDiff.Changes["using_expression"] = difftypes.ChangeText(dbPolicy.UsingExpression, genPolicy.UsingExpression)
	}
	if normalize.Expression(declaredWithCheck) != normalize.Expression(dbPolicy.WithCheckExpression) {
		policyDiff.Changes["with_check_expression"] = difftypes.ChangeText(dbPolicy.WithCheckExpression, genPolicy.WithCheckExpression)
	}

	return policyDiff
}

// sortRLSEnabledTables orders enablements by the table name the list was sorted
// on when it was a list of names.
func sortRLSEnabledTables(tables difftypes.RLSEnabledTableChanges) {
	sort.Slice(tables, func(i, j int) bool { return tables[i].Table < tables[j].Table })
}
