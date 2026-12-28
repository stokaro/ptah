package compare

import (
	"fmt"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemacomparison"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/definer"
	"ptah.run/internal/mysqlroutine"
	"ptah.run/internal/tableref"
)

// ValidateRoutineDefinerReplacements refuses a routine replacement that would
// silently change the execution principal.
//
// On a target with [capability.RoutineReplacementResetsDefiner], Ptah's plan
// replaces a modified routine by DROP followed by CREATE, unless every change
// is a characteristic ALTER sets in place ([mysqlroutine.AltersInPlace]), and
// the CREATE makes the connected account the new definer. When both the
// current and the desired security are DEFINER and the routine's definer is
// another account, that is a change of the principal the body runs as, which
// the declaration did not ask for. The capability is the gate, not the dialect: the rule holds wherever
// the plan replaces a routine that way. A routine that states no security mode
// is read through routines, the target's rules, as the comparison reads it:
// on the MySQL family it is a definer routine.
//
// A routine whose definer or connected account the read did not record, such as
// one from a description rather than a live read, is refused as well: treating
// missing facts as the same account would allow the change this guard exists
// to stop. Whether the definer is the connected account is [definer.Replace]'s
// answer, which the MySQL planner's view rule reads too.
//
// Only database-aware comparison has an error channel and reader-supplied
// ownership facts, so the validation belongs on that boundary rather than in
// FunctionsWithSemantics or the planner. The latter would see the unsafe diff
// only after comparison had already represented it as an executable change.
func ValidateRoutineDefinerReplacements(
	desired *schemamodel.Database,
	database *catalog.Database,
	diff *difftypes.SchemaDiff,
	dialect string,
	caps capability.Capabilities,
	semantics identifier.Semantics,
	routines schemacomparison.Routines,
) error {
	if !caps.Has(capability.RoutineReplacementResetsDefiner) || desired == nil || database == nil || diff == nil ||
		len(diff.FunctionsModified) == 0 {
		return nil
	}

	modified := make(map[string]difftypes.FunctionDiff, len(diff.FunctionsModified))
	for _, functionDiff := range diff.FunctionsModified {
		modified[routineKeyWithKind(functionDiff.Desired.Kind, functionDiff.FunctionName)] = functionDiff
	}

	semantics = semantics.Normalize("")
	for _, desired := range desired.Functions {
		change, ok := modified[routineKeyWithKind(desired.Kind, desired.Name)]
		if !ok {
			continue
		}
		// A change the plan makes by ALTER FUNCTION or ALTER PROCEDURE keeps
		// the definer, so nothing is replaced.
		if mysqlroutine.AltersInPlace(change.Changes, change.Desired.Security) {
			continue
		}
		current, ok := findCurrentFunctionForDesired(desired, database.Functions, dialect, semantics)
		if !ok {
			continue
		}

		desired.Canonicalize()
		// A routine that states no security mode runs with the rights the
		// target gives it, which on the MySQL family is its definer's.
		withTargetDefaults(&desired, &current, routines)
		// A routine in a language the target does not run is left alone,
		// with no DROP, so nothing is replaced. The targets with the
		// capability are the MySQL family, whose plan decides this with
		// mysqlroutine.RunsLanguage.
		if !mysqlroutine.RunsLanguage(desired.Language, externalRoutineLanguages.Get(dialect)) {
			continue
		}
		if !strings.EqualFold(current.Security, "DEFINER") || desired.Security != "DEFINER" {
			continue
		}
		kind := "function"
		if desired.IsProcedure() {
			kind = "procedure"
		}
		switch definer.Replace(current.Definer, database.CurrentAccount) {
		case definer.Kept:
			continue
		case definer.Unknown:
			return fmt.Errorf(
				"%w: cannot safely replace %s %s %q with SQL SECURITY DEFINER: "+
					"catalog ownership facts are incomplete (definer %q, connected account %q); "+
					"the replacement could change its execution principal",
				ptaherr.ErrInvalidSchemaDiff,
				dialect,
				kind,
				desired.Name,
				current.Definer,
				database.CurrentAccount,
			)
		default:
			return fmt.Errorf(
				"%w: cannot safely replace %s %s %q with SQL SECURITY DEFINER: "+
					"catalog definer %q differs from connected account %q; dropping and recreating "+
					"it would change the execution principal. Connect as the routine definer, "+
					"declare SQL SECURITY INVOKER, or leave it unchanged",
				ptaherr.ErrInvalidSchemaDiff,
				dialect,
				kind,
				desired.Name,
				current.Definer,
				database.CurrentAccount,
			)
		}
	}
	return nil
}

func findCurrentFunctionForDesired(
	desired schemamodel.Function,
	current []catalog.Function,
	dialect string,
	semantics identifier.Semantics,
) (catalog.Function, bool) {
	if semantics.DefaultSchema != "" {
		byIdentity := make(map[objectIdentity]catalog.Function, len(current))
		for _, function := range current {
			identity := newObjectIdentity(
				routineIdentityKind(function.Kind),
				function.Schema,
				routineIdentityKey(function.Name, dialect),
				semantics,
			)
			byIdentity[identity] = function
		}
		identity := newQualifiedObjectIdentity(
			routineIdentityKind(desired.Kind),
			qualifiedRoutineIdentityKey(desired.Name, dialect),
			semantics,
		)
		function, ok := byIdentity[identity]
		return function, ok
	}

	byName := make(map[string][]catalog.Function, len(current))
	byQualifiedName := make(map[string]catalog.Function, len(current))
	for _, function := range current {
		key := routineIdentityKey(function.Name, dialect)
		byName[routineKeyWithKind(function.Kind, key)] = append(byName[routineKeyWithKind(function.Kind, key)], function)
		byQualifiedName[routineKeyWithKind(function.Kind, tableref.Canonical(function.Schema, key))] = function
	}
	return findDatabaseFunction(
		desired.Kind,
		qualifiedRoutineIdentityKey(desired.Name, dialect),
		byName,
		byQualifiedName,
	)
}

// ValidateTriggerDefinerReplacements checks the final replacement list.
// It includes unchanged triggers recreated to preserve firing order.
func ValidateTriggerDefinerReplacements(database *catalog.Database, diff *difftypes.SchemaDiff, dialect string, semantics identifier.Semantics) error {
	if database == nil || diff == nil || !definer.ViewsHaveSQLSecurity(dialect) {
		return nil
	}
	if err := validateSourceDefiners(diff, database.CurrentAccount); err != nil {
		return err
	}
	paired := make([]bool, len(database.Triggers))
	for _, change := range diff.TriggersModified {
		if change.StatusOnly() {
			continue
		}
		index := matchingDatabaseTrigger(database.Triggers, paired, change.Desired, semantics)
		if index < 0 {
			continue
		}
		current := database.Triggers[index]
		if definer.Replace(current.Definer, database.CurrentAccount) != definer.Kept {
			return fmt.Errorf("%w: cannot safely replace %s trigger %q with catalog definer %q as connected account %q. "+
				"Connect as the trigger definer or leave the trigger and its firing order unchanged",
				ptaherr.ErrInvalidSchemaDiff, dialect, current.Name, current.Definer, database.CurrentAccount)
		}
	}
	return nil
}

// A CREATE without the requested account executes with the deployer's
// privileges. Check actual writes only, so comparing a dump with a synced
// database stays possible.
func validateSourceDefiners(diff *difftypes.SchemaDiff, account string) error {
	check := func(kind, name, owner, security string) error {
		if owner == "" || strings.EqualFold(security, "INVOKER") || definer.Replace(owner, account) == definer.Kept {
			return nil
		}
		return fmt.Errorf("%w: cannot create %s %q with source DEFINER %q as connected account %q. "+
			"The plan would run the body with the applying account's privileges. Apply the original SQL with its DEFINER clause or remove the clause to accept the change",
			ptaherr.ErrInvalidSchemaDiff, kind, name, owner, account)
	}
	for _, view := range diff.ViewsAdded {
		if err := check("view", view.Name, view.SourceDefiner, view.Security); err != nil {
			return err
		}
	}
	for _, change := range diff.ViewsModified {
		view := change.Desired
		if err := check("view", view.Name, view.SourceDefiner, view.Security); err != nil {
			return err
		}
	}
	for _, ref := range diff.TriggersAdded {
		if err := check("trigger", ref.Desired.Name, ref.Desired.SourceDefiner, ""); err != nil {
			return err
		}
	}
	for _, change := range diff.TriggersModified {
		if err := check("trigger", change.Desired.Name, change.Desired.SourceDefiner, ""); err != nil {
			return err
		}
	}
	for _, fn := range diff.FunctionsAdded.Declarations() {
		if err := check("routine", fn.Name, fn.SourceDefiner, fn.Security); err != nil {
			return err
		}
	}
	for _, change := range diff.FunctionsModified {
		fn := change.Desired
		if !mysqlroutine.AltersInPlace(change.Changes, fn.Security) {
			if err := check("routine", fn.Name, fn.SourceDefiner, fn.Security); err != nil {
				return err
			}
		}
	}
	return nil
}
