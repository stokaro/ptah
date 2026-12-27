package mysql

import (
	"fmt"
	"slices"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/descriptortable"
)

// routinesShareNames holds whether a routine shares its name with the other
// objects of a schema, so that a new one can stand where another object stood.
var routinesShareNames = descriptortable.New(func(described descriptor.Dialect) bool {
	return described.Comparison.SharedObjectNamespace.Routines
})

// refuseDropWithoutCreate refuses a plan that drops an object to make room for
// a routine the target writes no CREATE for. The renderer writes a note for
// such a routine ([Planner.uncreatedReason]), so the plan would run the DROP
// and create nothing. A routine that takes the place of nothing keeps its note,
// and a changed one is not dropped; see [Planner.planFunctions].
func (p *Planner) refuseDropWithoutCreate(diff *difftypes.SchemaDiff) error {
	if diff == nil || !routinesShareNames.Get(p.targetDialect()) {
		return nil
	}
	// A catalog routine in the connected schema can be bare while the
	// declaration names its schema. Both spellings take the same name.
	key := diff.EffectiveIdentifierSemantics(p.targetDialect()).QualifiedTableIdentityKey
	dropped := make(map[string]string)
	for _, removed := range []struct {
		kind  string
		names []string
	}{
		{kind: "table", names: diff.TablesRemoved.Names()},
		{kind: "view", names: diff.ViewsRemoved.Names()},
		{kind: "materialized view", names: diff.MaterializedViewsRemoved.Names()},
		{kind: "function", names: diff.FunctionsRemoved.Names()},
		{kind: "procedure", names: diff.ProceduresRemoved.Names()},
	} {
		for _, name := range removed.names {
			dropped[key(name)] = removed.kind
		}
	}
	at := slices.IndexFunc(diff.FunctionsAdded, func(added difftypes.RoutineChange) bool {
		_, replaces := dropped[key(added.Function.Name)]
		return replaces && p.uncreatedReason(added.Function) != ""
	})
	if at < 0 {
		return nil
	}
	added := diff.FunctionsAdded[at].Function
	removedKind := dropped[key(added.Name)]
	return fmt.Errorf("%w: %s %s would take the place of the %s of that name, and the plan would drop the %s and create nothing: %s",
		ptaherr.ErrUnsupportedFeature, routineWord(added), added.Name, removedKind, removedKind, p.uncreatedReason(added))
}

// uncreatedReason says why the target's renderer writes a note rather than a
// CREATE for routine, and is empty for a routine it creates.
func (p *Planner) uncreatedReason(routine schemamodel.Function) string {
	if p.runsRoutineLanguage(routine.Language) {
		return ""
	}
	return fmt.Sprintf("it is written in %s, which this server does not run", routine.Language)
}
