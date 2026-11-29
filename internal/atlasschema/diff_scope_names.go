package atlasschema

import (
	"slices"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlassource"
)

// withoutTheToScope leaves the schema the --to side was read at out of the
// --to side, when both sides were read from a database at one schema each and
// the two schemas differ. Each side's objects are read unqualified, so the diff
// compares what the two scopes hold, and the --to scope's own name is not an
// object to add. Kept, `--from ...?search_path=a --to ...?search_path=b` plans
// `CREATE SCHEMA IF NOT EXISTS "b"` ahead of the object changes, which the
// community binary does not write (stokaro/ptah#6565).
//
// A side read across the realm or the whole server names every schema it
// holds, and keeps them.
func withoutTheToScope(fromState, toState atlassource.State) atlassource.State {
	if !readAtOneSchema(fromState) || !readAtOneSchema(toState) || toState.Schema == nil ||
		fromState.DefaultSchema == toState.DefaultSchema {
		return toState
	}
	desired := *toState.Schema
	desired.Schemas = slices.DeleteFunc(slices.Clone(desired.Schemas), func(schema schemamodel.Schema) bool {
		return schema.Name == toState.DefaultSchema
	})
	toState.Schema = &desired
	return toState
}

// readAtOneSchema reports whether state was read from a database, or replayed
// on one, at the one schema its URL selects.
func readAtOneSchema(state atlassource.State) bool {
	return state.DB != nil && !state.RealmScoped && !state.WholeServer && state.DefaultSchema != ""
}
