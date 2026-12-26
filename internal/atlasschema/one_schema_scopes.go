package atlasschema

import (
	"fmt"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/schemaprep"
)

// PlaceInCurrentScope returns desired with the schema it was read at named as
// the one schema a run over current is about, when both were read at one
// schema each and the two schemas differ. Every other desired state comes back
// as it is.
//
// Each side's objects are read unqualified on a PostgreSQL-family server, so
// the comparison pairs what the two scopes hold. What still names a scope
// there is the schema's own entry, the grants on it, the default privileges in
// it and the extensions installed in it. SQL Server's read names the schema on
// each object as well. Kept, those names widen the read of the current side to
// a schema that neither URL selects there, and a schema of that name loses
// every object the desired side does not hold: with `--url ...?search_path=a` and
// `--to ...?search_path=b`, the target's own "b"."orders" is dropped with its
// rows. They also plan CREATE SCHEMA "b", and a GRANT on "b" beside a REVOKE
// on "a" for a privilege both sides hold. The community binary compares the
// two as one schema, whatever their names (stokaro/ptah#6565).
//
// A side read across the realm or the whole server names every schema it
// holds, and keeps them. So does a desired state read at the schemas the run
// named: an object it holds without a schema is in the schema it was read from,
// and is named there. Paired with the scope of the current side instead, the
// orders of a `--to ...?search_path=b` under `--schemas b` stands for
// "a"."orders", and the plan drops "b"."orders" of two equal databases.
func PlaceInCurrentScope(current catalog.ServerInfo, desired atlassource.State) (atlassource.State, error) {
	return placeInScope(OneCurrentSchema(current), desired, current.Dialect)
}

// OneCurrentSchema is the one schema a run over current is about, and empty
// where current is read across the realm or the whole server.
func OneCurrentSchema(current catalog.ServerInfo) string {
	if ConnectionIsRealmScoped(current) || current.WholeServer {
		return ""
	}
	return current.Schema
}

// placeToScope is [PlaceInCurrentScope] for a diff, whose current side is a
// resolved state rather than a connection.
func placeToScope(fromState, toState atlassource.State, dialect string) (atlassource.State, error) {
	if !readAtOneSchema(fromState) {
		return toState, nil
	}
	return placeInScope(fromState.DefaultSchema, toState, dialect)
}

// readAtOneSchema reports whether state was read from a database, or replayed
// on one, at the one schema its URL selects.
func readAtOneSchema(state atlassource.State) bool {
	return state.DB != nil && !state.RealmScoped && !state.WholeServer && state.DefaultSchema != ""
}

// placeInScope names the schema desired was read at as scope, or leaves its
// objects in their schemas where the run named them.
func placeInScope(scope string, desired atlassource.State, dialect string) (atlassource.State, error) {
	if scope == "" || !readAtOneSchema(desired) || desired.Schema == nil || desired.DefaultSchema == scope {
		return desired, nil
	}
	read := desired.DefaultSchema
	if desired.AtRequestedSchemas {
		placed, err := schemaprep.PlaceUnqualified(desired.Schema, read, dialect)
		if err != nil {
			return atlassource.State{}, fmt.Errorf("place the objects read from schema %q: %w", read, err)
		}
		desired.Schema = placed
		return desired, nil
	}
	placed, err := schemaprep.RenameSchema(desired.Schema, read, scope)
	if err != nil {
		return atlassource.State{}, fmt.Errorf("compare schema %q with schema %q: %w", read, scope, err)
	}
	if placed.FeatureObjects, placed.FeatureCoverage, err = featuresInScope(placed.FeatureObjects, placed.FeatureCoverage, read, scope, dialect); err != nil {
		return atlassource.State{}, fmt.Errorf("compare schema %q with schema %q: %w", read, scope, err)
	}
	desired.Schema = placed
	return desired, nil
}

// featuresInScope is objects and what the source knows of them with each
// identity in the schema read in scope instead, and with each extension
// installed in the schema read installed in scope. An identity whose schema the
// read left to the connection's default names no schema and is the same object
// in either scope, so it stays as it is, as an unqualified table does.
func featuresInScope(
	objects schemaext.Objects, coverage schemaext.Coverage, read, scope, dialect string,
) (schemaext.Objects, schemaext.Coverage, error) {
	part := objectidentity.NewBuilder(identifier.ForDialect(dialect)).TableParts(scope, "placed").Schema
	place := func(ref objectidentity.ID) (objectidentity.ID, bool) {
		if ref.Schema.Authored() != read {
			return ref, false
		}
		ref.Schema = part
		return ref, true
	}
	all, err := objects.All()
	if err != nil {
		return schemaext.Objects{}, schemaext.Coverage{}, err
	}
	moved := false
	for i, object := range all {
		if ref, inScope := place(object.Ref); inScope {
			all[i].Ref, moved = ref, true
		}
		if installed, ok := object.Value.(schemaext.PlacedInstallation); ok && installed.PlacementSchema(object.Ref) == read {
			all[i].Value, moved = installed.WithInstallationSchema(scope), true
		}
	}
	if moved {
		if objects, err = schemaext.NewObjects(all...); err != nil {
			return schemaext.Objects{}, schemaext.Coverage{}, err
		}
	}
	subjects, moved := coverage.SubjectRecords(), false
	for i, record := range subjects {
		if ref, inScope := place(record.Subject); inScope {
			subjects[i].Subject, moved = ref, true
		}
	}
	if moved {
		if coverage, err = schemaext.NewCoverage(coverage.Representation(), coverage.KindRecords(), subjects); err != nil {
			return schemaext.Objects{}, schemaext.Coverage{}, err
		}
	}
	return objects, coverage, nil
}
