package atlasschema

import (
	"cmp"
	"fmt"
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/feature/pgextension"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/pgtypeext"
	"ptah.run/internal/pgtypename"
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
	placed, err := placeInScope(fromState.DefaultSchema, toState, dialect)
	if err != nil {
		return atlassource.State{}, err
	}
	if placed.Schema, err = WithCurrentPlacement(placed.Schema, fromState.DB, placed.PlacedIn, dialect); err != nil {
		return atlassource.State{}, err
	}
	return placed, nil
}

// readAtOneSchema reports whether state was read from a database, or replayed
// on one, at the one schema its URL selects.
func readAtOneSchema(state atlassource.State) bool {
	return state.DB != nil && !state.RealmScoped && !state.WholeServer && state.DefaultSchema != ""
}

// placeInScope names the schema desired was read at as scope, or leaves its
// objects in their schemas where the run named them.
func placeInScope(scope string, desired atlassource.State, dialect string) (atlassource.State, error) {
	if scope == "" || !readAtOneSchema(desired) || desired.Schema == nil {
		return desired, nil
	}
	desired = withoutSourceLogin(desired)
	if desired.DefaultSchema == scope {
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
	placed, err := schemaprep.RenameSchema(withoutCreatedState(desired.Schema, read, dialect), read, scope)
	if err != nil {
		return atlassource.State{}, fmt.Errorf("compare schema %q with schema %q: %w", read, scope, err)
	}
	if placed.FeatureObjects, placed.FeatureCoverage, err = featuresInScope(placed.FeatureObjects, placed.FeatureCoverage, read, scope, dialect); err != nil {
		return atlassource.State{}, fmt.Errorf("compare schema %q with schema %q: %w", read, scope, err)
	}
	desired.Schema, desired.PlacedIn = placed, scope
	return desired, nil
}

// WithCurrentPlacement returns desired with what current, the read of the target
// it is compared with, says about two facts that belong to the database rather
// than to its schema scope. scope is [atlassource.State.PlacedIn], and an empty
// one, which is a desired state that keeps its schemas, returns desired as it
// is.
//
// An extension the target has installed stays in the schema it is in. The
// source has it in the schema that was read, or in a third one, for reasons of
// its own, and a move breaks each object of the target that finds the
// extension's types and functions where they are. An extension the target lacks
// is created in scope.
//
// The rights a new database gives PUBLIC on its default schema stay where scope
// is that schema and current holds them. The source has no word on them: a
// schema somebody created starts with none.
func WithCurrentPlacement(
	desired *schemamodel.Database, current *catalog.Database, scope, dialect string,
) (*schemamodel.Database, error) {
	if desired == nil || current == nil || scope == "" {
		return desired, nil
	}
	installed := make(map[objectidentity.Key]string)
	observed, err := current.FeatureObjects.All()
	if err != nil {
		return nil, err
	}
	for _, object := range observed {
		if value, ok := object.Value.(schemaext.SchemaInstallation); ok {
			installed[object.Ref.Key()] = value.InstalledSchema()
		}
	}
	kept := *desired
	extensions := make(map[string]extensionPlacement)
	objects, err := desired.FeatureObjects.All()
	if err != nil {
		return nil, err
	}
	for _, object := range objects {
		schema := installed[object.Ref.Key()]
		renamer, ok := object.Value.(schemaext.SchemaRenamer)
		declared := scope
		if placement, places := object.Value.(schemaext.SchemaPlacement); places {
			declared = cmp.Or(placement.PlacementSchema(object.Ref), scope)
		}
		if !ok || schema == "" || schema == declared {
			continue
		}
		if object.Ref.Kind == objectidentity.Kind(pgextension.ExtensionKind) {
			extensions[pgextension.Name(object.Ref)] = extensionPlacement{source: declared, target: schema}
		}
		object.Ref, object.Value = renamer.WithSchemaRenamed(object.Ref, declared, schema)
		if kept.FeatureObjects, err = kept.FeatureObjects.Replace(object); err != nil {
			return nil, fmt.Errorf("keep %s in schema %q: %w", object.Ref.Path(), schema, err)
		}
	}
	kept.Fields = placedExtensionColumns(desired.Fields, extensions, scope)
	kept.Grants = append(slices.Clone(desired.Grants), createdRightsLeftOut(desired, current, scope, dialect)...)
	return &kept, nil
}

type extensionPlacement struct {
	source, target string
}

// placedExtensionColumns names an extension's types where the target keeps
// the extension. A source may spell a column x.hstore even though the target
// has no schema x. A namesake outside the installation schema is a different
// type and keeps its spelling.
func placedExtensionColumns(fields []schemamodel.Field, extensions map[string]extensionPlacement, scope string) []schemamodel.Field {
	if len(extensions) == 0 {
		return fields
	}
	providers := pgtypeext.Types()
	placed := slices.Clone(fields)
	for i, field := range fields {
		ref, ok := pgtypename.Parse(field.Type)
		if !ok {
			continue
		}
		installation, found := extensions[providers[ref.Name]]
		if !found || cmp.Or(ref.Schema, scope) != installation.source {
			continue
		}
		ref.Schema = installation.target
		placed[i].Type = ref.String()
	}
	return placed
}

// createdRightsLeftOut is a grant for each right the server gives PUBLIC on the
// default schema of every database it creates, which current holds on scope and
// desired says nothing about.
func createdRightsLeftOut(desired *schemamodel.Database, current *catalog.Database, scope, dialect string) []schemamodel.Grant {
	described, _ := platform.Lookup(dialect)
	if scope != described.DefaultSchema {
		return nil
	}
	declared := func(privilege string) bool {
		return slices.ContainsFunc(slices.Concat(desired.Grants, desired.RevokedGrants), func(grant schemamodel.Grant) bool {
			return grant.OnSchema == scope && grant.Role == publicRole && slices.Contains(grant.Privileges, privilege)
		})
	}
	var left []schemamodel.Grant
	for _, grant := range current.Grants {
		if grant.ObjectType == "SCHEMA" && grant.ObjectName == scope && grant.Role == publicRole && !grant.WithOption &&
			createdRight(described.Conversion, grant.Privilege) && !declared(grant.Privilege) {
			left = append(left, schemamodel.Grant{Role: publicRole, OnSchema: scope, Privileges: []string{grant.Privilege}})
		}
	}
	return left
}

// publicRole is the grantee that stands for every role.
const publicRole = "PUBLIC"

// createdRight reports whether the server gives PUBLIC privilege on the default
// schema of every database it creates. The descriptor names no release, so
// CREATE, which PostgreSQL 14 and earlier give as well, is read as granted.
func createdRight(given descriptor.Conversion, privilege string) bool {
	return given.DefaultSchemaUsage && privilege == "USAGE" || given.DefaultSchemaCreate && privilege == "CREATE"
}

// withoutCreatedState is database without what the server gives the default
// schema of every database it creates, where read is that schema: the rights of
// PUBLIC on it and its comment, which a read reports beside what somebody
// granted. Nobody declared them, and as declarations they open the schema of
// the current side to every role: `--url ...?search_path=a` and
// `--to ...?search_path=public` of two databases whose objects are equal plan
// GRANT USAGE ON SCHEMA "a" TO PUBLIC and the comment "standard public schema".
func withoutCreatedState(database *schemamodel.Database, read, dialect string) *schemamodel.Database {
	described, _ := platform.Lookup(dialect)
	if read != described.DefaultSchema {
		return database
	}
	given := described.Conversion
	kept := *database
	kept.Schemas = slices.Clone(database.Schemas)
	for i := range kept.Schemas {
		if kept.Schemas[i].Name == read && kept.Schemas[i].Comment == given.DefaultSchemaComment {
			kept.Schemas[i].Comment = ""
		}
	}
	kept.Grants = nil
	for _, grant := range database.Grants {
		if grant.OnSchema == read && !grant.WithOption && grant.Role == publicRole {
			grant.Privileges = slices.DeleteFunc(slices.Clone(grant.Privileges), func(privilege string) bool {
				return createdRight(given, privilege)
			})
			if len(grant.Privileges) == 0 {
				continue
			}
		}
		kept.Grants = append(kept.Grants, grant)
	}
	return &kept
}

// featuresInScope is objects and what the source knows of them with each name
// in the schema read in scope instead: the identity of an object, and every name
// a [schemaext.SchemaRenamer] holds itself. Renamed in the identity alone, a
// synonym of read is compared with the one of scope and created in read. An
// identity whose schema the read left to the connection's default names no
// schema and is the same object in either scope, so it stays as it is, as an
// unqualified table does.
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
	for i, object := range all {
		if value, ok := object.Value.(schemaext.SchemaRenamer); ok {
			all[i].Ref, all[i].Value = value.WithSchemaRenamed(object.Ref, read, scope)
			continue
		}
		all[i].Ref, _ = place(object.Ref)
	}
	if objects, err = schemaext.NewObjects(all...); err != nil {
		return schemaext.Objects{}, schemaext.Coverage{}, err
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
