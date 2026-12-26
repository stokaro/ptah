package atlasmigrate

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/schemascope"
)

// sharedSchema is the one schema `migrate diff` covers when the dev URL limits
// the run to it, on an engine where a schema is a database or a file. There the
// connection names it after the dev database, and the desired state may name it
// otherwise: the HCL block `schema "app"` and the database dev are one schema.
//
// Neither side of the comparison writes a name on its objects, so that a file
// runs in any database. A selector may name them by either name, and it has to
// find the same objects on both sides: found on one alone, an excluded table
// reads as one to create, or as one to drop with its rows.
//
// The zero value is a run without such a schema, and leaves every selection to
// the naming it is given.
type sharedSchema struct {
	// connection is the name the dev database gives the schema, and the name
	// both sides are read under.
	connection string
	// desired is the name the desired state gives it, and equals connection
	// where the state gives it none of its own.
	desired string
	// declared reports whether the desired state declares the schema itself, as
	// an HCL schema block does, so that a selector can name the schema.
	declared bool
}

// withoutDevSchema is state without the name of the schema the dev URL limits
// the run to, scope, so that the file runs in the schema of the connection
// that applies it. A source that names no schema gives such a file already.
// An HCL document, which has to name one, and SQL that names it give the same.
//
// A dev URL that names no schema leaves every name as it is. On PostgreSQL the
// one schema of the document has the name of scope, or the load refused it. On
// an engine whose schema is a database, or a file, it may have another; see
// [sharedSchemaOf].
func withoutDevSchema(state atlassource.State, scope, dialect string) (atlassource.State, sharedSchema, error) {
	if scope == "" || state.Schema == nil {
		return state, sharedSchema{}, nil
	}
	names := []string{scope}
	var shared sharedSchema
	if readNamesTheDevDatabase(dialect) {
		shared = sharedSchemaOf(state, scope)
		names = shared.names()
	}
	for _, name := range names {
		bare, err := schemaprep.WithoutSchema(state.Schema, name, dialect)
		if err != nil {
			return atlassource.State{}, sharedSchema{}, fmt.Errorf("load --to schema: %w", err)
		}
		state.Schema = bare
	}
	if state.DefaultSchema == "" || shared.connection != "" {
		state.DefaultSchema = scope
	}
	return state, shared, nil
}

// sharedSchemaOf is the schema that the connection calls connection and state
// may call otherwise. The state's name for it is:
//
//   - for a state read from a database, the name of that database;
//   - for a declaration, the name of the one schema it declares, when every
//     object it holds is in that schema and no reference leaves it. An object
//     without a schema is in the dev database, so beside one the declared name
//     means a second schema: SQL that creates audit.log and orders writes both
//     names as they are.
func sharedSchemaOf(state atlassource.State, connection string) sharedSchema {
	shared := sharedSchema{connection: connection, desired: connection}
	declared := state.Schema.Schemas
	switch {
	case state.DefaultSchema != "":
		shared.desired = state.DefaultSchema
	case len(declared) == 1 && holdsEverything(state.Schema, declared[0].Name):
		shared.desired = declared[0].Name
	}
	shared.declared = slices.ContainsFunc(declared, func(schema schemamodel.Schema) bool { return shared.is(schema.Name) })
	return shared
}

// holdsEverything reports whether no object of database is outside schema, and
// no reference names another one.
func holdsEverything(database *schemamodel.Database, schema string) bool {
	named := schemaprep.NamedSchemas(database)
	delete(named, schema)
	return len(named) == 0
}

// names are the names of the schema, the connection's first and each once. The
// zero value has none.
func (s sharedSchema) names() []string {
	return schemascope.UniqueNames([]string{s.connection, s.desired})
}

// is reports whether name is a name of the schema.
func (s sharedSchema) is(name string) bool {
	return slices.Contains(s.names(), name)
}

// requested is schemas, the names --schema selects, with the shared schema
// named as both sides are read.
func (s sharedSchema) requested(schemas []string) []string {
	requested := slices.Clone(schemas)
	for i, name := range requested {
		if name == s.desired {
			requested[i] = s.connection
		}
	}
	return schemascope.UniqueNames(requested)
}

// namings are the namings to select under in turn: naming once with each name
// of the schema as the owner of the objects written without one, or naming
// alone for a run without a shared schema.
func (s sharedSchema) namings(naming atlasfilter.Naming) []atlasfilter.Naming {
	if s.connection == "" {
		return []atlasfilter.Naming{naming}
	}
	namings := make([]atlasfilter.Naming, 0, 2)
	for _, name := range s.names() {
		naming.DefaultSchema = name
		namings = append(namings, naming)
	}
	return namings
}

// excludeDesired is db without what exclusion names under a name of the schema.
func (s sharedSchema) excludeDesired(
	exclusion atlasfilter.Exclusion,
	db *schemamodel.Database,
	naming atlasfilter.Naming,
) (*schemamodel.Database, error) {
	if !exclusion.Excludes() {
		return db, nil
	}
	for _, naming := range s.namings(naming) {
		filtered, _, err := exclusion.Desired(s.desiredNamed(db, naming), naming)
		if err != nil {
			return nil, err
		}
		db = s.desiredRestored(filtered, db, naming)
	}
	return db, nil
}

// excludeObserved is [sharedSchema.excludeDesired] for the replayed directory.
func (s sharedSchema) excludeObserved(
	exclusion atlasfilter.Exclusion,
	db *catalog.Database,
	naming atlasfilter.Naming,
) (*catalog.Database, error) {
	if !exclusion.Excludes() {
		return db, nil
	}
	for _, naming := range s.namings(naming) {
		filtered, _, err := exclusion.Observed(s.observedNamed(db, naming), naming)
		if err != nil {
			return nil, err
		}
		db = s.observedRestored(filtered, db, naming)
	}
	return db, nil
}

// include keeps on both sides what inclusion selects under a name of the
// schema: the first one that selects anything, since a second selection of what
// the first one kept would be the objects both of them name.
func (s sharedSchema) include(
	ctx context.Context,
	inclusion atlasschema.Inclusion,
	target schemascope.Target,
	naming atlasfilter.Naming,
	observed *catalog.Database,
	desired *schemamodel.Database,
) (*catalog.Database, *schemamodel.Database, error) {
	if !inclusion.Includes() {
		return observed, desired, nil
	}
	var nothing error
	for _, naming := range s.namings(naming) {
		keptObserved, keptDesired, err := inclusion.Apply(ctx, target, naming, s.observedNamed(observed, naming), s.desiredNamed(desired, naming))
		if _, empty := errors.AsType[*atlasfilter.EmptySelectionError](err); empty {
			nothing = err
			continue
		}
		if err != nil {
			return nil, nil, err
		}
		return s.observedRestored(keptObserved, observed, naming), s.desiredRestored(keptDesired, desired, naming), nil
	}
	return nil, nil, nothing
}

// desiredNamed is db declaring the schema under the name naming gives it, where
// the desired state declares it. A selector that names the schema then finds it
// on both sides; found in the desired state alone, it leaves the objects of the
// directory to be dropped.
func (s sharedSchema) desiredNamed(db *schemamodel.Database, naming atlasfilter.Naming) *schemamodel.Database {
	if !s.declared || db == nil {
		return db
	}
	named := *db
	named.Schemas = slices.Clone(db.Schemas)
	for i := range named.Schemas {
		named.Schemas[i].Name = s.named(named.Schemas[i].Name, naming)
	}
	return &named
}

// observedNamed is [sharedSchema.desiredNamed] for the replayed directory. The
// read of one MySQL or SQLite schema does not report the schema itself, so it is
// added.
func (s sharedSchema) observedNamed(db *catalog.Database, naming atlasfilter.Naming) *catalog.Database {
	if !s.declared || db == nil {
		return db
	}
	named := *db
	named.Schemas = []catalog.Schema{{Name: naming.DefaultSchema}}
	for _, schema := range db.Schemas {
		if !s.is(schema.Name) {
			named.Schemas = append(named.Schemas, schema)
		}
	}
	return &named
}

// named is the name a declared schema is selected by under naming.
func (s sharedSchema) named(schema string, naming atlasfilter.Naming) string {
	if s.is(schema) {
		return naming.DefaultSchema
	}
	return schema
}

// desiredRestored is filtered with the schemas as before declares them, except
// the ones the selection left out.
func (s sharedSchema) desiredRestored(filtered, before *schemamodel.Database, naming atlasfilter.Naming) *schemamodel.Database {
	if !s.declared || filtered == nil {
		return filtered
	}
	restored := *filtered
	restored.Schemas = slices.DeleteFunc(slices.Clone(before.Schemas), func(schema schemamodel.Schema) bool {
		return !slices.ContainsFunc(filtered.Schemas, func(kept schemamodel.Schema) bool {
			return kept.Name == s.named(schema.Name, naming)
		})
	})
	return &restored
}

// observedRestored is [sharedSchema.desiredRestored] for the replayed
// directory.
func (s sharedSchema) observedRestored(filtered, before *catalog.Database, naming atlasfilter.Naming) *catalog.Database {
	if !s.declared || filtered == nil {
		return filtered
	}
	restored := *filtered
	restored.Schemas = slices.DeleteFunc(slices.Clone(before.Schemas), func(schema catalog.Schema) bool {
		return !slices.ContainsFunc(filtered.Schemas, func(kept catalog.Schema) bool {
			return kept.Name == s.named(schema.Name, naming)
		})
	})
	return &restored
}
