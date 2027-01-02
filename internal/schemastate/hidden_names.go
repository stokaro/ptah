package schemastate

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/schemascope"
	"ptah.run/internal/schemaselection"
	"ptah.run/internal/searchednames"
)

// NamesSearchedBy reads what the session of conn finds along its search path,
// and returns nil where [SearchedPath] says of none.
func NamesSearchedBy(ctx context.Context, conn *dbschema.DatabaseConnection) (*searchednames.Names, error) {
	searched, err := SearchedPath(ctx, conn)
	if err != nil || len(searched) == 0 {
		return nil, err
	}
	return searchednames.On(ctx, conn, searched)
}

// SearchedPath reads the search path of the session of conn. It is empty on an
// engine that searches none, and on a server that did not say what it searches
// when the connection was opened.
func SearchedPath(ctx context.Context, conn *dbschema.DatabaseConnection) ([]string, error) {
	info := conn.Info()
	if !schemaselection.SelectsThroughSearchPath(info.Dialect) || len(info.IdentifierSemantics.SearchPath) == 0 {
		return nil, nil
	}
	return searchednames.PathOf(ctx, conn)
}

// namesUsed reads what the session of conn finds along its search path, and
// what the definitions of the schemas the run names use of it. read.namesThere
// has the latter too then. A run that names no schemas is compared by none.
func (o ResolveOptions) namesUsed(ctx context.Context, conn *dbschema.DatabaseConnection, read *sourceRead) (*searchednames.Names, error) {
	schemas := schemascope.UniqueNames(slices.Concat(o.Schemas, o.RequestedSchemas))
	if len(schemas) == 0 {
		return nil, nil
	}
	names, err := NamesSearchedBy(ctx, conn)
	if err != nil || !names.Hiding() && !read.namesThere.Hiding() {
		return names, err
	}
	uses, err := searchednames.UsesIn(ctx, conn, schemas)
	if err != nil {
		return nil, err
	}
	scope := atlasfilter.Scope{
		Schemas:               schemas,
		Include:               o.Include,
		Exclude:               o.Exclude,
		DefaultSchema:         read.info.Schema,
		RealmRelativePatterns: read.realmScoped(),
		Dialect:               read.info.Dialect,
		NameFolding:           read.info.NameFolding,
		Selections:            o.Runtime.Selections(),
	}
	defines := definitionsKept(read, scope)
	planned := searchednames.Selection{
		Defines: defines,
		Creates: func(object searchednames.Object) bool {
			return creates(scope, object) || comesWithATable(scope, object, uses, defines)
		},
	}
	if read.namesThere != nil {
		read.namesThere = read.namesThere.Using(uses, planned)
	}
	if names != nil {
		names = names.Using(uses, planned)
	}
	return names, nil
}

// definitionsKept reports whether the selection scope keeps a definition of read.
// One that a pattern leaves out changes nothing on the target, and neither does a
// part that read does not describe, such as the index a server makes on a
// partition. Where the patterns cannot be applied, the comparison reports that,
// and each part is kept here.
func definitionsKept(read *sourceRead, scope atlasfilter.Scope) func(searchednames.Definition) bool {
	left := sync.OnceValue(func() *catalog.Database {
		excluded, _, err := atlasfilter.ExcludeDatabaseScopeReport(read.schema, scope)
		if err != nil {
			return read.schema
		}
		return excluded
	})
	return func(by searchednames.Definition) bool {
		return keeps(scope, by.Type, by.Schema, by.Name) && (by.Part == "" || holdsPart(left(), read.info.Schema, by))
	}
}

// createdTypes are the types of the objects that a plan creates where the target
// lacks them.
var createdTypes = []string{
	"table", "view", "materialized_view", "sequence", "enum", "domain", "composite_type", "range", "function", "procedure", "aggregate",
}

// creates reports whether a plan for scope creates object where the target lacks
// it. What belongs to an extension comes with it, and a selection of other
// objects leaves the extension in the plan.
func creates(scope atlasfilter.Scope, object searchednames.Object) bool {
	if object.Extension != "" {
		scope.Schemas, scope.Include = nil, nil
		return keeps(scope, "extension", "", object.Extension)
	}
	return slices.Contains(createdTypes, object.Type) && keeps(scope, object.Type, object.Schema, object.Name)
}

// comesWithATable reports whether object is an enum of a column of a table the
// run keeps. The plan creates it with the table where the selection names the
// table alone. One that only a view or a function uses is not created then.
func comesWithATable(
	scope atlasfilter.Scope, object searchednames.Object, uses []searchednames.Use, defines func(searchednames.Definition) bool,
) bool {
	scope.Include = nil
	return object.Type == "enum" && keeps(scope, object.Type, object.Schema, object.Name) &&
		slices.ContainsFunc(uses, func(use searchednames.Use) bool {
			return use.By.Type == "table" && use.By.Part == "column" && use.Object.Type == "enum" &&
				use.Object.Schema == object.Schema && use.Object.Name == object.Name && defines(use.By)
		})
}

// keeps reports whether the selection scope keeps an object. A selector reads a
// procedure as a function.
func keeps(scope atlasfilter.Scope, kind, schema, name string) bool {
	kinds := []string{kind}
	if kind == "procedure" {
		kinds = append(kinds, "function")
	}
	kept, err := atlasfilter.ScopeResources([]atlasfilter.Resource{{Types: kinds, Schema: schema, Name: name}}, scope)
	return err == nil && kept[0]
}

// holdsPart reports whether database holds part, an index, a constraint, a
// trigger, a policy or a column. The index of a constraint is held as the
// constraint. defaultSchema is the schema of a table it holds without one.
func holdsPart(database *catalog.Database, defaultSchema string, part searchednames.Definition) bool {
	is := func(schema, table, name string) bool {
		return cmp.Or(schema, defaultSchema) == part.Schema && table == part.Name && name == part.PartName
	}
	if part.Part == "column" {
		return slices.ContainsFunc(database.Tables, func(held catalog.Table) bool {
			return slices.ContainsFunc(held.Columns, func(column catalog.Column) bool { return is(held.Schema, held.Name, column.Name) })
		})
	}
	if part.Part == "trigger" {
		return slices.ContainsFunc(database.Triggers, func(held catalog.Trigger) bool { return is(held.Schema, held.Table, held.Name) })
	}
	features, err := database.FeatureObjects.All()
	policy := part.Part == "policy"
	inFeatures := err == nil && slices.ContainsFunc(features, func(held schemaext.Object) bool {
		schema := held.Ref.Schema.Source
		if held.Ref.Schema.Defaulted {
			schema = ""
		}
		return !held.Ref.Parent.Empty() && strings.HasSuffix(string(held.Ref.Kind), "/policy") == policy &&
			is(schema, held.Ref.Parent.Source, held.Ref.Name.Source)
	})
	if inFeatures || policy {
		return inFeatures
	}
	return slices.ContainsFunc(database.Indexes, func(held catalog.Index) bool { return is(held.Schema, held.TableName, held.Name) }) ||
		slices.ContainsFunc(database.Constraints, func(held catalog.Constraint) bool { return is(held.Schema, held.TableName, held.Name) })
}

// RefuseHiddenNames refuses a comparison of two databases where the text of a
// definition means one object in the source and another one in the target.
// source is what the desired state found along the search path both were read
// with, and target is what the database its definitions run on finds there. The
// text names no schema then: nextval('sq'), printed for public.sq, draws from
// a.sq where the target has one before it on the path. Nil on either side, which
// is a source read as its own session prints it, refuses nothing.
func RefuseHiddenNames(source, target *searchednames.Names) error {
	if source == nil || target == nil {
		return nil
	}
	conflict, found := source.Conflict(target)
	if !found {
		return nil
	}
	return fmt.Errorf("with search_path %s, the %s uses the %s in the source and would use the %s in the target; "+
		"give the URL of the target a search_path of one schema, or leave the %s out of the run",
		strconv.Quote(strings.Join(target.Path(), ",")), conflict.By, conflict.Source, conflict.Target, conflict.By)
}
