package atlas

import (
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/catalog"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/schemaclean"
	"ptah.run/internal/schemamode"
)

// scopeAtlasSchemaCleanPlan restricts a cleanup plan to the objects selected by
// --include and --exclude, and returns the exclude selectors that name no
// object of the plan ([atlasfilter.UnmatchedResourceExcludes]). Every
// writer-owned top-level kind is offered to the shared Atlas matcher directly,
// so widening cleanup inventory cannot make full-mode selectors unusable.
// Foreign keys remain child resources and ride with their owning table. An
// implicit object rides with the relation that owns it: a sequence an identity
// or serial column created with its table, and the storage table of a
// ClickHouse materialized view with its view. A selector the operator wrote for
// the implicit object alone is refused, because the server drops it with its
// owner. A selector a project setting stands for, such as `objects = false`,
// leaves out the independent sequences and lets an owned one go with its table.
//
//nolint:gocyclo // Each operation kind needs its own scope check before destructive execution.
func scopeAtlasSchemaCleanPlan(
	plan schemaclean.Plan,
	scope atlasfilter.Scope,
	dialect string,
) (schemaclean.Plan, []string, error) {
	resources := make([]atlasfilter.Resource, 0, len(plan.Objects))
	objectIndexes := make([]int, 0, len(plan.Objects))
	for i, object := range plan.Objects {
		if object.Type == schemaclean.ObjectTypeForeignKey {
			continue
		}
		name := object.SelectorName
		if name == "" {
			name = object.Name
		}
		resources = append(resources, atlasfilter.Resource{
			Types:  atlasSchemaCleanResourceTypes(object.Type),
			Schema: object.Schema,
			Name:   name,
		})
		objectIndexes = append(objectIndexes, i)
	}
	unmatched, err := atlasfilter.UnmatchedResourceExcludes(resources, scope)
	if err != nil {
		return schemaclean.Plan{}, nil, fmt.Errorf("apply cleanup exclusions: %w", err)
	}
	resourceSelected, err := atlasfilter.ScopeResources(resources, scope)
	if err != nil {
		return schemaclean.Plan{}, nil, fmt.Errorf("apply cleanup selectors: %w", err)
	}
	excludeSelection, err := atlasfilter.ScopeResources(resources, atlasfilter.Scope{
		Exclude:       scope.ExcludeSources.Written(scope.Exclude),
		DefaultSchema: scope.DefaultSchema,
		Selections:    scope.Selections,
		NameFolding:   scope.NameFolding,
	})
	if err != nil {
		return schemaclean.Plan{}, nil, fmt.Errorf("apply cleanup exclusions: %w", err)
	}
	selectedByIndex := make(map[int]bool, len(objectIndexes))
	excludedByIndex := make(map[int]bool, len(objectIndexes))
	selectedTables := make(map[atlasSchemaCleanTableIdentity]bool)
	owners := make(map[atlasSchemaCleanTableIdentity]atlasSchemaCleanOwner)
	for i, objectIndex := range objectIndexes {
		selected := resourceSelected[i]
		selectedByIndex[objectIndex] = selected
		excludedByIndex[objectIndex] = !excludeSelection[i]
		object := plan.Objects[objectIndex]
		key := atlasSchemaCleanTableKey(object.Schema, object.Name, scope.DefaultSchema)
		if object.Type == schemaclean.ObjectTypeTable {
			selectedTables[key] = selected
		}
		if _, owns := atlasSchemaCleanOwnerNouns[object.Type]; owns && !object.Implicit {
			owners[key] = atlasSchemaCleanOwner{selected: selected, kind: object.Type}
		}
	}
	for i, object := range plan.Objects {
		if !object.Implicit {
			continue
		}
		parent := atlasSchemaCleanTableKey(object.Schema, object.Table, scope.DefaultSchema)
		owner := owners[parent]
		if scope.Positive() && selectedByIndex[i] && !owner.selected {
			return schemaclean.Plan{}, nil, fmt.Errorf(
				"owned %s %q cannot be selected independently; select its owning %s %q",
				atlasSchemaCleanOwnerNoun(object.Type),
				atlasSchemaCleanObjectName(object.Schema, object.Name),
				atlasSchemaCleanOwnerNoun(owner.kind),
				atlasSchemaCleanObjectName(parent.schema, parent.name),
			)
		}
		if excludedByIndex[i] && owner.selected {
			return schemaclean.Plan{}, nil, fmt.Errorf(
				"owned %s %q cannot be excluded while its owning %s %q is selected; exclude the %s instead",
				atlasSchemaCleanOwnerNoun(object.Type),
				atlasSchemaCleanObjectName(object.Schema, object.Name),
				atlasSchemaCleanOwnerNoun(owner.kind),
				atlasSchemaCleanObjectName(parent.schema, parent.name),
				atlasSchemaCleanOwnerNoun(owner.kind),
			)
		}
	}

	selected := make([]schemaclean.Object, 0, len(plan.Objects))
	for i, object := range plan.Objects {
		keep := selectedByIndex[i]
		if object.Type == schemaclean.ObjectTypeForeignKey {
			keep = selectedTables[atlasSchemaCleanTableKey(object.Schema, object.Table, scope.DefaultSchema)]
		}
		if object.Implicit {
			keep = owners[atlasSchemaCleanTableKey(object.Schema, object.Table, scope.DefaultSchema)].selected
		}
		if keep {
			selected = append(selected, object)
		}
	}
	return plan.WithObjects(selected, dialect), unmatched, nil
}

// atlasSchemaCleanedObjects is every object plan drops by its own name, as
// [schemamode.RefuseCleanup] takes them. An implicit object goes with its
// owner, which the plan lists, and a foreign key with its table.
func atlasSchemaCleanedObjects(plan schemaclean.Plan) []schemamode.CleanupObject {
	objects := make([]schemamode.CleanupObject, 0, len(plan.Objects))
	for _, object := range plan.Objects {
		if object.Implicit {
			continue
		}
		objects = append(objects, schemamode.CleanupObject{
			Types: atlasSchemaCleanResourceTypes(object.Type),
			Name:  atlasSchemaCleanObjectName(object.Schema, object.Name),
		})
	}
	return objects
}

// unmatchedCleanPolicy is what `schema clean` does with an exclude selector
// that names no object of its cleanup. A selector that names nothing keeps
// nothing, so a typo in it drops the object it was written to keep: the
// cleanup refuses it before anything is dropped, as `schema apply` does,
// unless the opt-out [atlasfilter.AllowUnmatchedExcludeEnvVar] asks for the
// warning `schema diff` writes.
type unmatchedCleanPolicy struct {
	allow bool
}

// resolveUnmatchedCleanPolicy reads the opt-out. A malformed value is an
// error, so a typo does not read as the refusal turned off.
func resolveUnmatchedCleanPolicy() (unmatchedCleanPolicy, error) {
	allow, err := atlasfilter.AllowUnmatchedExclude()
	return unmatchedCleanPolicy{allow: allow}, err
}

// check refuses, or warns about, the exclude selectors that do not keep what
// they name: unmatched, which name no object of the cleanup, and those that
// leave out a whole kind of which a relation plan drops holds an object. One
// that leaves out parts of a table, such as every index, is only warned about.
func (p unmatchedCleanPolicy) check(
	cmd *cobra.Command,
	opts atlasSchemaCleanOptions,
	conn *dbschema.DatabaseConnection,
	plan schemaclean.Plan,
	unmatched []string,
) error {
	if err := p.handle(cmd.ErrOrStderr(), unmatched, opts.excludeSources); err != nil || len(opts.exclude) == 0 {
		return err
	}
	current := atlasSchemaCleanCurrentSchema(conn.Info())
	var relations []atlasfilter.Resource
	var schemas []string
	for _, object := range plan.Objects {
		if slices.Contains(atlasSchemaCleanRelationTypes, object.Type) {
			schema := atlasSchemaCleanObjectSchema(object, current)
			relations = append(relations, atlasfilter.Resource{Types: []string{object.Type}, Schema: schema, Name: object.Name})
			schemas = append(schemas, schema)
		}
	}
	err := atlasfilter.RefuseDroppedChildren(opts.scope(conn), relations, func() (*catalog.Database, error) {
		slices.Sort(schemas)
		live, err := dbschema.ReadSchemaWithSchemasContext(cmd.Context(), conn, slices.Compact(schemas))
		if err != nil {
			return nil, fmt.Errorf("read what the dropped tables hold: %w", err)
		}
		return live, nil
	})
	dropped, refused := errors.AsType[*atlasfilter.DroppedChildError](err)
	switch {
	case refused && !p.allow:
		return fmt.Errorf("%w; exclude the relation to keep it and what it holds, or set %s=1 to drop both",
			dropped, atlasfilter.AllowUnmatchedExcludeEnvVar)
	case refused:
		if _, err := fmt.Fprintf(cmd.ErrOrStderr(), "Warning: %s.\n", dropped.Error()); err != nil {
			return err
		}
	case err != nil:
		return err
	}
	return warnTablePartExcludes(cmd.ErrOrStderr(), opts.scope(conn), relations)
}

// warnTablePartExcludes says on diagnostics that the parts of a table scope
// leaves out go with the tables among relations, which the run drops.
func warnTablePartExcludes(diagnostics io.Writer, scope atlasfilter.Scope, relations []atlasfilter.Resource) error {
	excluded, err := atlasfilter.TablePartExcludes(scope)
	if err != nil || excluded == "" || !slices.ContainsFunc(relations, func(relation atlasfilter.Resource) bool {
		return !slices.Equal(relation.Types, []string{schemaclean.ObjectTypeView})
	}) {
		return err
	}
	_, err = fmt.Fprintf(diagnostics, "Warning: %s.\n", excluded)
	return err
}

// atlasSchemaCleanRelationTypes are the kinds of cleanup object that hold
// objects of their own, which the server drops with them.
var atlasSchemaCleanRelationTypes = []string{
	schemaclean.ObjectTypeTable,
	schemaclean.ObjectTypeForeignTable,
	schemaclean.ObjectTypeView,
	schemaclean.ObjectTypeMaterializedView,
}

// handle refuses unmatched, the selectors as written, naming where the run
// read each, or warns about them on diagnostics under the opt-out.
func (p unmatchedCleanPolicy) handle(diagnostics io.Writer, unmatched []string, sources atlasfilter.ExcludeSources) error {
	unmatched = sources.Written(unmatched)
	if len(unmatched) == 0 {
		return nil
	}
	err := &atlasfilter.UnmatchedExcludeError{Selectors: unmatched, Sources: sources, Among: "object the cleanup plan drops by name"}
	if !p.allow {
		return atlasschema.UnmatchedExcludeRefusal("schema clean", err)
	}
	_, werr := fmt.Fprintf(diagnostics, "Warning: %s.\n", err.Error())
	return werr
}

// atlasSchemaCleanOwner is a relation that can own an implicit object of a
// cleanup plan: whether the selection keeps it, and its kind.
type atlasSchemaCleanOwner struct {
	selected bool
	kind     string
}

// atlasSchemaCleanOwnerNouns name the kinds of relation that own an implicit
// object, and the kinds of implicit object, as a refusal spells them.
var atlasSchemaCleanOwnerNouns = map[string]string{
	schemaclean.ObjectTypeTable:            "table",
	schemaclean.ObjectTypeMaterializedView: "materialized view",
}

// atlasSchemaCleanOwnerNoun spells kind in a refusal: an owner's kind or an
// implicit object's, which is a table or a sequence.
func atlasSchemaCleanOwnerNoun(kind string) string {
	if noun, found := atlasSchemaCleanOwnerNouns[kind]; found {
		return noun
	}
	return kind
}

type atlasSchemaCleanTableIdentity struct {
	schema string
	name   string
}

func atlasSchemaCleanTableKey(schema, name, defaultSchema string) atlasSchemaCleanTableIdentity {
	// A schema keeps its bytes, the default one included: " a" and "a" are
	// two schemas.
	if strings.TrimSpace(schema) == "" {
		schema = defaultSchema
	}
	return atlasSchemaCleanTableIdentity{schema: schema, name: name}
}

func atlasSchemaCleanObjectName(schema, name string) string {
	if schema == "" {
		return name
	}
	return schema + "." + name
}

func atlasSchemaCleanResourceTypes(objectType string) []string {
	switch objectType {
	case schemaclean.ObjectTypeForeignTable:
		return []string{schemaclean.ObjectTypeTable, schemaclean.ObjectTypeForeignTable}
	case schemaclean.ObjectTypeProcedure:
		return []string{schemaclean.ObjectTypeFunction, schemaclean.ObjectTypeProcedure}
	case schemaclean.ObjectTypeAggregate:
		return []string{schemaclean.ObjectTypeFunction, schemaclean.ObjectTypeAggregate}
	case schemaclean.ObjectTypeComposite:
		return []string{"composite_type", schemaclean.ObjectTypeComposite}
	default:
		return []string{objectType}
	}
}
