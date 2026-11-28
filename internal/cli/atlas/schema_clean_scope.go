package atlas

import (
	"fmt"
	"io"
	"strings"

	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/schemaclean"
)

// scopeAtlasSchemaCleanPlan restricts a cleanup plan to the objects selected by
// --include and --exclude, and returns the exclude selectors that name no
// object of the plan ([atlasfilter.UnmatchedResourceExcludes]). Every
// writer-owned top-level kind is offered to the shared Atlas matcher directly,
// so widening cleanup inventory cannot make full-mode selectors unusable.
// Foreign keys remain child resources and ride with their owning table.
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
		Exclude:       scope.Exclude,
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
	for i, objectIndex := range objectIndexes {
		selected := resourceSelected[i]
		selectedByIndex[objectIndex] = selected
		excludedByIndex[objectIndex] = !excludeSelection[i]
		object := plan.Objects[objectIndex]
		if object.Type == schemaclean.ObjectTypeTable {
			selectedTables[atlasSchemaCleanTableKey(object.Schema, object.Name, scope.DefaultSchema)] = selected
		}
	}
	for i, object := range plan.Objects {
		if object.Type != schemaclean.ObjectTypeSequence || !object.Implicit {
			continue
		}
		parent := atlasSchemaCleanTableKey(object.Schema, object.Table, scope.DefaultSchema)
		parentSelected := selectedTables[parent]
		if scope.Positive() && selectedByIndex[i] && !parentSelected {
			return schemaclean.Plan{}, nil, fmt.Errorf(
				"owned sequence %q cannot be selected independently; select its owning table %q",
				atlasSchemaCleanObjectName(object.Schema, object.Name),
				atlasSchemaCleanObjectName(parent.schema, parent.name),
			)
		}
		if excludedByIndex[i] && parentSelected {
			return schemaclean.Plan{}, nil, fmt.Errorf(
				"owned sequence %q cannot be excluded while its owning table %q is selected; exclude the table instead",
				atlasSchemaCleanObjectName(object.Schema, object.Name),
				atlasSchemaCleanObjectName(parent.schema, parent.name),
			)
		}
	}

	selected := make([]schemaclean.Object, 0, len(plan.Objects))
	for i, object := range plan.Objects {
		keep := selectedByIndex[i]
		if object.Type == schemaclean.ObjectTypeForeignKey {
			keep = selectedTables[atlasSchemaCleanTableKey(object.Schema, object.Table, scope.DefaultSchema)]
		}
		if object.Type == schemaclean.ObjectTypeSequence && object.Implicit {
			parentSelected := selectedTables[atlasSchemaCleanTableKey(object.Schema, object.Table, scope.DefaultSchema)]
			if scope.Positive() {
				keep = keep || parentSelected
			} else {
				keep = keep && parentSelected
			}
		}
		if keep {
			selected = append(selected, object)
		}
	}
	return plan.WithObjects(selected, dialect), unmatched, nil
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

// handle refuses unmatched, the selectors as written, naming where the run
// read each, or warns about them on diagnostics under the opt-out.
func (p unmatchedCleanPolicy) handle(diagnostics io.Writer, unmatched []string, sources atlasfilter.ExcludeSources) error {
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
