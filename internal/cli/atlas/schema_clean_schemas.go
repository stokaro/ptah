package atlas

import (
	"context"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/dbschema"
	"ptah.run/internal/schemaclean"
	"ptah.run/internal/schemascope"
)

// atlasSchemaCleanList is the `schemas` list of the selected env. A cleanup
// drops nothing outside it, as every other schema verb of this surface reads
// nothing outside it (stokaro/ptah#8403). The pinned community binary does not
// apply the list to `schema clean`, so this is stricter than it, as with
// `exclude`.
type atlasSchemaCleanList struct {
	// names are the listed schemas, read through the --schema grammar.
	names []string
	// origin and env name the project file and env that set the list.
	origin, env string
}

func (l atlasSchemaCleanList) empty() bool { return len(l.names) == 0 }

// refuseSchema refuses a run whose connection cleans a schema the list leaves
// out, and warns on diagnostics when the list also names schemas this run does
// not clean. A URL naming no database selects a whole server instead, which
// [atlasSchemaCleanList.limit] narrows to the listed databases.
func (l atlasSchemaCleanList) refuseSchema(
	ctx context.Context,
	diagnostics io.Writer,
	conn *dbschema.DatabaseConnection,
) error {
	if l.empty() || schemaclean.IsServer(conn) {
		return nil
	}
	current := atlasSchemaCleanCurrentSchema(conn.Info())
	if current == "" {
		// The plan's objects are checked instead, by [atlasSchemaCleanList.limit].
		return nil
	}
	listed, err := l.listed(ctx, conn, []string{current})
	if err != nil {
		return err
	}
	if !listed[current] {
		return fmt.Errorf("%s: env %q: schemas lists %s, but schema clean of this URL drops the objects of schema %q, "+
			"which the list leaves out, so nothing was dropped. %s",
			l.origin, l.env, quotedNames(l.names), current, l.remedy(conn.Info(), current))
	}
	others := slices.DeleteFunc(slices.Sorted(maps.Keys(listed)), func(name string) bool { return name == current })
	if len(others) == 0 {
		return nil
	}
	_, err = fmt.Fprintf(diagnostics,
		"Warning: schema clean drops only the objects of schema %q, the one this URL selects; "+
			"%s: env %q also lists %s, which is left unchanged.\n",
		current, l.origin, l.env, quotedNames(others))
	return err
}

// remedy tells the operator how to name a schema the cleanup can drop.
func (l atlasSchemaCleanList) remedy(info catalog.ServerInfo, current string) string {
	described, _ := platform.Lookup(info.Dialect)
	switch described.Schemas.Selection {
	case descriptor.SchemaSelectionSearchPath:
		return fmt.Sprintf("Name a listed schema in the URL with search_path=%s, or add %q to the list", l.names[0], current)
	case descriptor.SchemaSelectionDatabase:
		return fmt.Sprintf("Name a listed database in the URL, or add %q to the list", current)
	case descriptor.SchemaSelectionSingle:
		return fmt.Sprintf("Add %q to the list to clean it", current)
	default:
		return fmt.Sprintf("Name a listed schema in the URL, or add %q to the list", current)
	}
}

// limit keeps plan inside the list. A cleanup of a whole server drops the
// listed databases alone, and a foreign key that a database outside the list
// keeps into a listed one is refused, because dropping it changes that
// database and dropping the listed one fails while it stands. Any other
// cleanup that would drop an object outside the list is refused.
func (l atlasSchemaCleanList) limit(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	plan schemaclean.Plan,
) (schemaclean.Plan, error) {
	if l.empty() {
		return plan, nil
	}
	current := atlasSchemaCleanCurrentSchema(conn.Info())
	held := []string{current}
	if schemaclean.IsServer(conn) {
		held = nil
		for _, object := range plan.Objects {
			if object.Type == schemaclean.ObjectTypeSchema {
				held = append(held, object.Name)
			}
		}
	}
	listed, err := l.listed(ctx, conn, held)
	if err != nil {
		return schemaclean.Plan{}, err
	}
	var kept []schemaclean.Object
	var outside, crossing []string
	for _, object := range plan.Objects {
		schema := atlasSchemaCleanObjectSchema(object, current)
		if listed[schema] {
			kept = append(kept, object)
			continue
		}
		outside = append(outside, fmt.Sprintf("%s %q", object.Type, atlasSchemaCleanObjectName(schema, object.Name)))
		if object.Type == schemaclean.ObjectTypeForeignKey && listed[object.ReferencedSchema] {
			crossing = append(crossing, fmt.Sprintf("%q of table %q references database %q",
				object.Name, atlasSchemaCleanObjectName(schema, object.Table), object.ReferencedSchema))
		}
	}
	if !schemaclean.IsServer(conn) {
		if len(outside) == 0 {
			return plan, nil
		}
		return schemaclean.Plan{}, fmt.Errorf("%s: env %q: schema clean would drop objects outside schemas %s, "+
			"so nothing was dropped: %s", l.origin, l.env, quotedNames(l.names), strings.Join(outside, ", "))
	}
	if len(crossing) > 0 {
		return schemaclean.Plan{}, fmt.Errorf("%s: env %q: a database outside schemas %s holds a foreign key into "+
			"a listed one, so nothing was dropped: %s. Drop the key, or add its database to the list",
			l.origin, l.env, quotedNames(l.names), strings.Join(crossing, "; "))
	}
	return plan.WithObjects(kept, conn.Info().Dialect), nil
}

// listed returns the listed names spelled as the server holds the schemas of
// held, under the target's rules for comparing names.
func (l atlasSchemaCleanList) listed(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	held []string,
) (map[string]bool, error) {
	spelled, err := schemascope.Target{Info: conn.Info(), Names: conn}.SpellAsHeld(ctx, l.names, held)
	if err != nil {
		return nil, fmt.Errorf("%s: env %q: compare schemas: %w", l.origin, l.env, err)
	}
	listed := make(map[string]bool, len(spelled))
	for _, name := range spelled {
		listed[name] = true
	}
	return listed, nil
}

// atlasSchemaCleanCurrentSchema is the schema a cleanup of one schema or
// database drops: the connection's, or the engine's default when the server
// reports none.
func atlasSchemaCleanCurrentSchema(info catalog.ServerInfo) string {
	if strings.TrimSpace(info.Schema) != "" {
		return info.Schema
	}
	described, _ := platform.Lookup(info.Dialect)
	return described.DefaultSchema
}

// atlasSchemaCleanObjectSchema is the schema object is dropped from. A
// database a whole-server cleanup drops is its own, and an object that names
// none is in current.
func atlasSchemaCleanObjectSchema(object schemaclean.Object, current string) string {
	if object.Type == schemaclean.ObjectTypeSchema {
		return object.Name
	}
	if strings.TrimSpace(object.Schema) == "" {
		return current
	}
	return object.Schema
}

// quotedNames joins names for a diagnostic, each quoted.
func quotedNames(names []string) string {
	quoted := make([]string, len(names))
	for i, name := range names {
		quoted[i] = fmt.Sprintf("%q", name)
	}
	return strings.Join(quoted, ", ")
}
