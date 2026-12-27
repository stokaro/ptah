package postgres

import (
	"fmt"
	"regexp"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/deporder"
	"ptah.run/internal/routineargs"
)

// refuseUnrestorableParts refuses a rebuild that could not put back a part of a
// view the plan does not remove, before the plan writes a statement.
//
// The schema does not declare the part, so only a selector, the skip policy or
// this reading knows of it. Left out, it would be deleted without a word.
// Written back, the server would refuse it in the middle of the plan: an index
// or a rule on a column the new definition does not have, a rule that writes to
// a table the plan drops, a default that is no value of the column's new type.
func refuseUnrestorableParts(diff *difftypes.SchemaDiff, rebuild viewRebuild, semantics identifier.Semantics) error {
	for _, object := range rebuild.recreate {
		at := slices.IndexFunc(diff.CurrentViewParts, func(parts catalog.ViewParts) bool {
			return parts.Materialized == object.Materialized && sameObject(parts.QualifiedName(), object.Name, semantics)
		})
		if at < 0 {
			continue
		}
		check := partCheck{diff: diff, rebuild: rebuild, object: object, semantics: semantics, present: createdViewColumns(diff, object, semantics)}
		for _, part := range diff.CurrentViewParts[at].Attached {
			if err := check.attachment(part); err != nil {
				return err
			}
		}
		for _, column := range diff.CurrentViewParts[at].Columns {
			if err := check.columnDefault(column); err != nil {
				return err
			}
		}
	}
	return nil
}

// partCheck answers whether the parts of one view the plan creates again can
// be put back on it.
type partCheck struct {
	diff      *difftypes.SchemaDiff
	rebuild   viewRebuild
	object    deporder.ViewLike
	semantics identifier.Semantics
	present   func(string) columnState
}

func (c partCheck) attachment(part catalog.ViewAttachment) error {
	if attachmentPlanned(c.diff, c.object.Name, part, c.semantics) {
		return nil
	}
	kind := strings.ToLower(string(part.Kind))
	if strings.TrimSpace(part.Statement) == "" {
		return c.refuse(fmt.Sprintf("but no definition was read for %s %s, which the plan is to keep", kind, part.Name))
	}
	if column := missingColumn(part, c.present); column != "" {
		return c.refuse(fmt.Sprintf("without column %s, and %s %s, which the plan is to keep, names that column. Keep the column, or drop the %s first",
			column, kind, part.Name, kind))
	}
	if removed := c.removed(part.Reads); removed != "" {
		return c.refuse(fmt.Sprintf("and removes %s, which %s %s on the view names. Keep what the %s names, or drop the %s first",
			removed, kind, part.Name, kind, kind))
	}
	return nil
}

func (c partCheck) columnDefault(column catalog.ViewColumn) error {
	if column.Default == "" || c.present(column.Name) == columnAbsent {
		return nil
	}
	if removed := c.removed(column.DefaultReads); removed != "" {
		return c.refuse(fmt.Sprintf("and removes %s, which the default %s of its column %s names. Keep what the default names, or drop the default first",
			removed, column.Default, column.Name))
	}
	updated, changes := c.rebuild.changedColumnType(c.diff, c.object, column.Name, c.semantics, len(c.rebuild.recreate))
	if changes && !assignable(defaultType(column), updated) {
		return c.refuse(fmt.Sprintf("with column %s of type %s, and the default %s of the column is no value of that type. "+
			"Drop the default first, and set the new one after the change", column.Name, updated, column.Default))
	}
	return nil
}

func (c partCheck) refuse(reason string) error {
	kind := "view"
	if c.object.Materialized {
		kind = "materialized view"
	}
	return fmt.Errorf("%w: the plan drops %s %s and creates it again %s", ptaherr.ErrUnsupportedFeature, kind, c.object.Name, reason)
}

// removed names the first of reads the plan takes away, empty where it takes
// none.
func (c partCheck) removed(reads []catalog.ViewPartRead) string {
	for _, read := range reads {
		if c.removes(read) {
			switch {
			case read.Routine:
				return fmt.Sprintf("routine %s(%s)", read.QualifiedName(), read.Arguments)
			case read.Column != "" && !c.removesRelation(read):
				return fmt.Sprintf("column %s of %s", read.Column, read.QualifiedName())
			}
			return read.QualifiedName()
		}
	}
	return ""
}

func (c partCheck) removes(read catalog.ViewPartRead) bool {
	if read.Routine {
		return slices.ContainsFunc(slices.Concat(c.diff.FunctionsRemoved, c.diff.ProceduresRemoved), func(removed difftypes.RoutineChange) bool {
			return sameObject(removed.Name, read.QualifiedName(), c.semantics) &&
				(removed.Signature == nil || routineargs.InputTypes(*removed.Signature) == routineargs.InputTypes(read.Arguments))
		})
	}
	return c.removesRelation(read) || read.Column != "" && c.removesColumn(read)
}

func (c partCheck) removesRelation(read catalog.ViewPartRead) bool {
	return slices.ContainsFunc(slices.Concat(c.diff.TablesRemoved.Names(), c.diff.ViewsRemoved.Names(),
		c.diff.MaterializedViewsRemoved.Names(), c.diff.SequencesRemoved.Names()), func(removed string) bool {
		return sameObject(removed, read.QualifiedName(), c.semantics)
	})
}

func (c partCheck) removesColumn(read catalog.ViewPartRead) bool {
	return slices.ContainsFunc(c.diff.TablesModified, func(table difftypes.TableDiff) bool {
		return sameObject(table.TableName, read.QualifiedName(), c.semantics) && slices.Contains(table.ColumnsRemoved.Names(), read.Column)
	}) || slices.ContainsFunc(c.rebuild.recreate, func(object deporder.ViewLike) bool {
		return sameObject(object.Name, read.QualifiedName(), c.semantics) &&
			createdViewColumns(c.diff, object, c.semantics)(read.Column) == columnAbsent
	})
}

// changedColumnType is the type the plan gives the table column behind column
// of object, a view, where the view passes a column of a table on as it is,
// directly or through other views the rebuild creates. The second result is
// false where the plan changes no such type, or the column is an expression.
// levels ends the search in definitions that name each other.
func (r viewRebuild) changedColumnType(
	diff *difftypes.SchemaDiff, object deporder.ViewLike, column string, semantics identifier.Semantics, levels int,
) (string, bool) {
	if items, _, ok := viewProjection(object.Body); ok {
		at := slices.IndexFunc(items, func(item viewSelectItem) bool { return item.column == column })
		if at < 0 {
			return "", false
		}
		source, plain := strings.CutPrefix(items[at].source, "col:")
		if !plain {
			return "", false
		}
		column = source
	}
	for _, table := range diff.TablesModified {
		if !deporder.ReferencesRelation(object.Body, table.TableName, semantics) {
			continue
		}
		for _, change := range table.ColumnsModified {
			if _, retyped := change.Changes["type"]; retyped && change.ColumnName == column {
				return change.Desired.Type, true
			}
		}
	}
	if levels == 0 {
		return "", false
	}
	for _, read := range r.recreate {
		if read.Name == object.Name || !deporder.ReferencesRelation(object.Body, read.Name, semantics) {
			continue
		}
		if updated, changes := r.changedColumnType(diff, read, column, semantics, levels-1); changes {
			return updated, true
		}
	}
	return "", false
}

var (
	// numberLiteral is a default that is a number alone, which PostgreSQL
	// prints without the cast it was stored with.
	numberLiteral = regexp.MustCompile(`^-?[0-9.]+$`)
	// castLiteral is a default that is a constant of a type.
	castLiteral = regexp.MustCompile(`(?s)^(?:E?'(?:[^']|'')*'|NULL)::([^:]+)$`)
)

// defaultType is the type of a column's default. A constant names its own
// type. Any other expression had to fit the column, so the column's type says
// what it can be.
func defaultType(column catalog.ViewColumn) string {
	text := strings.TrimSpace(column.Default)
	switch {
	case numberLiteral.MatchString(text):
		return "numeric"
	case strings.EqualFold(text, "true"), strings.EqualFold(text, "false"):
		return "boolean"
	}
	if constant := castLiteral.FindStringSubmatch(text); constant != nil {
		return constant[1]
	}
	return column.Type
}

// typeFamilies are the types PostgreSQL converts among when a value is
// assigned to a column, by the family they are in. It assigns every type to a
// character type, and any other pair of types only where a cast is declared
// for assignment, which none of the pairs left out here has.
var typeFamilies = map[string]string{
	"character varying": "text", "varchar": "text", "character": "text", "char": "text", "bpchar": "text", "text": "text", "name": "text",
	"smallint": "number", "int2": "number", "integer": "number", "int": "number", "int4": "number", "bigint": "number", "int8": "number",
	"numeric": "number", "decimal": "number", "real": "number", "float4": "number", "float": "number", "double precision": "number", "float8": "number",
	"date": "date", "timestamp": "date", "timestamp without time zone": "date", "timestamp with time zone": "date", "timestamptz": "date",
	"time": "time", "time without time zone": "time", "time with time zone": "time", "timetz": "time",
	"bit": "bit", "bit varying": "bit", "varbit": "bit", "json": "json", "jsonb": "json", "inet": "net", "cidr": "net",
}

// typeModifier is the length or precision of a type.
var typeModifier = regexp.MustCompile(`\s*\([^)]*\)`)

// assignable reports whether PostgreSQL takes a value of type from for a column
// of type to without an explicit cast.
func assignable(from, to string) bool {
	plain := func(name string) string {
		return strings.ToLower(strings.TrimSpace(typeModifier.ReplaceAllString(name, "")))
	}
	source, target := plain(from), plain(to)
	family := typeFamilies[target]
	return source == target || family == "text" || family != "" && family == typeFamilies[source]
}
