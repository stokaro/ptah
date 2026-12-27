package chsecret

import (
	"cmp"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	semantic "ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/chcolumn"
)

// RevealIn returns held, a read of a ClickHouse database, with the secrets the
// server hides in its definitions filled in from the definitions desired
// states for the same objects ([Reveal]): the query of a view and of a
// materialized view, the engine and the settings of a table, the default and
// the computed expression of a column, and the condition of a CHECK. It returns
// held for every other dialect and where nothing is hidden, and never changes
// the read it is given.
//
// Compared as the server prints it, a view with a password in its query differs
// from its declaration on every run, and a plan that replaces it writes the
// hidden text into the rollback. An object the desired state does not hold
// keeps the text the server prints.
func RevealIn(dialect string, desired *schemamodel.Database, held *catalog.Database, semantics semantic.Semantics) *catalog.Database {
	if platform.NormalizeDialect(dialect) != platform.ClickHouse || desired == nil || held == nil || len(HiddenIn(held)) == 0 {
		return held
	}
	stated := statedDefinitions(desired, objectidentity.NewBuilder(semantics))
	builder := objectidentity.NewBuilder(semantics)
	revealed := *held
	revealed.Views = slices.Clone(held.Views)
	for i := range revealed.Views {
		view := &revealed.Views[i]
		view.Body = Reveal(view.Body, stated.views[builder.SchemaScopedParts(objectidentity.KindView, view.Schema, view.Name).Key()])
	}
	revealed.MatViews = slices.Clone(held.MatViews)
	for i := range revealed.MatViews {
		view := &revealed.MatViews[i]
		view.Body = Reveal(view.Body, stated.views[builder.SchemaScopedParts(objectidentity.KindMatView, view.Schema, view.Name).Key()])
	}
	revealed.Tables = slices.Clone(held.Tables)
	for i := range revealed.Tables {
		table := &revealed.Tables[i]
		table.Facets = revealEngine(table.Facets, stated.engines[builder.TableParts(table.Schema, table.Name).Key()])
		table.Columns = slices.Clone(table.Columns)
		for j := range table.Columns {
			column := &table.Columns[j]
			expression := stated.columns[builder.ColumnParts(table.Schema, table.Name, column.Name).Key()]
			column.ColumnDefault = revealPointer(column.ColumnDefault, expression)
			column.GeneratedExpression = revealPointer(column.GeneratedExpression, expression)
		}
	}
	revealed.Constraints = slices.Clone(held.Constraints)
	for i := range revealed.Constraints {
		check := &revealed.Constraints[i]
		check.CheckClause = revealPointer(check.CheckClause, stated.checks[checkKey{builder.TableParts(check.Schema, check.TableName).Key(), check.Name}])
	}
	return &revealed
}

// HiddenIn names each object of read, a read of a ClickHouse database, whose
// definition holds a hidden secret, in the order the read lists them.
func HiddenIn(read *catalog.Database) []string {
	var names []string
	for _, view := range read.Views {
		if Hides(view.Body) {
			names = append(names, "view "+catalog.QualifyTableName(view.Schema, view.Name))
		}
	}
	for _, view := range read.MatViews {
		if Hides(view.Body) {
			names = append(names, "materialized view "+catalog.QualifyTableName(view.Schema, view.Name))
		}
	}
	for _, table := range read.Tables {
		if slices.ContainsFunc(table.Columns, func(column catalog.Column) bool {
			return hidesPointer(column.ColumnDefault) || hidesPointer(column.GeneratedExpression)
		}) || engineHides(table.Facets) || slices.ContainsFunc(read.Constraints, func(constraint catalog.Constraint) bool {
			return constraint.Schema == table.Schema && constraint.TableName == table.Name && hidesPointer(constraint.CheckClause)
		}) {
			names = append(names, "table "+catalog.QualifyTableName(table.Schema, table.Name))
		}
	}
	return names
}

// engine is what a declaration writes for the engine and the settings of a
// table.
type engine struct{ name, settings string }

// engineText is a table facet of the ClickHouse owner that states an engine.
// The comparison links no dialect package, so the owner's types meet it here.
type engineText interface {
	EngineText() (engine, settings string)
}

// observedEngine is the owner's observation of a table.
type observedEngine interface {
	engineText
	WithEngineText(engine, settings string) schemaext.Value
}

// engineOf returns the facet of facets that is a T.
func engineOf[T engineText](facets schemaext.Facets) (storage T, found bool) {
	values, err := facets.Values()
	if err != nil {
		return storage, false
	}
	for _, value := range values {
		if storage, found = value.(T); found {
			return storage, true
		}
	}
	return storage, false
}

// statedEngine is the engine table declares: in its typed settings, in the
// platform settings of a source that has no types for them, or as the common
// attribute.
func statedEngine(table schemamodel.Table) engine {
	overrides := table.Overrides[platform.ClickHouse]
	stated := engine{name: cmp.Or(overrides["engine"], table.Engine), settings: overrides["settings"]}
	if storage, found := engineOf[engineText](table.Facets); found {
		name, settings := storage.EngineText()
		stated = engine{name: cmp.Or(name, stated.name), settings: cmp.Or(settings, stated.settings)}
	}
	return stated
}

type checkKey struct {
	table objectidentity.Key
	name  string
}

// definitions are the texts a desired state declares, by the object.
type definitions struct {
	views, columns map[objectidentity.Key]string
	checks         map[checkKey]string
	engines        map[objectidentity.Key]engine
}

func statedDefinitions(desired *schemamodel.Database, builder objectidentity.Builder) definitions {
	stated := definitions{
		views: make(map[objectidentity.Key]string), columns: make(map[objectidentity.Key]string), checks: make(map[checkKey]string),
		engines: make(map[objectidentity.Key]engine),
	}
	for _, view := range desired.Views {
		stated.views[builder.SchemaScoped(objectidentity.KindView, view.Name).Key()] = view.Body
	}
	for _, view := range desired.MaterializedViews {
		stated.views[builder.SchemaScoped(objectidentity.KindMatView, view.Name).Key()] = view.Body
	}
	for _, table := range desired.Tables {
		key := builder.TableParts(table.Schema, table.Name).Key()
		stated.engines[key] = statedEngine(table)
		for _, field := range schemamodel.StructFields(desired.EmbeddedFields, desired.Fields, table.StructName) {
			stated.columns[builder.ColumnParts(table.Schema, table.Name, field.Name).Key()] = cmp.Or(field.GeneratedExpression, field.DefaultExpr)
			if field.Check != "" {
				stated.checks[checkKey{key, chcolumn.CheckName(field.CheckName, table.Name, field.Name)}] = field.Check
			}
		}
		for _, constraint := range desired.Constraints {
			if constraint.CheckExpression != "" && (constraint.Table == table.Name || constraint.Table == table.QualifiedName() ||
				constraint.Table == "" && constraint.StructName == table.StructName) {
				stated.checks[checkKey{key, chcolumn.CheckName(constraint.Name, table.Name, "")}] = constraint.CheckExpression
			}
		}
	}
	return stated
}

func revealPointer(held *string, declared string) *string {
	if held == nil {
		return nil
	}
	return new(Reveal(*held, declared))
}

func hidesPointer(text *string) bool { return text != nil && Hides(*text) }

// engineHides reports whether the engine or a setting of a table, as facets
// observes them, has a hidden secret.
func engineHides(facets schemaext.Facets) bool {
	storage, found := engineOf[observedEngine](facets)
	if !found {
		return false
	}
	name, settings := storage.EngineText()
	return strings.Contains(name+settings, Hidden)
}

// revealEngine is facets with the hidden secrets of the table's engine and
// settings filled in from declared.
func revealEngine(facets schemaext.Facets, declared engine) schemaext.Facets {
	storage, found := engineOf[observedEngine](facets)
	if !found || !engineHides(facets) {
		return facets
	}
	name, settings := storage.EngineText()
	revealed, err := facets.Replace(storage.WithEngineText(Reveal(name, declared.name), revealSettings(settings, declared.settings)))
	if err != nil {
		return facets
	}
	return revealed
}
