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
	if desired == nil || !AnyHidden(dialect, held) {
		return held
	}
	stated := statedDefinitions(desired, objectidentity.NewBuilder(semantics))
	builder := objectidentity.NewBuilder(semantics)
	revealed := *held
	revealed.Views = slices.Clone(held.Views)
	for i := range revealed.Views {
		view := &revealed.Views[i]
		view.Body = revealQuery(view.Body, stated.views[builder.SchemaScopedParts(objectidentity.KindView, view.Schema, view.Name).Key()], view.LoginDigests)
	}
	revealed.MatViews = slices.Clone(held.MatViews)
	for i := range revealed.MatViews {
		view := &revealed.MatViews[i]
		view.Body = revealQuery(view.Body, stated.views[builder.SchemaScopedParts(objectidentity.KindMatView, view.Schema, view.Name).Key()], view.LoginDigests)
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

// revealQuery is [Reveal] for the query of a view whose server printed the logins
// that digests are of ([LoginDigests]). A declaration with another login leaves the
// query hidden, so the two differ.
func revealQuery(held, declared string, digests []string) string {
	revealed := Reveal(held, declared)
	if len(digests) > 0 && !slices.Equal(LoginDigests(revealed), digests) {
		return held
	}
	return revealed
}

// HiddenObject is an object of a read whose definition the server returns with a
// part hidden.
type HiddenObject struct {
	// Name is the object as a report names it: "view v", "table t".
	Name string
	// Parts say which parts are hidden, such as "the credential in s3(...)" or
	// "the default of column c: the arguments of encrypt() after the mode, ...".
	Parts []string
	// Encryption and Credential report the two kinds of hidden part: the
	// arguments of an encryption function, with the value it reads, and the
	// credential of an integration.
	Encryption, Credential bool
}

// String is the object with its hidden parts.
func (o HiddenObject) String() string { return o.Name + " (" + strings.Join(o.Parts, "; ") + ")" }

// Advice says what to do about the hidden parts of objects: an integration can
// name a named collection, and a changed argument of an encryption function is
// seen by nobody but its author.
func Advice(objects []HiddenObject) string {
	var advice []string
	if slices.ContainsFunc(objects, func(o HiddenObject) bool { return o.Credential }) {
		advice = append(advice, Hint)
	}
	if slices.ContainsFunc(objects, func(o HiddenObject) bool { return o.Encryption }) {
		advice = append(advice, "replace an object by hand after a change to an argument of its encryption function")
	}
	return strings.Join(advice, "; ")
}

func (o *HiddenObject) add(place, sql string) {
	for _, part := range hiddenParts(sql) {
		o.Encryption, o.Credential = o.Encryption || part.encryption, o.Credential || !part.encryption
		o.Parts = append(o.Parts, place+part.text)
	}
}

// addQuery adds the hidden parts of a view's query. digests are of the logins its
// server printed ([LoginDigests]), which a comparison reads.
func (o *HiddenObject) addQuery(query string, digests []string) {
	o.add("", query)
	for i, part := range hiddenParts(query) {
		if part.login && len(digests) > 0 {
			o.Parts[i] += ", which Ptah compares and does not show"
		}
	}
}

func (o *HiddenObject) addPointer(place string, sql *string) {
	if sql != nil {
		o.add(place, *sql)
	}
}

// HiddenIn lists the objects of read, a read of a ClickHouse database, whose
// definition the server returns with a hidden part, in the order the read lists
// them: views, materialized views, tables with their columns, checks and
// indexes, and row policies.
func HiddenIn(read *catalog.Database) []HiddenObject {
	var objects []HiddenObject
	keep := func(object HiddenObject) {
		if len(object.Parts) > 0 {
			objects = append(objects, object)
		}
	}
	for _, database := range slices.Concat(read.Schemas, connected(read)) {
		object := HiddenObject{Name: "database " + database.Name}
		object.add("the engine: ", database.Engine)
		keep(object)
	}
	for _, view := range read.Views {
		object := HiddenObject{Name: "view " + catalog.QualifyTableName(view.Schema, view.Name)}
		object.addQuery(view.Body, view.LoginDigests)
		keep(object)
	}
	for _, view := range read.MatViews {
		object := HiddenObject{Name: "materialized view " + catalog.QualifyTableName(view.Schema, view.Name)}
		object.addQuery(view.Body, view.LoginDigests)
		keep(object)
	}
	for _, table := range read.Tables {
		keep(hiddenInTable(read, table))
	}
	for _, ref := range read.FeatureObjects.Refs() {
		if policy, found := objectOf[observedFilter](read.FeatureObjects, ref); found {
			object := HiddenObject{Name: "row policy " + ref.Path()}
			object.addPointer("the filter: ", policy.FilterText())
			keep(object)
		}
	}
	return objects
}

// connected is the database a read of one database is of, or nil.
func connected(read *catalog.Database) []catalog.Schema {
	if read.ConnectedSchema == nil {
		return nil
	}
	return []catalog.Schema{*read.ConnectedSchema}
}

// AnyHidden reports whether read, a read of a database of dialect, holds a
// definition with a hidden part.
func AnyHidden(dialect string, read *catalog.Database) bool {
	return platform.NormalizeDialect(dialect) == platform.ClickHouse && read != nil && len(HiddenIn(read)) > 0
}

func hiddenInTable(read *catalog.Database, table catalog.Table) HiddenObject {
	object := HiddenObject{Name: "table " + catalog.QualifyTableName(table.Schema, table.Name)}
	if storage, found := engineOf[observedEngine](table.Facets); found {
		engine, settings := storage.EngineText()
		object.add("", engine)
		object.add("", settings)
		for _, name := range hiddenSettings(settings) {
			object.Credential = true
			object.Parts = append(object.Parts, "the setting "+name)
		}
		object.add("the TTL: ", storage.TTLText())
	}
	for _, column := range table.Columns {
		object.addPointer("the default of column "+column.Name+": ", column.ColumnDefault)
		object.addPointer("the expression of column "+column.Name+": ", column.GeneratedExpression)
	}
	for _, constraint := range read.Constraints {
		if constraint.Schema == table.Schema && constraint.TableName == table.Name {
			object.addPointer("the constraint "+constraint.Name+": ", constraint.CheckClause)
		}
	}
	for _, index := range read.Indexes {
		if index.Schema == table.Schema && index.TableName == table.Name {
			object.add("the index "+index.Name+": ", index.Definition)
		}
	}
	return object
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
	// TTLText returns the TTL as the server prints it.
	TTLText() string
}

// observedFilter is the owner's observation of a row policy.
type observedFilter interface{ FilterText() *string }

// objectOf returns the value objects holds for ref, where it is a T.
func objectOf[T any](objects schemaext.Objects, ref objectidentity.ID) (value T, found bool) {
	object, held, err := objects.Get(ref)
	if err != nil || !held {
		return value, false
	}
	value, found = object.Value.(T)
	return value, found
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

// engineHides reports whether the engine or a setting of a table, as facets
// observes them, has a hidden secret.
func engineHides(facets schemaext.Facets) bool {
	storage, found := engineOf[observedEngine](facets)
	if !found {
		return false
	}
	name, settings := storage.EngineText()
	return Hides(name) || Hides(settings) || len(hiddenSettings(settings)) > 0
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
