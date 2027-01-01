package atlasfilter

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/mysqlname"
)

// boundSchema is the names of the schema a connection is bound to, on a run
// whose URL names one. It is empty on a run that covers every schema.
//
// On such a run an exclude selector names what is in the schema, and one that
// matches the name of the schema can mean either. [boundSchema.refuse] refuses
// it where the two differ. Taken for the schema, it leaves out everything, and
// the run reports a synced schema. Taken for objects, it leaves out less than a
// user who meant the schema asked for, and the plan drops the rest.
//
// The answer depends on the selector, the connection and the objects of one state
// alone. Each side of a comparison is filtered by itself, and a saved plan is
// checked again with the database alone, so no meaning can depend on both sides.
type boundSchema struct {
	names []string
	// dev is the one of names that is the dev database's. The user did not choose
	// it for the objects, so a pattern such as *_test does not mean the database
	// shop_test there. A literal name does.
	dev string
}

// boundSchema returns the schema the connection is bound to.
func (n Naming) boundSchema() boundSchema {
	if n.RealmRelative || n.EverySchema || n.DefaultSchema == "" {
		return boundSchema{}
	}
	return boundSchema{names: append([]string{n.DefaultSchema}, n.OtherNames...), dev: n.DevSchema}
}

func (s Scope) boundSchema() boundSchema {
	return Naming{DefaultSchema: s.DefaultSchema, RealmRelative: s.RealmRelativePatterns, DevSchema: s.DevSchema}.boundSchema()
}

// AmbiguousExcludeError refuses an exclude selector that can mean the connected
// schema and objects in it. The community binary reads it as the objects.
type AmbiguousExcludeError struct {
	// Selector is the selector as written.
	Selector string
	// Schema is the schema whose name it matches.
	Schema string
	// Kind is the type of the object that has the name too, as a selector spells
	// it. It is empty for a pattern, which is refused whatever the schema holds.
	Kind string
	// Dev reports that Schema is the dev database.
	Dev bool
	// Source is where the run read the selector; see [NameSource].
	Source string
}

// NameSource returns err. An [*AmbiguousExcludeError] in it then says where the
// run read the selector. One that sources does not map is --exclude's, as for
// every [ExcludeSources].
func NameSource(err error, sources ExcludeSources) error {
	if refusal, ok := errors.AsType[*AmbiguousExcludeError](err); ok {
		refusal.Source = cmp.Or(sources[refusal.Selector], "--exclude")
	}
	return err
}

func (e *AmbiguousExcludeError) Error() string {
	bySchema := fmt.Sprintf("%q", e.Selector+"[type=schema]")
	selector := fmt.Sprintf("the exclude selector %q", e.Selector)
	if e.Source != "" {
		selector += " from " + e.Source
	}
	if e.Kind == "" {
		return fmt.Sprintf("%s matches %q, the schema of the connection: write %s to leave out the schema, "+
			"or the type of the objects to leave out in it, such as %q",
			selector, e.Schema, bySchema, e.Selector+"[type=table]")
	}
	schema := "the schema of the connection"
	if e.Dev {
		schema = "the dev database"
	}
	kind := strings.ReplaceAll(e.Kind, "_", " ")
	article := "a"
	if strings.HasPrefix(kind, "e") {
		article = "an"
	}
	return fmt.Sprintf("%s names %s and %s %s in it: write %s or %q",
		selector, schema, article, kind, bySchema, e.Selector+"[type="+e.Kind+"]")
}

// objectName is one object of a state, for [boundSchema.refuse].
type objectName struct {
	kind, schema, name string
}

// refuse returns an [*AmbiguousExcludeError] for a selector of filters that
// matches the name of the schema and would leave out something else if it meant
// the objects in it:
//
//   - a literal name, where one of objects in the schema has it;
//   - a pattern such as *_test. One that ends in a star, such as shop*, also
//     matches the qualified name of every object, so both meanings are one.
func (b boundSchema) refuse(filters []resourcePattern, objects []objectName) error {
	for _, pattern := range filters {
		index := slices.IndexFunc(b.names, func(name string) bool {
			return b.meets(pattern, name) && pattern.matches("schema", schemaNameCandidates(name)...)
		})
		if index < 0 || len(pattern.types) > 0 || strings.HasSuffix(pattern.unquoted, "*") {
			continue
		}
		refusal := &AmbiguousExcludeError{Selector: pattern.raw, Schema: b.names[index], Dev: b.names[index] == b.dev}
		if pattern.open() {
			return refusal
		}
		for _, object := range objects {
			if (object.schema == "" || b.has(object.schema, pattern.folded)) && pattern.matches(object.kind, schemaNameCandidates(object.name)...) {
				refusal.Kind = object.kind
				return refusal
			}
		}
	}
	return nil
}

// has reports whether name is a name of the schema, as the target reads names;
// see [resourcePattern.folded].
func (b boundSchema) has(name string, folded bool) bool {
	return slices.ContainsFunc(b.names, func(bound string) bool { return sameName(bound, name, folded) })
}

// meets reports whether pattern can mean the schema by name; see
// [boundSchema.dev].
func (b boundSchema) meets(pattern resourcePattern, name string) bool {
	return b.dev == "" || !sameName(b.dev, name, pattern.folded) || len(pattern.types) > 0 || !pattern.open()
}

func sameName(a, b string, folded bool) bool {
	return a == b || folded && mysqlname.Lowered(a) == mysqlname.Lowered(b)
}

// open reports whether the pattern stands for several names and does not cover
// the qualified name of every object in a schema it matches, as one that ends in
// a star does.
func (p resourcePattern) open() bool {
	return strings.ContainsAny(p.unquoted, `*?[\`) && !strings.HasSuffix(p.unquoted, "*")
}

// readRelations lists the tables and views a read describes, with the kind
// each one answers to in a selector.
func readRelations(db *catalog.Database) []objectName {
	var objects []objectName
	for _, table := range db.Tables {
		objects = append(objects, objectName{kind: "table", schema: table.Schema, name: table.Name})
	}
	for _, view := range db.Views {
		objects = append(objects, objectName{kind: "view", schema: view.Schema, name: view.Name})
	}
	for _, view := range db.MatViews {
		objects = append(objects, objectName{kind: "materialized_view", schema: view.Schema, name: view.Name})
	}
	return objects
}

// readObjects lists the objects of a read that a bare selector names.
func readObjects(db *catalog.Database) []objectName {
	objects := readRelations(db)
	for _, function := range db.Functions {
		objects = append(objects, objectName{kind: "function", schema: function.Schema, name: function.Name})
	}
	for _, sequence := range db.Sequences {
		objects = append(objects, objectName{kind: "sequence", schema: sequence.Schema, name: sequence.Name})
	}
	for _, enum := range db.Enums {
		objects = append(objects, objectName{kind: "enum", schema: enum.Schema, name: enum.Name})
	}
	return objects
}

// declaredObjects is [readObjects] for a declared state, whose names are spelled
// as a statement on a target that folds a bare name to fold.
func declaredObjects(db *schemamodel.Database, fold identifier.Fold) []objectName {
	var objects []objectName
	add := func(kind, schema, name string) {
		if fold != "" {
			schema, name = storedSpelling(schema, fold), storedSpelling(name, fold)
		}
		objects = append(objects, objectName{kind: kind, schema: schema, name: name})
	}
	qualified := func(kind, name string) {
		written := generatedViewTable(name, fold)
		add(kind, written.Schema, written.Name)
	}
	for _, table := range db.Tables {
		add("table", table.Schema, table.Name)
	}
	for _, view := range db.Views {
		qualified("view", view.Name)
	}
	for _, view := range db.MaterializedViews {
		qualified("materialized_view", view.Name)
	}
	for _, function := range db.Functions {
		qualified("function", function.Name)
	}
	for _, sequence := range db.Sequences {
		add("sequence", sequence.Schema, sequence.Name)
	}
	for _, enum := range db.Enums {
		schema, name := enumIdentity(enum.Schema, enum.Name)
		add("enum", schema, name)
	}
	return objects
}
