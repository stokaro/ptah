package atlasfilter

import (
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
// On such a run an exclude selector names what is in the schema. Three selectors
// name the schema itself, with all it holds: one with the type schema, a literal
// one that is the schema's name, and `*`. Another pattern that happens to match
// the name does not: `*_test` means tables, also in the database shop_test.
//
// The meaning depends on the selector and the connection alone. Each side of a
// comparison is filtered by itself, and a plan is checked again when it is
// applied, so a meaning that followed from the objects at hand would change from
// one to the other. A literal selector that names an object of the schema too is
// refused for that reason; see [AmbiguousExcludeError].
type boundSchema []string

// boundSchema returns the schema the connection is bound to.
func (n Naming) boundSchema() boundSchema {
	if n.RealmRelative || n.EverySchema || n.DefaultSchema == "" {
		return nil
	}
	return append(boundSchema{n.DefaultSchema}, n.OtherNames...)
}

func (s Scope) boundSchema() boundSchema {
	return Naming{DefaultSchema: s.DefaultSchema, RealmRelative: s.RealmRelativePatterns}.boundSchema()
}

// has reports whether name is a name of the schema, as the target reads names;
// see [resourcePattern.folded].
func (b boundSchema) has(name string, folded bool) bool {
	return slices.ContainsFunc(b, func(bound string) bool {
		return bound == name || folded && mysqlname.Lowered(bound) == mysqlname.Lowered(name)
	})
}

// canNameBoundSchema reports whether the pattern names the bound schema where it
// matches its name; see [boundSchema].
func (p resourcePattern) canNameBoundSchema() bool {
	return len(p.types) > 0 || p.literal() || strings.Trim(p.glob, "*") == ""
}

// literal reports whether the glob matches one name only.
func (p resourcePattern) literal() bool { return !strings.ContainsAny(p.glob, `*?[\`) }

// AmbiguousExcludeError refuses an exclude selector that is the name of the
// connected schema and of an object in it. The community binary reads it as the
// object. Read as the schema, it leaves out everything and the run reports a
// synced schema. Read as the object where only one side of a comparison has it,
// it leaves the other side whole and plans to drop what the user excluded.
type AmbiguousExcludeError struct {
	// Selector is the selector as written.
	Selector string
	// Kind is the type of the object, as a selector spells it.
	Kind string
}

func (e *AmbiguousExcludeError) Error() string {
	return fmt.Sprintf("the exclude selector %q names the schema of the connection and a %s in it: write %q or %q",
		e.Selector, strings.ReplaceAll(e.Kind, "_", " "), e.Selector+"[type=schema]", e.Selector+"[type="+e.Kind+"]")
}

// relationName is one table or view of a state, for [boundSchema.refuse].
type relationName struct {
	kind, schema, name string
}

// refuse returns an [*AmbiguousExcludeError] for a selector of filters that names
// both the schema and one of relations in it.
func (b boundSchema) refuse(filters []resourcePattern, relations []relationName) error {
	for _, pattern := range filters {
		if len(pattern.types) > 0 || !pattern.literal() || !slices.ContainsFunc(b, func(name string) bool {
			return pattern.matches("schema", schemaNameCandidates(name)...)
		}) {
			continue
		}
		for _, relation := range relations {
			if (relation.schema == "" || b.has(relation.schema, pattern.folded)) && pattern.matches(relation.kind, relation.name) {
				return &AmbiguousExcludeError{Selector: pattern.raw, Kind: relation.kind}
			}
		}
	}
	return nil
}

// readRelations lists the tables and views of a read.
func readRelations(db *catalog.Database) []relationName {
	relations := make([]relationName, 0, len(db.Tables)+len(db.Views)+len(db.MatViews))
	for _, table := range db.Tables {
		relations = append(relations, relationName{kind: "table", schema: table.Schema, name: table.Name})
	}
	for _, view := range db.Views {
		relations = append(relations, relationName{kind: "view", schema: view.Schema, name: view.Name})
	}
	for _, view := range db.MatViews {
		relations = append(relations, relationName{kind: "materialized_view", schema: view.Schema, name: view.Name})
	}
	return relations
}

// declaredRelations is [readRelations] for a declared state, whose names are
// spelled as a statement on a target that folds a bare name to fold.
func declaredRelations(db *schemamodel.Database, fold identifier.Fold) []relationName {
	relations := make([]relationName, 0, len(db.Tables)+len(db.Views)+len(db.MaterializedViews))
	add := func(kind, schema, name string) {
		if fold != "" {
			schema, name = storedSpelling(schema, fold), storedSpelling(name, fold)
		}
		relations = append(relations, relationName{kind: kind, schema: schema, name: name})
	}
	for _, table := range db.Tables {
		add("table", table.Schema, table.Name)
	}
	for _, view := range db.Views {
		schema, name := splitQualified(view.Name)
		add("view", schema, name)
	}
	for _, view := range db.MaterializedViews {
		schema, name := splitQualified(view.Name)
		add("materialized_view", schema, name)
	}
	return relations
}
