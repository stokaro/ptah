package lint

import (
	"slices"

	"ptah.run/core/lintext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/descriptortable"
)

// described are the facts of a descriptor a rule asks for at every statement.
type described struct {
	lint             descriptor.Lint
	naming           descriptor.ConstraintNaming
	schemaIsDatabase bool
	soleSchema       string
}

var describedDialects = descriptortable.New(func(dialect descriptor.Dialect) described {
	facts := described{lint: dialect.Lint, naming: dialect.ConstraintNaming, schemaIsDatabase: dialect.SchemaIsDatabase}
	if dialect.Schemas.Selection == descriptor.SchemaSelectionSingle {
		facts.soleSchema = dialect.DefaultSchema
	}
	return facts
})

// lintOf returns what dialect's descriptor states about linting it, and the
// zero value for a dialect the registry does not know.
func lintOf(dialect string) descriptor.Lint {
	return describedDialects.Get(dialect).lint
}

// namingOf returns how dialect's server names a constraint a statement leaves
// unnamed, and empty for a dialect the registry does not know.
func namingOf(dialect string) descriptor.ConstraintNaming {
	return describedDialects.Get(dialect).naming
}

// lintDialects returns the canonical names of the dialects whose lint
// description satisfies states, in the order the registry holds them.
func lintDialects(states func(descriptor.Lint) bool) []string {
	var names []string
	for _, described := range platform.Dialects().Dialects() {
		if states(described.Lint) {
			names = append(names, described.Name)
		}
	}
	return names
}

// soleSchema returns the one namespace of an engine that has no other, such as
// SQLite's main, and "" for an engine whose URL can select among several.
func soleSchema(dialect string) string {
	return describedDialects.Get(dialect).soleSchema
}

// listsObjects reports whether a read of dialect's dev database lists the
// objects of kind in full ([descriptor.Lint.ListedObjects]), so the starting
// state can show one absent.
func listsObjects(dialect string, kind lintext.BaselineObjectKind) bool {
	return slices.Contains(lintOf(dialect).ListedObjects, string(kind))
}
