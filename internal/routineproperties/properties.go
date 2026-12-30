// Package routineproperties describes which declared attributes a routine
// can retain across rendering and comparison.
package routineproperties

import (
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/renderdiag"
)

// Properties identifies the attributes the target can store.
type Properties struct {
	Settings, DataAccess, Volatility bool
}

// For returns the attributes a function or procedure can carry. A comparison
// without a dialect compares all attributes.
func For(dialect string, procedure bool) Properties {
	target, ok := platform.Lookup(dialect)
	if !ok {
		return Properties{Settings: true, DataAccess: true, Volatility: true}
	}
	// A quoted body can carry SET clauses. A compound statement has
	// a data access characteristic. Only a function with a quoted
	// body can declare volatility in that grammar.
	grammar := target.Grammar.Routines.Body
	quoted := grammar == descriptor.RoutineQuotedBody
	return Properties{
		Settings:   quoted,
		DataAccess: grammar == descriptor.RoutineCompoundStatement,
		Volatility: !(quoted && procedure),
	}
}

// Report records omissions on a routine that the target otherwise renders.
func Report(sink *renderdiag.Sink, dialect string, node *ast.CreateFunctionNode) {
	properties := For(dialect, node.IsProcedure())
	kind := "function"
	if node.IsProcedure() {
		kind = "procedure"
	}
	if !properties.Settings {
		sink.RecordLostProperty(kind, node.Name, "settings", strings.Join(node.Settings, ", "))
	}
	if !properties.DataAccess {
		sink.RecordLostProperty(kind, node.Name, "data_access", node.DataAccess)
	}
	// VOLATILE is the model default, including for a procedure that
	// declares no volatility.
	if !properties.Volatility && !strings.EqualFold(node.Volatility, "VOLATILE") {
		sink.RecordLostProperty(kind, node.Name, "volatility", node.Volatility)
	}
}
