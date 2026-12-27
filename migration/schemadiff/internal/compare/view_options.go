package compare

import (
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/viewcheck"
)

// HeldMaterializedViewOptions is desired with each materialized view whose
// storage parameters desired does not describe given the parameters the
// database holds for it. A [coverage.MaterializedViewOptions] record says a
// view's are not described, and an HCL document makes one for every
// materialized view it declares, since the block has no attribute for them.
//
// A source with no spelling for the parameters states nothing about them, so
// the comparison plans neither a change nor a removal, and a rebuild that
// creates the view again writes back the ones it held. desired is not
// changed: a copy is returned when a view takes the parameters it holds.
func HeldMaterializedViewOptions(desired *schemamodel.Database, current *catalog.Database, semantics identifier.Semantics) *schemamodel.Database {
	if desired.NotDescribed.IsZero() {
		return desired
	}
	var out *schemamodel.Database
	for i, view := range desired.MaterializedViews {
		// The record names the view as the declaration does, so it is asked
		// by that name: a read reports a view in the default schema without
		// one.
		if desired.NotDescribed.Describes(coverage.MaterializedViewOptions, view.Name) {
			continue
		}
		held, found := heldMaterializedView(current, view.Name, semantics)
		if !found {
			continue
		}
		if out == nil {
			clone := *desired
			clone.MaterializedViews = slices.Clone(desired.MaterializedViews)
			out = &clone
		}
		out.MaterializedViews[i].Options = slices.Clone(held.Options)
	}
	if out == nil {
		return desired
	}
	return out
}

// heldMaterializedView is the materialized view the database holds under name,
// a name without a schema being one in the default schema.
func heldMaterializedView(current *catalog.Database, name string, semantics identifier.Semantics) (catalog.MaterializedView, bool) {
	key := semantics.QualifiedTableIdentityKey(name)
	for _, view := range current.MatViews {
		if semantics.QualifiedTableIdentityKey(view.QualifiedName()) == key {
			return view, true
		}
	}
	return catalog.MaterializedView{}, false
}

// withCheckOptionsApart returns two views with the check option a query ends in
// taken out of the query, where the other view states one. A read holds the
// option apart, and the SQL parser does too, but a source that keeps the query
// as a text, such as an HCL `as`, may state the clause at its end. Both create
// one view, so the two are compared in the form the read gives. The plan still
// writes the declaration as it is.
//
// An option whose constraint has a name of the author's stays in the query a
// read of Oracle gives, name included. A declaration that names none is no
// statement about the name, so the held one is compared without it.
func withCheckOptionsApart(declared schemamodel.View, held catalog.View, dialect string) (schemamodel.View, catalog.View) {
	query, inQuery, local := viewcheck.Split(declared.Body, dialect)
	if !declared.WithCheck && !inQuery {
		return declared, held
	}
	if unnamed, named := viewcheck.WithoutName(held.Body, dialect); named {
		held.Body, _, _ = viewcheck.Split(unnamed, dialect)
		held.CheckOption = "CASCADED"
	}
	if !declared.WithCheck && sqlutil.CheckOptionRequestsCheck(held.CheckOption) {
		declared.Body, declared.WithCheck, declared.LocalCheck = query, true, local
	}
	return declared, held
}
