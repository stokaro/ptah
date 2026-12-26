package atlasfilter

import (
	"errors"

	"ptah.run/catalog"
)

// UnreadViewsKept answers the views read holds no definition of
// ([catalog.Database.UnreadViews]) that scope keeps, as [ScopeDatabase] keeps
// them in the projected read. It is for a caller that has to decide about
// these views before it holds the rest of the selection's inputs: a database
// source turns its read into a desired schema as it loads, and that conversion
// refuses a view the run's selection would leave out a step later. The caller
// asks here rather than matching the patterns itself, so the two answers
// cannot part. An include that matches none of the views keeps none. A nil
// read, or one holding no such view, keeps none.
func UnreadViewsKept(read *catalog.Database, scope Scope) ([]catalog.UnreadView, error) {
	if read == nil || len(read.UnreadViews) == 0 {
		return nil, nil
	}
	// The other objects of the read say what a selector names.
	_, report, err := ExcludeDatabaseScopeReport(read, scope)
	if err != nil {
		return nil, err
	}
	scope.BoundSchema = report.BoundSchema
	scoped, err := ScopeDatabase(&catalog.Database{Schemas: read.Schemas, UnreadViews: read.UnreadViews}, scope)
	if _, empty := errors.AsType[*EmptySelectionError](err); empty {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return scoped.UnreadViews, nil
}
