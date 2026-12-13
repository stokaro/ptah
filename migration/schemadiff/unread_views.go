package schemadiff

import (
	"ptah.run/catalog"
	"ptah.run/core/ptaherr"
)

// refuseUnreadViews refuses a read that holds a view it has no definition of
// ([catalog.UnreadView]). The comparison cannot tell whether such a view
// matches the desired schema: read as an empty view it would plan a DROP VIEW
// or a replacement nobody can recover the old definition of, and left out it
// would plan a CREATE VIEW the server rejects. It runs on the read the run's
// selection has projected, so a view a selector leaves out is not refused.
func refuseUnreadViews(current *catalog.Database, target string) error {
	if len(current.UnreadViews) == 0 {
		return nil
	}
	view := current.UnreadViews[0]
	subject := "view " + view.QualifiedName()
	return &ptaherr.CapabilityError{
		Dialect: target, Feature: subject, Err: ptaherr.ErrUnsupportedFeature,
		Message: subject + ": " + view.Reason + "; a comparison cannot tell whether the view matches the desired schema, " +
			"so exclude it from the run",
	}
}
