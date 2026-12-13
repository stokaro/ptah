package schemadiff

import (
	"ptah.run/catalog"
	"ptah.run/internal/unreadviews"
)

// refuseUnreadViews refuses a current side that holds a view it has no
// definition of ([catalog.UnreadView]), naming every such view. The
// comparison cannot tell whether such a view matches the desired schema: read
// as an empty view it would plan a DROP VIEW or a replacement nobody can
// recover the old definition of, and left out it would plan a CREATE VIEW the
// server rejects. It runs on the read the run's selection has projected, so a
// view a selector leaves out is not refused. The desired side is refused where
// a read becomes it, in the conversion.
func refuseUnreadViews(current *catalog.Database, target string) error {
	return unreadviews.Refusal(current, target)
}
