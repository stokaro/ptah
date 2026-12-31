package schemacompare

import (
	"ptah.run/catalog"
	"ptah.run/internal/atlasfilter"
)

// ConnectionIsRealmScoped reports whether a run over this connection describes
// the whole realm rather than the one schema its URL named.
//
// It is the question [ptah.run/internal/atlasfilter.Scope]'s
// RealmRelativePatterns answers, asked from the connection every surface
// already holds. Spelled once, by [atlasfilter.ConnectionNaming], so that
// `schema inspect`, `schema apply`, `schema clean` and `migrate diff` cannot
// end up counting the same exclude pattern different ways.
func ConnectionIsRealmScoped(info catalog.ServerInfo) bool {
	return atlasfilter.ConnectionNaming(info).RealmRelative
}
