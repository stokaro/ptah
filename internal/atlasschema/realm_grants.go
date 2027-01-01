package atlasschema

import (
	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/devclean"
)

// omitRealmRootGrants leaves the permissions on the database root out of a
// baseline that rebuilds the target in a dev realm under that root, on both
// sides of the comparison the baseline is planned from.
//
// The realm's root would stand in for the target's root, but a reset in the
// middle of a run removes what is under the realm and keeps the realm's root
// with its permissions, and nothing the cleanup reads can see a permission. A
// grant written there would outlive the target it came from and reach the
// next one rehearsed in the realm, so the baseline writes none, and a
// permission an earlier run left on the root plans no REVOKE either. Every
// other target is left as it is.
//
// Only an engine that an executable provider serves has such a root. Its dev
// connection names a realm when the database its session works in is not the
// root its authored references are read against (schemaext.DatabaseContext).
func omitRealmRootGrants(info catalog.ServerInfo, target *schemamodel.Database, dev *catalog.Database) {
	if !namesDevRealm(info) {
		return
	}
	keptDev, keptTarget := devclean.WithoutDatabaseGrants(dev, target)
	if target != nil {
		target.Grants, target.RevokedGrants, target.DeniedGrants = keptTarget.Grants, keptTarget.RevokedGrants, keptTarget.DeniedGrants
	}
	if dev != nil {
		dev.Grants = keptDev.Grants
	}
}

// namesDevRealm reports whether the connection info describes works in a dev
// realm under its database root. A connection without a database context has no
// root and names no realm.
func namesDevRealm(info catalog.ServerInfo) bool {
	bound := info.DatabaseContext
	return !bound.IsZero() && bound.Database != bound.SourceDatabase
}
