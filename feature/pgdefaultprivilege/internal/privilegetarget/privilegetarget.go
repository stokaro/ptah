// Package privilegetarget resolves the rights represented by folded default privileges.
package privilegetarget

import (
	"slices"

	"ptah.run/core/platform/capability"
	"ptah.run/feature/pgdefaultprivilege"
	"ptah.run/internal/pgprivilege"
)

// Canonical gives rendering and comparison the same set of rights. A GRANT
// following REVOKE ALL splits ALL into granted and revoked names. That set
// depends on the target. Leave standalone revocations and grants explicit.
func Canonical(identity pgdefaultprivilege.Identity, value *pgdefaultprivilege.Desired, caps capability.Capabilities) *pgdefaultprivilege.Desired {
	v := value.Canonical()
	if identity.ObjectType != "TABLES" || identity.Grantor != identity.Grantee || identity.Schema != "" ||
		len(v.Privileges) == 0 || !slices.Contains(v.Revoked, "MAINTAIN") ||
		!caps.Established(capability.MaintainPrivilege) || caps.Has(capability.MaintainPrivilege) {
		return v
	}
	names := slices.Clone(v.Revoked)
	for _, grant := range v.Privileges {
		names = append(names, grant.Privilege)
	}
	if pgprivilege.NamesAll(identity.ObjectType, names) {
		v.Revoked = slices.DeleteFunc(v.Revoked, func(name string) bool { return name == "MAINTAIN" })
	}
	return v
}
