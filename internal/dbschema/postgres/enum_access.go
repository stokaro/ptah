package postgres

import (
	"encoding/json"
	"fmt"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
)

// enumAccessExpr projects who owns the type t and who else may use it, as
// [enumAccess] reads it. PostgreSQL keeps no list for a type whose privileges
// nobody changed, and everybody may use such a type. CockroachDB keeps none for
// any type, so its answer names the owner alone.
func (r *Reader) enumAccessExpr() string {
	switch {
	case !r.caps.Has(capability.PostgresCatalogFunctions):
		return "'' AS type_access"
	case r.dialect == platform.CockroachDB:
		return "json_build_object('owner', pg_get_userbyid(t.typowner), 'unlisted', true)::text AS type_access"
	default:
		return `json_build_object('owner', pg_get_userbyid(t.typowner), 'changed', t.typacl IS NOT NULL, 'usage', (
				SELECT json_agg(json_build_object('grantee', CASE WHEN a.grantee = 0 THEN '' ELSE pg_get_userbyid(a.grantee) END, 'grantable', a.is_grantable)
					ORDER BY a.grantee, a.is_grantable)
				FROM aclexplode(t.typacl) a
				WHERE a.grantee <> t.typowner))::text AS type_access`
	}
}

// enumAccess reads what [Reader.enumAccessExpr] projects.
func enumAccess(text string) (*catalog.TypeAccess, error) {
	if text == "" {
		return nil, nil
	}
	var access catalog.TypeAccess
	if err := json.Unmarshal([]byte(text), &access); err != nil {
		return nil, fmt.Errorf("read who may use the type: %w", err)
	}
	return &access, nil
}
