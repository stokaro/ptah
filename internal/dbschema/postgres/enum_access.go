package postgres

import (
	"encoding/json"
	"fmt"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
)

// enumAccessExpr projects who owns the type t of the schema n and who else may
// use it, as [enumAccess] reads it. PostgreSQL keeps no list for a type whose
// privileges nobody changed, and everybody may use such a type. CockroachDB
// keeps none for any type, so its answer names the owner alone.
//
// Whether this connection could give a type to the owner is what
// [PostgreSQLWriter.OwnerTransfers] says of a view. A PostgreSQL superuser is
// exempt from the check of the schema, and a CockroachDB admin is not.
func (r *Reader) enumAccessExpr() string {
	if !r.caps.Has(capability.PostgresCatalogFunctions) {
		return "'' AS type_access"
	}
	privilege, exempt := "'MEMBER'", ""
	usage := "'unlisted', true"
	if r.dialect != platform.CockroachDB {
		privilege = "CASE WHEN current_setting('server_version_num')::integer >= 160000 THEN 'SET' ELSE 'MEMBER' END"
		exempt = "(SELECT rolsuper FROM pg_roles WHERE rolname = current_user) OR "
		usage = `'changed', t.typacl IS NOT NULL, 'usage', (
				SELECT json_agg(json_build_object('grantee', CASE WHEN a.grantee = 0 THEN '' ELSE pg_get_userbyid(a.grantee) END, 'grantable', a.is_grantable)
					ORDER BY a.grantee, a.is_grantable)
				FROM aclexplode(t.typacl) a
				WHERE a.grantee <> t.typowner)`
	}
	return fmt.Sprintf(`json_build_object('owner', pg_get_userbyid(t.typowner),
				'owner_withheld', NOT (pg_has_role(current_user, t.typowner, %s) AND (%shas_schema_privilege(pg_get_userbyid(t.typowner)::text, n.oid, 'CREATE'))),
				%s)::text AS type_access`, privilege, exempt, usage)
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
