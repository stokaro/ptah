package postgres

import (
	"fmt"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/internal/pgroleaccess"
)

func (r *Renderer) roleAccess(access ast.SetRoleAccessOperation) ([]string, error) {
	var extra []string
	if access.BypassRLS != nil {
		if *access.BypassRLS {
			extra = append(extra, "BYPASSRLS")
		} else {
			extra = append(extra, "NOBYPASSRLS")
		}
	}
	if access.ConnectionLimit != nil {
		if err := pgroleaccess.CheckLimit(*access.ConnectionLimit); err != nil {
			return nil, err
		}
		extra = append(extra, fmt.Sprintf("CONNECTION LIMIT %d", *access.ConnectionLimit))
	}
	if access.ValidUntil != "" {
		stamp, err := pgroleaccess.Expiration(access.ValidUntil)
		if err != nil {
			return nil, err
		}
		extra = append(extra, "VALID UNTIL '"+stamp+"'")
	}
	if len(extra) != 0 && r.dialect != platform.Postgres {
		return nil, fmt.Errorf("PostgreSQL role attributes are unsupported on %s", r.dialect)
	}
	return extra, nil
}
