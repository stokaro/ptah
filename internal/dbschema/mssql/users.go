package mssql

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"ptah.run/catalog"
)

// readDatabaseUsers keeps loginless and login-backed SQL users separate from
// contained users. A hidden or orphaned login cannot become WITHOUT LOGIN.
func (r *Reader) readDatabaseUsers(ctx context.Context, schema *catalog.Database) error {
	rows, err := r.db.QueryContext(ctx, `SELECT p.name,p.authentication_type,SUSER_SNAME(p.sid),
 CASE WHEN p.principal_id=USER_ID() THEN 1 ELSE 0 END
 FROM sys.database_principals AS p
 WHERE p.principal_id>4 AND p.type='S' AND p.authentication_type IN (0,1)
 ORDER BY p.name`)
	if err != nil {
		return fmt.Errorf("sqlserver: read database users: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var role catalog.Role
		var auth int
		var login sql.NullString
		var connected bool
		if err := rows.Scan(&role.Name, &auth, &login, &connected); err != nil {
			return err
		}
		if err := refuseAmbiguousPrincipal(role.Name); err != nil {
			return err
		}
		role.Name = strings.TrimRight(role.Name, " ")
		if connected {
			schema.ConnectedRole = role.Name
		}
		role.DatabaseUser = true
		role.Inherit = true
		role.PasswordState = catalog.RolePasswordAbsent
		if auth == 1 {
			if !login.Valid || login.String == "" {
				schema.UnmodeledObjects = append(schema.UnmodeledObjects, catalog.UnmodeledObject{Kind: "user", Name: role.Name, Reason: "the server login is missing or hidden"})
				continue
			}
			role.LoginName = login.String
		}
		schema.Roles = append(schema.Roles, role)
	}
	return rows.Err()
}
