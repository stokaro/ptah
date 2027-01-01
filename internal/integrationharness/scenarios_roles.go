package integrationharness

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"time"

	"ptah.run/core/platform"
	"ptah.run/dbschema"
)

// PostgreSQL roles belong to the server. Give each run its own names so a
// concurrent scenario or an interrupted run cannot satisfy a later check.
func checkRoleVersions(ctx context.Context, conn *dbschema.DatabaseConnection, fixtures fs.FS, recorder *StepRecorder, versions ...string) (err error) {
	if conn.Info().Dialect != platform.Postgres {
		return notApplicable("Roles are PostgreSQL-only features")
	}
	vem, err := NewVersionedEntityManager(fixtures)
	if err != nil {
		return err
	}
	defer vem.Cleanup()
	vem.rolePrefix = "ptah_fixture_" + strings.ToLower(rand.Text()) + "_"
	var count int
	if err := conn.QueryRowContext(ctx, "SELECT count(*) FROM pg_roles WHERE left(rolname::text,length($1))=$1", vem.rolePrefix).Scan(&count); err != nil {
		return err
	}
	if count != 0 {
		return fmt.Errorf("roles already exist under fixture prefix %s", vem.rolePrefix)
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		for _, role := range fixtureRoles {
			// Both parts are generated here from lowercase letters, digits and underscores.
			if _, dropErr := conn.ExecContext(cleanup, "DROP ROLE IF EXISTS "+vem.rolePrefix+role); dropErr != nil {
				err = errors.Join(err, fmt.Errorf("drop fixture role %s: %w", role, dropErr))
			}
		}
	}()
	for _, version := range versions {
		if err := recorder.RecordStep("Apply "+version, "Compare the live schema and PostgreSQL role attributes", func() error {
			if err := vem.MigrateToVersion(ctx, conn, version, "Apply "+version); err != nil {
				return err
			}
			if err := validateSchemaConsistency(ctx, conn, vem, version); err != nil {
				return err
			}
			// Removing the declarations at 013 must leave the roles from 016 intact.
			return verifyRoleAttributes(ctx, conn, vem.rolePrefix, version)
		}); err != nil {
			return fmt.Errorf("check roles after %s: %w", version, err)
		}
	}
	return nil
}

var fixtureRoles = []string{"app_user", "admin_user", "readonly_user", "service_user", "backup_user", "api_user"}

func verifyRoleAttributes(ctx context.Context, conn *dbschema.DatabaseConnection, prefix, version string) error {
	advanced := version == "017-roles-advanced"
	type attributes struct{ login, superuser, createDB, replication, inherit bool }
	for _, name := range fixtureRoles {
		if !advanced && (name == "service_user" || name == "backup_user" || name == "api_user") {
			continue
		}
		var got attributes
		err := conn.QueryRowContext(ctx, "SELECT rolcanlogin, rolsuper, rolcreatedb, rolreplication, rolinherit FROM pg_roles WHERE rolname=$1", prefix+name).Scan(&got.login, &got.superuser, &got.createDB, &got.replication, &got.inherit)
		if err != nil {
			return fmt.Errorf("read role %s: %w", name, err)
		}
		want := attributes{login: true, superuser: name == "admin_user", createDB: name == "service_user" || name == "app_user" && advanced, replication: name == "backup_user", inherit: name != "api_user"}
		if got != want {
			return fmt.Errorf("role %s attributes %+v, want %+v", name, got, want)
		}
	}
	return nil
}
