package generator

// White-box testing required: the down direction is built by reversing a diff
// through unexported helpers, and what this pins is which role the reversal
// hands the planner -- a fact the public API only exposes as rendered SQL after
// the whole pipeline has run.

import (
	"context"
	"regexp"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// TestGenerateDownMigration_RolledBackPasswordChangeSetsNoPassword pins the one
// entry in a role change map that does not reverse.
//
// `password_update_required` records that a password has to be set, never what
// it is being set from: a comparison cannot read the old value out of the
// database. So the reversed change map still asks for a password, and the role
// the reversal hands the planner is what decides that nothing is written --
// the pre-change database reports no password at all. A rollback carrying the
// declaration's role through would set the NEW password on the way back.
func TestGenerateDownMigration_RolledBackPasswordChangeSetsNoPassword(t *testing.T) {
	c := qt.New(t)

	const declaredPassword = "the-new-secret"

	desired := &schemamodel.Database{
		Roles: []schemamodel.Role{{
			StructName: "AppUser", Name: "app_user",
			Login: true, CreateDB: true, Password: declaredPassword,
		}},
	}
	database := &catalog.Database{
		Roles: []catalog.Role{{
			Name:          "app_user",
			Login:         true,
			PasswordState: catalog.RolePasswordAbsent,
		}},
	}

	caps := capability.Postgres17().With(capability.RoleManagement, true)
	upDiff := must.Must(schemadiff.CompareWithDialect(t.Context(),
		desired, database, platform.Postgres, must.Must(builtin.New()),
	))
	c.Assert(upDiff.RolesModified, qt.HasLen, 1)

	up, err := upMigrationSQL(
		context.Background(), must.Must(builtin.New()),
		upDiff, desired, platform.Postgres, caps,
	)
	c.Assert(err, qt.IsNil)
	c.Assert(up, qt.Contains, "ALTER ROLE \"app_user\" CREATEDB;")
	c.Assert(up, qt.Contains, "ALTER ROLE \"app_user\" PASSWORD $PTAH_SECRET_PASSWORD_APP_USER;",
		qt.Commentf("the forward direction sets the password the declaration carries, by its variable"))
	c.Assert(up, qt.Not(qt.Contains), declaredPassword,
		qt.Commentf("a migration file never holds the password itself (ADR 0071)"))

	down, err := downMigrationSQL(t.Context(), must.Must(builtin.New()),
		upDiff, desired, database, platform.Postgres, caps)
	c.Assert(err, qt.IsNil)
	c.Assert(down, qt.Contains, "ALTER ROLE \"app_user\" NOCREATEDB;",
		qt.Commentf("the attribute change does reverse"))
	c.Assert(down, qt.Not(qt.Contains), declaredPassword,
		qt.Commentf("the rollback must not set the password it is undoing"))
	c.Assert(down, qt.Not(qt.Contains), "PASSWORD")
}

// TestGenerateDownMigration_PutsRoleOptionsBack reverses the options a catalog
// reports as absent when a role holds their default. The rollback has to name
// the default, whether the read describes the role or only says that the server
// has it.
func TestGenerateDownMigration_PutsRoleOptionsBack(t *testing.T) {
	desired := &schemamodel.Database{Roles: []schemamodel.Role{{
		Name: "App", Superuser: true, BypassRLS: true, ConnectionLimit: new(int64(5)), ValidUntil: "2030-01-01T00:00:00Z",
	}}}
	for _, test := range []struct {
		name string
		held *catalog.Database
		want []string
	}{
		{
			name: "a described role", held: &catalog.Database{Roles: []catalog.Role{{Name: "App"}}},
			want: []string{
				`ALTER ROLE "App" NOBYPASSRLS;`, `ALTER ROLE "App" CONNECTION LIMIT -1;`,
				`ALTER ROLE "App" NOSUPERUSER;`, `ALTER ROLE "App" VALID UNTIL 'infinity';`,
			},
		},
		{
			name: "a role outside the described schemas", held: &catalog.Database{RolesOutOfScope: []catalog.Role{{Name: "App"}}},
			want: []string{
				`ALTER ROLE "App" NOBYPASSRLS;`, `ALTER ROLE "App" CONNECTION LIMIT -1;`,
				`ALTER ROLE "App" NOSUPERUSER;`, `ALTER ROLE "App" VALID UNTIL 'infinity';`,
			},
		},
		{
			name: "a role that held other values", held: &catalog.Database{Roles: []catalog.Role{{Name: "App", ConnectionLimit: new(int64(3)), ValidUntil: "2028-01-01T00:00:00Z"}}},
			want: []string{
				`ALTER ROLE "App" NOBYPASSRLS;`, `ALTER ROLE "App" CONNECTION LIMIT 3;`,
				`ALTER ROLE "App" NOSUPERUSER;`, `ALTER ROLE "App" VALID UNTIL '2028-01-01T00:00:00Z';`,
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(builtin.New())
			diff, err := schemadiff.CompareWithDialect(c.Context(), desired, test.held, platform.Postgres, runtime)
			c.Assert(err, qt.IsNil)

			down, err := downMigrationSQL(c.Context(), runtime, diff, desired, test.held, platform.Postgres)

			c.Assert(err, qt.IsNil)
			c.Assert(regexp.MustCompile(`(?m)^ALTER ROLE .*$`).FindAllString(down, -1), qt.DeepEquals, test.want)
		})
	}
}
