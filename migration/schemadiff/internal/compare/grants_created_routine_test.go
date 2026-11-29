package compare_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/migration/schemadiff/internal/compare"
)

// executeOn is EXECUTE on the routine x of kind, granted to or revoked from
// app.
func executeOn(kind string) schemamodel.Grant {
	return schemamodel.Grant{Role: "app", Privileges: []string{"EXECUTE"}, OnRoutine: "x", RoutineKind: kind}
}

// TestGrantsWithOptions_CreatedRoutineRevokes pins that a revoke on a routine
// the plan creates is left out on MySQL and MariaDB where nothing keeps the
// privilege. A routine the plan creates holds no grant before a GRANT in the
// plan gives it one, a REVOKE there takes only a grant on the routine, and the
// server answers one with Error 1403, so planning it fails the apply. A
// function of the same name is another routine, and its grant gives the
// procedure nothing, and a procedure the plan creates beside an existing
// function of its name is a created routine. A grant on the database keeps
// the privilege, and a read that does not say whether one exists cannot
// tell, so the revoke is planned there and the server answers for the role.
// PostgreSQL gives PUBLIC EXECUTE on a routine it creates and takes a revoke
// of a privilege nobody holds, so it plans every revoke. Oracle plans it too:
// its renderer refuses a revoke on a routine, and one left out of the plan
// would apply in silence.
func TestGrantsWithOptions_CreatedRoutineRevokes(t *testing.T) {
	routines := []schemamodel.Function{{Name: "x"}, {Name: "x", Kind: schemamodel.FunctionKindProcedure}}
	executeOnDatabase := catalog.Grant{Role: "app", Privilege: "EXECUTE", ObjectType: "SCHEMA", ObjectName: "d1"}
	revokedProcedure := []plannedGrant{{Role: "app", Privilege: "EXECUTE", ObjectType: "PROCEDURE", ObjectName: "x"}}
	tests := []struct {
		name        string
		dialect     string
		desired     schemamodel.Database
		database    catalog.Database
		wantAdded   []plannedGrant
		wantRemoved []plannedGrant
	}{
		{
			name:    "a procedure the plan creates beside a granted function of its name plans no revoke",
			dialect: platform.MySQL,
			desired: schemamodel.Database{
				Functions: routines, Grants: []schemamodel.Grant{executeOn("FUNCTION")},
				RevokedGrants: []schemamodel.Grant{executeOn("PROCEDURE")},
			},
			database:  readNoWideGrants(),
			wantAdded: []plannedGrant{{Role: "app", Privilege: "EXECUTE", ObjectType: "FUNCTION", ObjectName: "x"}},
		},
		{
			name:     "nor does a function the plan creates",
			dialect:  platform.MariaDB,
			desired:  schemamodel.Database{Functions: routines[:1], RevokedGrants: []schemamodel.Grant{executeOn("FUNCTION")}},
			database: readNoWideGrants(),
		},
		{
			name:        "a procedure the plan creates beside an existing function of its name is a created routine",
			dialect:     platform.MySQL,
			desired:     schemamodel.Database{Functions: routines, RevokedGrants: []schemamodel.Grant{executeOn("PROCEDURE")}},
			database:    catalog.Database{Functions: []catalog.Function{{Name: "x", Kind: "function"}}},
			wantRemoved: revokedProcedure,
		},
		{
			name:        "a grant on the database keeps the privilege and plans the revoke",
			dialect:     platform.MySQL,
			desired:     schemamodel.Database{Functions: routines, RevokedGrants: []schemamodel.Grant{executeOn("PROCEDURE")}},
			database:    readNoWideGrants(executeOnDatabase),
			wantRemoved: revokedProcedure,
		},
		{
			name:        "a read that does not say which grants cover every routine plans the revoke",
			dialect:     platform.MySQL,
			desired:     schemamodel.Database{Functions: routines, RevokedGrants: []schemamodel.Grant{executeOn("PROCEDURE")}},
			wantRemoved: revokedProcedure,
		},
		{
			name:        "a read that says which grants cover every table and not every routine plans the revoke",
			dialect:     platform.MySQL,
			desired:     schemamodel.Database{Functions: routines, RevokedGrants: []schemamodel.Grant{executeOn("PROCEDURE")}},
			database:    catalog.Database{WideGrants: make([]catalog.WideGrant, 0), RoutineWideGrantsUnread: true},
			wantRemoved: revokedProcedure,
		},
		{
			name:    "PostgreSQL plans the revoke on a procedure it creates",
			dialect: platform.Postgres,
			desired: schemamodel.Database{
				Functions:     []schemamodel.Function{{Name: "p", Kind: schemamodel.FunctionKindProcedure}},
				RevokedGrants: []schemamodel.Grant{{Role: "app", Privileges: []string{"EXECUTE"}, OnRoutine: "p", RoutineKind: "PROCEDURE"}},
			},
			database:    readNoWideGrants(),
			wantRemoved: []plannedGrant{{Role: "app", Privilege: "EXECUTE", ObjectType: "PROCEDURE", ObjectName: "p"}},
		},
		{
			name:        "Oracle plans the revoke on a function it creates, for its renderer to refuse",
			dialect:     platform.Oracle,
			desired:     schemamodel.Database{Functions: routines[:1], RevokedGrants: []schemamodel.Grant{executeOn("FUNCTION")}},
			database:    readNoWideGrants(),
			wantRemoved: []plannedGrant{{Role: "app", Privilege: "EXECUTE", ObjectType: "FUNCTION", ObjectName: "x"}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := &difftypes.SchemaDiff{}
			target, _ := platform.Lookup(test.dialect)

			compare.GrantsWithOptions(&test.desired, &test.database, diff, identifier.ForDialect(test.dialect),
				compare.GrantOptions{
					TableRevokesTakeOnlyTableGrants:     platform.TableRevokeTakesOnlyTableGrants(test.dialect),
					RoutineRevokesTakeOnlyRoutineGrants: platform.RoutineRevokeTakesOnlyRoutineGrants(test.dialect),
					AllPrivileges:                       target.AllPrivileges,
					RoutineKindsApart:                   target.Grammar.Statements.RoutineGrantsByName,
				})

			c.Assert(plannedGrants(diff.GrantsAdded), qt.DeepEquals, test.wantAdded)
			c.Assert(plannedGrants(diff.GrantsRemoved), qt.DeepEquals, test.wantRemoved)
		})
	}
}
