package schemamodel_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
)

// TestGrant_TargetKey pins which grants name the same object. The routine
// rows carry the weight: PostgreSQL overloads a routine name by its argument
// types, so two overloads must not share a key, and a function and a procedure
// of one name are two routines on MySQL, so the kind is part of the key.
func TestGrant_TargetKey(t *testing.T) {
	tests := []struct {
		name  string
		grant schemamodel.Grant
		want  string
	}{
		{name: "a table", grant: schemamodel.Grant{OnTable: "users"}, want: "TABLE users"},
		{name: "a schema", grant: schemamodel.Grant{OnSchema: "app"}, want: "SCHEMA app"},
		{name: "a schema whose name begins with a space", grant: schemamodel.Grant{OnSchema: " app"}, want: "SCHEMA  app"},
		{name: "a sequence", grant: schemamodel.Grant{OnSequence: "app.order_seq"}, want: "SEQUENCE app.order_seq"},
		{
			name:  "a function, arguments folded for case and spacing",
			grant: schemamodel.Grant{OnRoutine: "purge", RoutineArguments: " UUID ,  Text ", RoutineKind: "FUNCTION"},
			want:  "FUNCTION purge(uuid, text)",
		},
		{
			name:  "a procedure of the same name has a key of its own",
			grant: schemamodel.Grant{OnRoutine: "purge", RoutineArguments: "uuid, text", RoutineKind: "procedure"},
			want:  "PROCEDURE purge(uuid, text)",
		},
		{name: "a routine with no kind is a function", grant: schemamodel.Grant{OnRoutine: "tick"}, want: "FUNCTION tick()"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(test.grant.TargetKey(), qt.Equals, test.want)
		})
	}
}

// TestGrant_SameTarget pins the comparison every fold of grants goes through.
// FUNCTION and PROCEDURE never name one routine: MySQL keeps the two kinds in
// two namespaces, and PostgreSQL refuses either keyword on a routine of the
// other kind. ROUTINE names a routine of either kind.
func TestGrant_SameTarget(t *testing.T) {
	function := schemamodel.Grant{OnRoutine: "x", RoutineKind: "FUNCTION"}
	procedure := schemamodel.Grant{OnRoutine: "x", RoutineKind: "PROCEDURE"}
	routine := schemamodel.Grant{OnRoutine: "x", RoutineKind: "ROUTINE"}
	tests := []struct {
		name        string
		left, right schemamodel.Grant
		want        bool
	}{
		{name: "a function and a procedure of one name", left: function, right: procedure, want: false},
		{name: "a procedure and a function of one name", left: procedure, right: function, want: false},
		{name: "a function and itself", left: function, right: function, want: true},
		{name: "a routine and a function", left: routine, right: function, want: true},
		{name: "a procedure and a routine", left: procedure, right: routine, want: true},
		{name: "a function with no kind and a function", left: schemamodel.Grant{OnRoutine: "x"}, right: function, want: true},
		{
			name:  "a routine and another overload",
			left:  routine,
			right: schemamodel.Grant{OnRoutine: "x", RoutineArguments: "int", RoutineKind: "FUNCTION"},
			want:  false,
		},
		{
			name:  "arguments folded for case and spacing",
			left:  schemamodel.Grant{OnRoutine: "x", RoutineArguments: " UUID ,  Text ", RoutineKind: "ROUTINE"},
			right: schemamodel.Grant{OnRoutine: "x", RoutineArguments: "uuid, text", RoutineKind: "PROCEDURE"},
			want:  true,
		},
		{name: "a routine and a table of its name", left: routine, right: schemamodel.Grant{OnTable: "x"}, want: false},
		{name: "two tables of one name", left: schemamodel.Grant{OnTable: "t"}, right: schemamodel.Grant{OnTable: "t"}, want: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(test.left.SameTarget(test.right), qt.Equals, test.want)
		})
	}
}

// TestValidateRevokedGrants_HappyPath pins the declarations that do not
// contradict each other: a grant and a revoke that differ in role, object,
// privilege or dialect say two different things, and both hold.
func TestValidateRevokedGrants_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		db   *schemamodel.Database
	}{
		{name: "nil", db: nil},
		{
			name: "the wpmgr pair: PUBLIC revoked, the app role granted",
			db: &schemamodel.Database{
				Grants:        []schemamodel.Grant{{Role: "app", Privileges: []string{"EXECUTE"}, OnRoutine: "f", RoutineArguments: "uuid"}},
				RevokedGrants: []schemamodel.Grant{{Role: "PUBLIC", Privileges: []string{"EXECUTE"}, OnRoutine: "f", RoutineArguments: "uuid"}},
			},
		},
		{
			name: "another overload",
			db: &schemamodel.Database{
				Grants:        []schemamodel.Grant{{Role: "app", Privileges: []string{"EXECUTE"}, OnRoutine: "f", RoutineArguments: "uuid"}},
				RevokedGrants: []schemamodel.Grant{{Role: "app", Privileges: []string{"EXECUTE"}, OnRoutine: "f", RoutineArguments: "text"}},
			},
		},
		{
			name: "a function and a procedure of one name",
			db: &schemamodel.Database{
				Grants:        []schemamodel.Grant{{Role: "app", Privileges: []string{"EXECUTE"}, OnRoutine: "x", RoutineKind: "FUNCTION"}},
				RevokedGrants: []schemamodel.Grant{{Role: "app", Privileges: []string{"EXECUTE"}, OnRoutine: "x", RoutineKind: "PROCEDURE"}},
			},
		},
		{
			name: "another privilege on the same table",
			db: &schemamodel.Database{
				Grants:        []schemamodel.Grant{{Role: "app", Privileges: []string{"SELECT"}, OnTable: "t"}},
				RevokedGrants: []schemamodel.Grant{{Role: "app", Privileges: []string{"DELETE"}, OnTable: "t"}},
			},
		},
		{
			// The pair says the role keeps SELECT on t and nothing else, which
			// is what REVOKE ALL followed by GRANT SELECT leaves in a script.
			name: "a privilege granted beside a revoke of ALL",
			db: &schemamodel.Database{
				Grants:        []schemamodel.Grant{{Role: "app", Privileges: []string{"SELECT"}, OnTable: "t"}},
				RevokedGrants: []schemamodel.Grant{{Role: "app", Privileges: []string{"ALL"}, OnTable: "t"}},
			},
		},
		{
			name: "disjoint dialect scopes",
			db: &schemamodel.Database{
				Grants:        []schemamodel.Grant{{Role: "app", Privileges: []string{"SELECT"}, OnTable: "t", Dialects: []string{"postgres"}}},
				RevokedGrants: []schemamodel.Grant{{Role: "app", Privileges: []string{"SELECT"}, OnTable: "t", Dialects: []string{"mysql"}}},
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(schemamodel.ValidateRevokedGrants(test.db), qt.IsNil)
		})
	}
}

// TestValidateRevokedGrants_FailurePath pins the contradictions refused. A
// declarative source has no statement order, so keeping either side would
// drop the other without a word.
func TestValidateRevokedGrants_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		db      *schemamodel.Database
		wantErr string
	}{
		{
			name: "one privilege both granted and revoked",
			db: &schemamodel.Database{
				Grants:        []schemamodel.Grant{{Role: "app", Privileges: []string{"SELECT", "INSERT"}, OnTable: "t"}},
				RevokedGrants: []schemamodel.Grant{{Role: "app", Privileges: []string{"INSERT"}, OnTable: "t"}},
			},
			wantErr: `INSERT on TABLE t is both granted to and revoked from "app"; declare one or the other`,
		},
		{
			name: "a grant of ALL contradicts a revoke of any privilege",
			db: &schemamodel.Database{
				Grants:        []schemamodel.Grant{{Role: "app", Privileges: []string{"ALL"}, OnTable: "t"}},
				RevokedGrants: []schemamodel.Grant{{Role: "app", Privileges: []string{"TRUNCATE"}, OnTable: "t"}},
			},
			wantErr: `TRUNCATE on TABLE t is both granted to and revoked from "app"; declare one or the other`,
		},
		{
			name: "a grant of ALL PRIVILEGES contradicts a revoke of any privilege",
			db: &schemamodel.Database{
				Grants:        []schemamodel.Grant{{Role: "app", Privileges: []string{"all privileges"}, OnTable: "t"}},
				RevokedGrants: []schemamodel.Grant{{Role: "app", Privileges: []string{"truncate"}, OnTable: "t"}},
			},
			wantErr: `TRUNCATE on TABLE t is both granted to and revoked from "app"; declare one or the other`,
		},
		{
			name: "the same routine spelled as a function and a routine",
			db: &schemamodel.Database{
				Grants: []schemamodel.Grant{{
					Role: "PUBLIC", Privileges: []string{"EXECUTE"}, OnRoutine: "f", RoutineArguments: "UUID", RoutineKind: "ROUTINE",
				}},
				RevokedGrants: []schemamodel.Grant{{
					Role: "PUBLIC", Privileges: []string{"EXECUTE"}, OnRoutine: "f", RoutineArguments: "uuid", RoutineKind: "FUNCTION",
				}},
			},
			wantErr: `EXECUTE on FUNCTION f\(uuid\) is both granted to and revoked from "PUBLIC"; declare one or the other`,
		},
		{
			name: "an unscoped grant reaches a scoped revoke",
			db: &schemamodel.Database{
				Grants:        []schemamodel.Grant{{Role: "app", Privileges: []string{"SELECT"}, OnTable: "t"}},
				RevokedGrants: []schemamodel.Grant{{Role: "app", Privileges: []string{"SELECT"}, OnTable: "t", Dialects: []string{"postgres"}}},
			},
			wantErr: `SELECT on TABLE t is both granted to and revoked from "app"; declare one or the other`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(schemamodel.ValidateRevokedGrants(test.db), qt.ErrorMatches, test.wantErr)
		})
	}
}

// TestMerge_RefusesAGrantAnotherSourceRevokes drives the validation through
// [schemamodel.Merge], the path every multi-source Go schema takes, so a
// validation nothing calls cannot pass for one that is in effect.
func TestMerge_RefusesAGrantAnotherSourceRevokes(t *testing.T) {
	c := qt.New(t)
	granted := &schemamodel.Database{Grants: []schemamodel.Grant{{Role: "app", Privileges: []string{"SELECT"}, OnTable: "t"}}}
	revoked := &schemamodel.Database{RevokedGrants: []schemamodel.Grant{{Role: "app", Privileges: []string{"SELECT"}, OnTable: "t"}}}

	merged, err := schemamodel.Merge(granted, revoked)

	c.Assert(err, qt.ErrorMatches, `SELECT on TABLE t is both granted to and revoked from "app"; declare one or the other`)
	c.Assert(merged, qt.IsNil)
}
