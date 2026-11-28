package privilegefold_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/google/go-cmp/cmp/cmpopts"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/privilegefold"
)

func grant(role, table string, privileges ...string) schemamodel.Grant {
	return schemamodel.Grant{Role: role, OnTable: table, Privileges: privileges}
}

// optionRevoked is a grant that records a REVOKE GRANT OPTION FOR of its
// privileges.
func optionRevoked(role, table string, privileges ...string) schemamodel.Grant {
	revoked := grant(role, table, privileges...)
	revoked.GrantOptionRevoked = true
	return revoked
}

// grantable is a grant WITH GRANT OPTION.
func grantable(role, table string, privileges ...string) schemamodel.Grant {
	held := grant(role, table, privileges...)
	held.WithOption = true
	return held
}

// onColumn is a grant of privilege on one column of table.
func onColumn(role, table, column, privilege string) schemamodel.Grant {
	return schemamodel.Grant{Role: role, OnTable: table, Columns: []string{column}, Privileges: []string{privilege}}
}

// onRoutine is a grant of privilege on the routine name, named as kind:
// FUNCTION, PROCEDURE or ROUTINE.
func onRoutine(role, kind, name, privilege string) schemamodel.Grant {
	return schemamodel.Grant{Role: role, OnRoutine: name, RoutineKind: kind, Privileges: []string{privilege}}
}

// TestMerge_HappyPath pins the fold of one source onto another as though its
// statements ran later: what src revokes leaves dst's grants, and what src
// grants leaves dst's revoked set.
//
// A folded src that holds a statement on a table and one on its column keeps
// both, as the server keeps the two rows of the script src was folded from:
// a statement on a whole table takes the column statements of its privilege,
// so the column one can only have come after it.
func TestMerge_HappyPath(t *testing.T) {
	tests := []struct {
		name        string
		dst         schemamodel.Database
		src         schemamodel.Database
		wantGrants  []schemamodel.Grant
		wantRevoked []schemamodel.Grant
		wantDenied  []schemamodel.Grant
	}{
		{
			name: "a folded deny on a table and a grant on its column keep both",
			src: schemamodel.Database{
				Grants: []schemamodel.Grant{onColumn("r", "t", "name", "SELECT")}, DeniedGrants: []schemamodel.Grant{grant("r", "t", "SELECT")},
			},
			wantGrants: []schemamodel.Grant{onColumn("r", "t", "name", "SELECT")},
			wantDenied: []schemamodel.Grant{grant("r", "t", "SELECT")},
		},
		{
			name: "a folded grant on a table and a deny on its column keep both",
			src: schemamodel.Database{
				Grants: []schemamodel.Grant{grant("r", "t", "SELECT")}, DeniedGrants: []schemamodel.Grant{onColumn("r", "t", "secret", "SELECT")},
			},
			wantGrants: []schemamodel.Grant{grant("r", "t", "SELECT")},
			wantDenied: []schemamodel.Grant{onColumn("r", "t", "secret", "SELECT")},
		},
		{
			name:       "a later deny on a column keeps an earlier grant on its table",
			dst:        schemamodel.Database{Grants: []schemamodel.Grant{grant("r", "t", "SELECT")}},
			src:        schemamodel.Database{DeniedGrants: []schemamodel.Grant{onColumn("r", "t", "secret", "SELECT")}},
			wantGrants: []schemamodel.Grant{grant("r", "t", "SELECT")},
			wantDenied: []schemamodel.Grant{onColumn("r", "t", "secret", "SELECT")},
		},
		{
			name:       "a later grant on a table takes an earlier deny on its column",
			dst:        schemamodel.Database{DeniedGrants: []schemamodel.Grant{onColumn("r", "t", "secret", "SELECT")}},
			src:        schemamodel.Database{Grants: []schemamodel.Grant{grant("r", "t", "SELECT")}},
			wantGrants: []schemamodel.Grant{grant("r", "t", "SELECT")},
		},
		{
			name:       "a later deny on a table takes an earlier grant on its column",
			dst:        schemamodel.Database{Grants: []schemamodel.Grant{onColumn("r", "t", "name", "SELECT")}},
			src:        schemamodel.Database{DeniedGrants: []schemamodel.Grant{grant("r", "t", "SELECT")}},
			wantDenied: []schemamodel.Grant{grant("r", "t", "SELECT")},
		},
		{
			name:        "a later revoke takes one privilege out of an earlier grant",
			dst:         schemamodel.Database{Grants: []schemamodel.Grant{grant("r", "t", "SELECT", "INSERT")}},
			src:         schemamodel.Database{RevokedGrants: []schemamodel.Grant{grant("r", "t", "INSERT")}},
			wantGrants:  []schemamodel.Grant{grant("r", "t", "SELECT")},
			wantRevoked: []schemamodel.Grant{grant("r", "t", "INSERT")},
		},
		{
			name:       "a later grant takes the privilege out of the revoked set",
			dst:        schemamodel.Database{RevokedGrants: []schemamodel.Grant{grant("r", "t", "SELECT")}},
			src:        schemamodel.Database{Grants: []schemamodel.Grant{grant("r", "t", "SELECT")}},
			wantGrants: []schemamodel.Grant{grant("r", "t", "SELECT")},
		},
		{
			name: "a later GRANT ALL takes every revoked privilege of its grantee on its object",
			dst: schemamodel.Database{RevokedGrants: []schemamodel.Grant{
				grant("r", "t", "SELECT"), grant("r", "t", "DELETE"), grant("other", "t", "SELECT"),
			}},
			src:         schemamodel.Database{Grants: []schemamodel.Grant{grant("r", "t", "ALL")}},
			wantGrants:  []schemamodel.Grant{grant("r", "t", "ALL")},
			wantRevoked: []schemamodel.Grant{grant("other", "t", "SELECT")},
		},
		{
			name: "a later revoke of ALL takes every privilege of its grantee on its object and its columns",
			dst: schemamodel.Database{Grants: []schemamodel.Grant{
				grant("r", "t", "SELECT", "ALTER"),
				{Role: "r", OnTable: "t", Columns: []string{"a"}, Privileges: []string{"UPDATE"}},
				grant("r", "t", "ALL"),
				grant("other", "t", "SELECT"),
				grant("r", "u", "SELECT"),
			}},
			src:         schemamodel.Database{RevokedGrants: []schemamodel.Grant{grant("r", "t", "ALL")}},
			wantGrants:  []schemamodel.Grant{grant("other", "t", "SELECT"), grant("r", "u", "SELECT")},
			wantRevoked: []schemamodel.Grant{grant("r", "t", "ALL")},
		},
		{
			name:        "a later grant of one privilege leaves a revoked ALL in place",
			dst:         schemamodel.Database{RevokedGrants: []schemamodel.Grant{grant("r", "t", "ALL")}},
			src:         schemamodel.Database{Grants: []schemamodel.Grant{grant("r", "t", "SELECT")}},
			wantGrants:  []schemamodel.Grant{grant("r", "t", "SELECT")},
			wantRevoked: []schemamodel.Grant{grant("r", "t", "ALL")},
		},
		{
			name:        "a revoke is recorded once however often it is repeated",
			dst:         schemamodel.Database{RevokedGrants: []schemamodel.Grant{grant("r", "t", "SELECT")}},
			src:         schemamodel.Database{RevokedGrants: []schemamodel.Grant{grant("r", "t", "SELECT")}},
			wantRevoked: []schemamodel.Grant{grant("r", "t", "SELECT")},
		},
		{
			name:        "a revoke naming no privilege is carried as it came",
			src:         schemamodel.Database{RevokedGrants: []schemamodel.Grant{{Role: "r", OnTable: "t"}}},
			wantRevoked: []schemamodel.Grant{{Role: "r", OnTable: "t"}},
		},
		{
			name:       "a later grant with the option gives back a revoked option",
			dst:        schemamodel.Database{Grants: []schemamodel.Grant{optionRevoked("r", "t", "SELECT")}},
			src:        schemamodel.Database{Grants: []schemamodel.Grant{grantable("r", "t", "SELECT")}},
			wantGrants: []schemamodel.Grant{grantable("r", "t", "SELECT")},
		},
		{
			name: "a later grant with the option gives back only the options it names",
			dst: schemamodel.Database{Grants: []schemamodel.Grant{
				optionRevoked("r", "t", "SELECT", "INSERT"), optionRevoked("other", "t", "SELECT"), optionRevoked("r", "u", "SELECT"),
			}},
			src: schemamodel.Database{Grants: []schemamodel.Grant{grantable("r", "t", "SELECT")}},
			wantGrants: []schemamodel.Grant{
				optionRevoked("r", "t", "INSERT"), optionRevoked("other", "t", "SELECT"), optionRevoked("r", "u", "SELECT"),
				grantable("r", "t", "SELECT"),
			},
		},
		{
			name:       "a later GRANT ALL with the option gives back every revoked option on its object",
			dst:        schemamodel.Database{Grants: []schemamodel.Grant{optionRevoked("r", "t", "SELECT", "INSERT")}},
			src:        schemamodel.Database{Grants: []schemamodel.Grant{grantable("r", "t", "ALL")}},
			wantGrants: []schemamodel.Grant{grantable("r", "t", "ALL")},
		},
		{
			name:       "a later grant without the option leaves a revoked option in place",
			dst:        schemamodel.Database{Grants: []schemamodel.Grant{optionRevoked("r", "t", "SELECT")}},
			src:        schemamodel.Database{Grants: []schemamodel.Grant{grant("r", "t", "SELECT")}},
			wantGrants: []schemamodel.Grant{optionRevoked("r", "t", "SELECT"), grant("r", "t", "SELECT")},
		},
		{
			name: "a later revoke on a procedure leaves the grant on the function of its name",
			dst: schemamodel.Database{Grants: []schemamodel.Grant{
				onRoutine("r", "FUNCTION", "x", "EXECUTE"), onRoutine("r", "PROCEDURE", "x", "EXECUTE"),
			}},
			src:         schemamodel.Database{RevokedGrants: []schemamodel.Grant{onRoutine("r", "PROCEDURE", "x", "EXECUTE")}},
			wantGrants:  []schemamodel.Grant{onRoutine("r", "FUNCTION", "x", "EXECUTE")},
			wantRevoked: []schemamodel.Grant{onRoutine("r", "PROCEDURE", "x", "EXECUTE")},
		},
		{
			name:        "a later grant on a function leaves the revoke on the procedure of its name",
			dst:         schemamodel.Database{RevokedGrants: []schemamodel.Grant{onRoutine("r", "PROCEDURE", "x", "EXECUTE")}},
			src:         schemamodel.Database{Grants: []schemamodel.Grant{onRoutine("r", "FUNCTION", "x", "EXECUTE")}},
			wantGrants:  []schemamodel.Grant{onRoutine("r", "FUNCTION", "x", "EXECUTE")},
			wantRevoked: []schemamodel.Grant{onRoutine("r", "PROCEDURE", "x", "EXECUTE")},
		},
		{
			name:        "a later revoke on a routine takes the grant on the function of its name",
			dst:         schemamodel.Database{Grants: []schemamodel.Grant{onRoutine("r", "FUNCTION", "f", "EXECUTE")}},
			src:         schemamodel.Database{RevokedGrants: []schemamodel.Grant{onRoutine("r", "ROUTINE", "f", "EXECUTE")}},
			wantRevoked: []schemamodel.Grant{onRoutine("r", "ROUTINE", "f", "EXECUTE")},
		},
		{
			name: "a revoke on another object or grantee leaves the grant alone",
			dst:  schemamodel.Database{Grants: []schemamodel.Grant{grant("r", "t", "SELECT")}},
			src: schemamodel.Database{RevokedGrants: []schemamodel.Grant{
				grant("r", "u", "SELECT"), grant("other", "t", "SELECT"),
			}},
			wantGrants:  []schemamodel.Grant{grant("r", "t", "SELECT")},
			wantRevoked: []schemamodel.Grant{grant("r", "u", "SELECT"), grant("other", "t", "SELECT")},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			dst := test.dst
			privilegefold.Merge(&dst, &test.src)

			// Empty and nil are one answer here: whether a fold that removed
			// everything leaves a slice behind is not what these rows are about.
			c.Assert(dst.Grants, qt.CmpEquals(cmpopts.EquateEmpty()), test.wantGrants)
			c.Assert(dst.RevokedGrants, qt.CmpEquals(cmpopts.EquateEmpty()), test.wantRevoked)
			c.Assert(dst.DeniedGrants, qt.CmpEquals(cmpopts.EquateEmpty()), test.wantDenied)
		})
	}
}

// TestWithout_LeavesItsInputAlone pins that Without returns a new slice. A
// caller folding one source onto another still holds the first, and a fold
// that rewrote it in place would change a database nobody asked to change.
func TestWithout_LeavesItsInputAlone(t *testing.T) {
	c := qt.New(t)
	grants := []schemamodel.Grant{grant("r", "t", "SELECT", "INSERT")}

	got := privilegefold.Without(grants, "r", schemamodel.Grant{OnTable: "t"}, "INSERT")

	c.Assert(got, qt.DeepEquals, []schemamodel.Grant{grant("r", "t", "SELECT")})
	c.Assert(grants, qt.DeepEquals, []schemamodel.Grant{grant("r", "t", "SELECT", "INSERT")})
}
