package schemamodel_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
)

// TestDeduplicate_RoutineGrantKinds pins that a routine's kind is part of a
// grant's identity when a schema is deduplicated. MySQL and MariaDB keep a
// function and a procedure of one name as two routines, so folding their
// grants drops one the schema declares, and a checkpoint read from a server
// holding both writes one. ROUTINE names either kind, so a grant spelled with
// it and one spelled with the kind it meets are one grant.
func TestDeduplicate_RoutineGrantKinds(t *testing.T) {
	tests := []struct {
		name   string
		grants []schemamodel.Grant
		want   []string
	}{
		{
			name:   "a function and a procedure of one name are two grants",
			grants: []schemamodel.Grant{executeOn("FUNCTION", "x"), executeOn("PROCEDURE", "x")},
			want:   []string{"FUNCTION x()", "PROCEDURE x()"},
		},
		{
			name:   "a grant on a function repeats the grant on the routine of its name",
			grants: []schemamodel.Grant{executeOn("ROUTINE", "f"), executeOn("FUNCTION", "f")},
			want:   []string{"ROUTINE f()"},
		},
		{
			name:   "a grant on a routine repeats the grant on the procedure of its name",
			grants: []schemamodel.Grant{executeOn("PROCEDURE", "p"), executeOn("ROUTINE", "p")},
			want:   []string{"PROCEDURE p()"},
		},
		{
			name:   "a grant spelled twice is one grant",
			grants: []schemamodel.Grant{executeOn("PROCEDURE", "p"), executeOn("procedure", "p")},
			want:   []string{"PROCEDURE p()"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := &schemamodel.Database{
				Grants:        append([]schemamodel.Grant(nil), test.grants...),
				RevokedGrants: append([]schemamodel.Grant(nil), test.grants...),
			}

			schemamodel.Deduplicate(db)

			c.Assert(targetKeys(db.Grants), qt.DeepEquals, test.want)
			c.Assert(targetKeys(db.RevokedGrants), qt.DeepEquals, test.want)
		})
	}
}

// executeOn is a grant of EXECUTE to app on the routine name, named as kind.
func executeOn(kind, name string) schemamodel.Grant {
	return schemamodel.Grant{Role: "app", Privileges: []string{"EXECUTE"}, OnRoutine: name, RoutineKind: kind}
}

// targetKeys is the target key of each grant, in order.
func targetKeys(grants []schemamodel.Grant) []string {
	keys := make([]string, 0, len(grants))
	for _, grant := range grants {
		keys = append(keys, grant.TargetKey())
	}
	return keys
}
