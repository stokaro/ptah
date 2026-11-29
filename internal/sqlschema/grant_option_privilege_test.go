package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/sqlschema"
)

// MySQL's own spelling of a grant-option revoke, REVOKE GRANT OPTION ON t,
// names GRANT OPTION as a privilege and takes the option of every privilege
// the role holds on t. A MySQL-family file reads it as a revoke of the option
// on each privilege the file grants there, which keeps the privileges.
func TestRead_GrantOptionPrivilege_HappyPath(t *testing.T) {
	tests := []struct {
		name, source, sql string
		want              []privilege
	}{
		{
			name:   "every privilege the file grants on the table",
			source: platform.MySQL,
			sql:    "GRANT SELECT, INSERT ON t TO r WITH GRANT OPTION;\nREVOKE GRANT OPTION ON t FROM r;",
			want: []privilege{
				{Role: "r", Target: "TABLE t", Privileges: []string{"SELECT"}, OptionRevoked: true},
				{Role: "r", Target: "TABLE t", Privileges: []string{"INSERT"}, OptionRevoked: true},
			},
		},
		{
			name:   "lower case on MariaDB",
			source: platform.MariaDB,
			sql:    "grant select on t to r with grant option;\nrevoke grant option on t from r;",
			want:   []privilege{{Role: "r", Target: "TABLE t", Privileges: []string{"SELECT"}, OptionRevoked: true}},
		},
		{
			name:   "a grant on another table keeps its option",
			source: platform.MySQL,
			sql:    "GRANT SELECT ON t TO r WITH GRANT OPTION;\nGRANT SELECT ON u TO r WITH GRANT OPTION;\nREVOKE GRANT OPTION ON t FROM r;",
			want: []privilege{
				{Role: "r", Target: "TABLE u", Privileges: []string{"SELECT"}, WithOption: true},
				{Role: "r", Target: "TABLE t", Privileges: []string{"SELECT"}, OptionRevoked: true},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(test.sql), test.source)

			c.Assert(err, qt.IsNil)
			c.Assert(privileges(database.Grants), qt.DeepEquals, test.want)
			c.Assert(database.RevokedGrants, qt.HasLen, 0)
		})
	}
}

// GRANT OPTION is a privilege of a REVOKE on the MySQL family alone, and one
// statement cannot take it beside other privileges here. With no grant in the
// file, the revoke has no grant to sit on, as REVOKE GRANT OPTION FOR ALL
// has none.
func TestRead_GrantOptionPrivilege_FailurePath(t *testing.T) {
	tests := []struct {
		name, source, sql, wantErr string
	}{
		{
			name:    "on PostgreSQL",
			source:  platform.Postgres,
			sql:     "GRANT SELECT ON t TO r WITH GRANT OPTION;\nREVOKE GRANT OPTION ON t FROM r;",
			wantErr: `(?s).*expected FOR after REVOKE GRANT OPTION.*`,
		},
		{
			name:    "first in a list",
			source:  platform.MySQL,
			sql:     "GRANT SELECT ON t TO r WITH GRANT OPTION;\nREVOKE GRANT OPTION, SELECT ON t FROM r;",
			wantErr: `(?s).*REVOKE names GRANT OPTION beside other privileges; write REVOKE GRANT OPTION ON \.\.\. FROM \.\.\. as a statement of its own.*`,
		},
		{
			name:    "later in a list",
			source:  platform.MariaDB,
			sql:     "GRANT SELECT ON t TO r WITH GRANT OPTION;\nREVOKE SELECT, GRANT OPTION ON t FROM r;",
			wantErr: `(?s).*REVOKE names GRANT OPTION beside other privileges; write REVOKE GRANT OPTION ON \.\.\. FROM \.\.\. as a statement of its own.*`,
		},
		{
			name:    "with no grant in the file",
			source:  platform.MySQL,
			sql:     "REVOKE GRANT OPTION ON t FROM r;",
			wantErr: "(?s).*REVOKE GRANT OPTION FOR ALL ON TABLE t FROM r names a grant this schema does not make.*",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(test.sql), test.source)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(database.Grants, qt.IsNil)
		})
	}
}
