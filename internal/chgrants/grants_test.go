package chgrants_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/chgrants"
)

// TestMissingDrops reads the statements SHOW GRANTS prints, measured on 24.10
// for a user and its enabled roles, and returns the DROP privileges they do
// not give on every object of the dev database.
func TestMissingDrops(t *testing.T) {
	tests := []struct {
		name  string
		lines []string
		want  []string
	}{
		{
			name:  "no DROP privilege",
			lines: []string{"GRANT SHOW, SELECT, INSERT, CREATE DATABASE, CREATE TABLE, CREATE VIEW, CREATE DICTIONARY ON ptah_dev.* TO dev"},
			want:  []string{"DROP TABLE", "DROP VIEW", "DROP DICTIONARY"},
		},
		{
			name: "each DROP privilege on the database, from a user and its roles",
			lines: []string{
				"GRANT SHOW, SELECT, INSERT, CREATE TABLE ON ptah_dev.* TO dev",
				"GRANT dropper TO dev",
				"GRANT DROP TABLE, DROP VIEW ON ptah_dev.* TO dropper",
				"GRANT inner TO dropper",
				"GRANT DROP DICTIONARY ON ptah_dev.* TO inner",
			},
		},
		{name: "DROP on every database", lines: []string{"GRANT DROP ON *.* TO dev"}},
		{name: "ALL on every database", lines: []string{"GRANT ALL ON *.* TO default WITH GRANT OPTION"}},
		{name: "a database pattern", lines: []string{"GRANT DROP ON ptah_*.* TO dev"}},
		{name: "a quoted database", lines: []string{"GRANT DROP TABLE, DROP VIEW, DROP DICTIONARY ON `ptah_dev`.* TO `dev user`"}},
		{
			name:  "another database",
			lines: []string{"GRANT DROP ON other.* TO dev"},
			want:  []string{"DROP TABLE", "DROP VIEW", "DROP DICTIONARY"},
		},
		{
			name:  "one table of the database",
			lines: []string{"GRANT DROP TABLE ON ptah_dev.t TO dev", "GRANT DROP VIEW, DROP DICTIONARY ON ptah_dev.* TO dev"},
			want:  []string{"DROP TABLE"},
		},
		{
			name: "a partial revoke on one table",
			lines: []string{
				"GRANT SHOW, SELECT, INSERT, ALTER, CREATE DATABASE, CREATE TABLE, CREATE VIEW, CREATE DICTIONARY, DROP DATABASE, " +
					"DROP TABLE, DROP VIEW, DROP DICTIONARY, UNDROP TABLE, TRUNCATE, OPTIMIZE ON ptah_dev.* TO dev",
				"REVOKE DROP TABLE ON ptah_dev.t FROM dev",
			},
			want: []string{"DROP TABLE"},
		},
		{
			name:  "a column list",
			lines: []string{"GRANT SELECT(x, y), DROP ON ptah_dev.* TO dev"},
		},
		{
			name:  "a role grant names no privilege",
			lines: []string{"GRANT `DROP` TO dev"},
			want:  []string{"DROP TABLE", "DROP VIEW", "DROP DICTIONARY"},
		},
		{
			name:  "a statement the check cannot read",
			lines: []string{"GRANT DROP ON TO dev", "SHOW GRANTS"},
			want:  []string{"DROP TABLE", "DROP VIEW", "DROP DICTIONARY"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(chgrants.MissingDrops("ptah_dev", test.lines), qt.DeepEquals, test.want)
		})
	}
}

// TestGrantedRoles returns the roles the role grants SHOW GRANTS prints give
// the grantee, and nothing for a privilege grant.
func TestGrantedRoles(t *testing.T) {
	c := qt.New(t)

	roles := chgrants.GrantedRoles([]string{
		"GRANT SHOW, SELECT ON ptah_dev.* TO dev",
		"GRANT dropper, `reader role` TO dev WITH ADMIN OPTION",
		"GRANT dropper TO dev",
		"REVOKE DROP TABLE ON ptah_dev.t FROM dev",
	})

	c.Assert(roles, qt.DeepEquals, []string{"dropper", "reader role"})
}
