package chgrants_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/chgrants"
)

// TestMissingDrops reads the statements SHOW GRANTS prints, measured on 24.10
// and 26.11 for a user and its enabled roles, and returns the DROP privileges
// no grantee gives on every object of the dev database.
func TestMissingDrops(t *testing.T) {
	all := []string{"DROP TABLE", "DROP VIEW", "DROP DICTIONARY"}
	tests := []struct {
		name     string
		grantees [][]string
		want     []string
	}{
		{
			name:     "no DROP privilege",
			grantees: [][]string{{"GRANT SHOW, SELECT, INSERT, CREATE DATABASE, CREATE TABLE, CREATE VIEW, CREATE DICTIONARY ON ptah_dev.* TO dev"}},
			want:     all,
		},
		{
			name: "each DROP privilege on the database, from a user and its roles",
			grantees: [][]string{
				{"GRANT SHOW, SELECT, INSERT, CREATE TABLE ON ptah_dev.* TO dev", "GRANT dropper TO dev"},
				{"GRANT DROP TABLE, DROP VIEW ON ptah_dev.* TO dropper", "GRANT inner TO dropper"},
				{"GRANT DROP DICTIONARY ON ptah_dev.* TO inner"},
			},
		},
		{name: "DROP on every database", grantees: [][]string{{"GRANT DROP ON *.* TO dev"}}},
		{name: "ALL on every database", grantees: [][]string{{"GRANT ALL ON *.* TO default WITH GRANT OPTION"}}},
		{name: "a database pattern", grantees: [][]string{{"GRANT DROP ON ptah*.* TO dev"}}},
		{name: "a database pattern with a quoted prefix", grantees: [][]string{{"GRANT DROP ON `ptah_`*.* TO dev"}}},
		{name: "a quoted database", grantees: [][]string{{"GRANT DROP TABLE, DROP VIEW, DROP DICTIONARY ON `ptah_dev`.* TO `dev user`"}}},
		{
			name:     "a quoted database named with a star",
			grantees: [][]string{{"GRANT DROP TABLE, DROP VIEW, DROP DICTIONARY ON `ptah*`.* TO dev"}},
			want:     all,
		},
		{name: "a database named star", grantees: [][]string{{"GRANT DROP ON `*`.* TO dev"}}, want: all},
		{name: "a table named star", grantees: [][]string{{"GRANT DROP ON ptah_dev.`*` TO dev"}}, want: all},
		{name: "a table pattern", grantees: [][]string{{"GRANT DROP ON ptah_dev.t* TO dev"}}, want: all},
		{name: "another database", grantees: [][]string{{"GRANT DROP ON other.* TO dev"}}, want: all},
		{
			name:     "one table of the database",
			grantees: [][]string{{"GRANT DROP TABLE ON ptah_dev.t TO dev", "GRANT DROP VIEW, DROP DICTIONARY ON ptah_dev.* TO dev"}},
			want:     []string{"DROP TABLE"},
		},
		{
			name: "a partial revoke on one table",
			grantees: [][]string{{
				"GRANT SHOW, SELECT, INSERT, ALTER, CREATE DATABASE, CREATE TABLE, CREATE VIEW, CREATE DICTIONARY, DROP DATABASE, " +
					"DROP TABLE, DROP VIEW, DROP DICTIONARY, UNDROP TABLE, TRUNCATE, OPTIMIZE ON ptah_dev.* TO dev",
				"REVOKE DROP TABLE ON ptah_dev.t FROM dev",
			}},
			want: []string{"DROP TABLE"},
		},
		{
			name:     "a revoke on a pattern with a quoted prefix",
			grantees: [][]string{{"GRANT DROP ON *.* TO dev", "REVOKE DROP TABLE ON `ptah_`*.* FROM dev"}},
			want:     []string{"DROP TABLE"},
		},
		{
			name:     "a revoke whose object cannot be read takes what it names",
			grantees: [][]string{{"GRANT DROP ON *.* TO dev", "REVOKE DROP VIEW ON pt*ah.* FROM dev"}},
			want:     []string{"DROP VIEW"},
		},
		{
			name:     "a revoke that cannot be read takes every privilege",
			grantees: [][]string{{"GRANT DROP ON *.* TO dev", "REVOKE DROP ON FROM dev"}},
			want:     all,
		},
		{
			name: "a revoke of the grant option leaves the privilege",
			grantees: [][]string{{
				"GRANT DROP ON ptah_dev.* TO dev WITH GRANT OPTION",
				"REVOKE GRANT OPTION FOR DROP TABLE, DROP VIEW ON ptah_dev.* FROM dev",
			}},
		},
		{
			name: "a revoke of the user leaves what a role holds",
			grantees: [][]string{
				{"GRANT DROP ON *.* TO ud", "REVOKE DROP TABLE, DROP VIEW, DROP DICTIONARY ON ptah_dev.* FROM ud", "GRANT rd TO ud"},
				{"GRANT DROP TABLE, DROP VIEW, DROP DICTIONARY ON ptah_dev.* TO rd"},
			},
		},
		{
			name: "two grantees holding a privilege on parts of the database are not combined",
			grantees: [][]string{
				{"GRANT DROP ON ptah_dev.* TO ud", "REVOKE DROP TABLE ON ptah_dev.t FROM ud", "GRANT rd TO ud"},
				{"GRANT DROP TABLE ON ptah_dev.t TO rd"},
			},
			want: []string{"DROP TABLE"},
		},
		{
			name:     "a column list",
			grantees: [][]string{{"GRANT SELECT(x, y), DROP ON ptah_dev.* TO dev"}},
		},
		{
			name:     "a role grant names no privilege",
			grantees: [][]string{{"GRANT `DROP` TO dev"}},
			want:     all,
		},
		{
			name:     "a statement the check cannot read",
			grantees: [][]string{{"GRANT DROP ON TO dev", "SHOW GRANTS"}},
			want:     all,
		},
		{name: "no grantee", want: all},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(chgrants.MissingDrops("ptah_dev", test.grantees), qt.DeepEquals, test.want)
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
