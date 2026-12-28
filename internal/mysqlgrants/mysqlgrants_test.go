package mysqlgrants_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/mysqlgrants"
)

// The lines below are what MySQL 8.4 and MariaDB 12.3 printed for accounts given
// these grants, and the answers are what those servers then listed in
// information_schema.

// TestOnDatabase asks what an account holds on every table of database fx.
func TestOnDatabase(t *testing.T) {
	tests := []struct {
		name      string
		lines     []string
		options   mysqlgrants.Options
		database  string
		privilege string
		want      bool
	}{
		{
			name:      "a database-level row",
			lines:     []string{"GRANT USAGE ON *.* TO `a`@`%`", "GRANT SELECT ON `fx`.* TO `a`@`%`"},
			privilege: "SELECT",
			want:      true,
		},
		{
			name:      "a database-level row holds only what it names",
			lines:     []string{"GRANT SELECT ON `fx`.* TO `a`@`%`"},
			privilege: "TRIGGER",
			want:      false,
		},
		{
			name:      "a multi-word privilege",
			lines:     []string{"GRANT SELECT, SHOW VIEW, TRIGGER ON `fx`.* TO `a`@`%`"},
			privilege: "SHOW VIEW",
			want:      true,
		},
		{
			name:      "a row on another database",
			lines:     []string{"GRANT SELECT ON `other`.* TO `a`@`%`"},
			privilege: "SELECT",
			want:      false,
		},
		{
			name:      "a global row",
			lines:     []string{"GRANT SELECT ON *.* TO `a`@`%`"},
			privilege: "SELECT",
			want:      true,
		},
		{
			name:      "ALL PRIVILEGES on the database",
			lines:     []string{"GRANT ALL PRIVILEGES ON `fx`.* TO `a`@`%`"},
			privilege: "TRIGGER",
			want:      true,
		},
		{
			name:      "ALL PRIVILEGES globally, as MariaDB prints it with a password hash",
			lines:     []string{"GRANT ALL PRIVILEGES ON *.* TO `a`@`%` IDENTIFIED BY PASSWORD '*7B844B41A3799185EBF33B603FA8C632E65CA3EF' WITH GRANT OPTION"},
			privilege: "SHOW VIEW",
			want:      true,
		},
		{
			name:      "a dynamic privilege in a list without spaces",
			lines:     []string{"GRANT BACKUP_ADMIN,SHOW_ROUTINE,SYSTEM_USER ON *.* TO `a`@`%`"},
			privilege: "SHOW_ROUTINE",
			want:      true,
		},
		{
			name:      "WITH GRANT OPTION counts as a privilege",
			lines:     []string{"GRANT SELECT ON `fx`.* TO `a`@`%` WITH GRANT OPTION"},
			privilege: "GRANT OPTION",
			want:      true,
		},
		{
			name:      "a table-level row does not hold on the database",
			lines:     []string{"GRANT SELECT ON `fx`.`child` TO `a`@`%`"},
			privilege: "SELECT",
			want:      false,
		},
		{
			name:      "a routine-level row does not hold on the database",
			lines:     []string{"GRANT EXECUTE ON PROCEDURE `fx`.`p_noop` TO `a`@`%`"},
			privilege: "EXECUTE",
			want:      false,
		},
		{
			name:      "a wildcard row that matches",
			lines:     []string{"GRANT SELECT ON `f%`.* TO `a`@`%`"},
			privilege: "SELECT",
			want:      true,
		},
		{
			name:      "a single-character wildcard that matches",
			lines:     []string{"GRANT SELECT ON `f_`.* TO `a`@`%`"},
			privilege: "SELECT",
			want:      true,
		},
		{
			name:      "an escaped underscore is not a wildcard",
			lines:     []string{"GRANT SELECT ON `f\\_x`.* TO `a`@`%`"},
			database:  "fax",
			privilege: "SELECT",
			want:      false,
		},
		{
			name:      "an escaped underscore matches the name it spells, as the container images write it",
			lines:     []string{"GRANT ALL PRIVILEGES ON `ptah\\_test`.* TO `a`@`%`"},
			database:  "ptah_test",
			privilege: "SELECT",
			want:      true,
		},
		{
			name:      "ALL PRIVILEGES through a trailing wildcard",
			lines:     []string{"GRANT USAGE ON *.* TO `a`@`%`", "GRANT ALL PRIVILEGES ON `txa%`.* TO `a`@`%`"},
			database:  "txa",
			privilege: "TRIGGER",
			want:      true,
		},
		{
			name:      "ALL PRIVILEGES through escaped underscores and a trailing wildcard",
			lines:     []string{"GRANT USAGE ON *.* TO `a`@`%`", "GRANT ALL PRIVILEGES ON `ptah\\_rt\\_%`.* TO `a`@`%`"},
			database:  "ptah_rt_x",
			privilege: "TRIGGER",
			want:      true,
		},
		{
			// Measured on MySQL 26.10 and MariaDB 12.3: the server stores what
			// the statement wrote, which matches a literal backslash, and it
			// answers ERROR 1044 for ptah_rt_x.
			name:      "a doubled backslash in a row is a literal backslash",
			lines:     []string{"GRANT ALL PRIVILEGES ON `ptah\\\\_rt\\\\_%`.* TO `a`@`%`"},
			database:  "ptah_rt_x",
			privilege: "TRIGGER",
			want:      false,
		},
		{
			name:      "a name is case-sensitive by default",
			lines:     []string{"GRANT SELECT ON `FX`.* TO `a`@`%`"},
			privilege: "SELECT",
			want:      false,
		},
		{
			name:      "a name folds with lower_case_table_names",
			lines:     []string{"GRANT SELECT ON `FX`.* TO `a`@`%`"},
			options:   mysqlgrants.Options{FoldCase: true},
			privilege: "SELECT",
			want:      true,
		},
		{
			name: "a literal row hides a wildcard row",
			lines: []string{
				"GRANT INSERT ON `fx`.* TO `a`@`%`",
				"GRANT SELECT, EXECUTE, SHOW VIEW, TRIGGER ON `f%`.* TO `a`@`%`",
			},
			privilege: "TRIGGER",
			want:      false,
		},
		{
			name: "the row whose wildcard comes later hides the other",
			lines: []string{
				"GRANT TRIGGER ON `f%`.* TO `a`@`%`",
				"GRANT SELECT ON `fx%`.* TO `a`@`%`",
			},
			privilege: "TRIGGER",
			want:      false,
		},
		{
			name: "the more specific row is the one that holds",
			lines: []string{
				"GRANT TRIGGER ON `f%`.* TO `a`@`%`",
				"GRANT SELECT ON `fx%`.* TO `a`@`%`",
			},
			privilege: "SELECT",
			want:      true,
		},
		{
			name: "rows that rank equal credit only what they share",
			lines: []string{
				"GRANT SELECT ON `f%`.* TO `a`@`%`",
				"GRANT TRIGGER ON `f_`.* TO `a`@`%`",
			},
			privilege: "TRIGGER",
			want:      false,
		},
		{
			name: "a global row adds to a database-level row",
			lines: []string{
				"GRANT TRIGGER ON *.* TO `a`@`%`",
				"GRANT SELECT ON `fx`.* TO `a`@`%`",
			},
			privilege: "TRIGGER",
			want:      true,
		},
		{
			name: "MariaDB adds an active role's rows, each grantee ranked apart",
			lines: []string{
				"GRANT `r`  TO `a`@`%`",
				"GRANT SELECT ON `fx%`.* TO `a`@`%`",
				"GRANT TRIGGER ON `f%`.* TO `r`",
				"SET DEFAULT ROLE `r` FOR `a`@`%`",
			},
			options:   mysqlgrants.Options{MariaDB: true},
			privilege: "TRIGGER",
			want:      true,
		},
		{
			name: "MariaDB looks a role and the roles it inherits up together",
			lines: []string{
				"GRANT `r` TO `a`@`%`",
				"GRANT `r1` TO `r`",
				"GRANT TRIGGER ON `f%`.* TO `r`",
				"GRANT SELECT ON `fx`.* TO `r1`",
			},
			options:   mysqlgrants.Options{MariaDB: true},
			privilege: "TRIGGER",
			want:      false,
		},
		{
			name: "MariaDB applies an underscore pattern over a percent sign",
			lines: []string{
				"GRANT TRIGGER ON `f_`.* TO `a`@`%`",
				"GRANT SELECT ON `f%`.* TO `a`@`%`",
			},
			options:   mysqlgrants.Options{MariaDB: true},
			privilege: "TRIGGER",
			want:      true,
		},
		{
			name: "MariaDB holds what PUBLIC holds",
			lines: []string{
				"GRANT TRIGGER ON `fx`.* TO `a`@`%`",
				"GRANT SELECT ON `fx`.* TO PUBLIC",
			},
			options:   mysqlgrants.Options{MariaDB: true},
			privilege: "SELECT",
			want:      true,
		},
		{
			name: "a role that is not active prints nothing beyond its grant",
			lines: []string{
				"GRANT SELECT ON `fx`.* TO `a`@`%`",
				"GRANT `r`@`%` TO `a`@`%`",
			},
			privilege: "TRIGGER",
			want:      false,
		},
		{
			name: "MySQL merges an active role's literal rows into the account's",
			lines: []string{
				"GRANT SELECT, TRIGGER ON `fx`.* TO `a`@`%`",
				"GRANT `r`@`%` TO `a`@`%`",
			},
			options:   mysqlgrants.Options{ActiveRole: true},
			privilege: "TRIGGER",
			want:      true,
		},
		{
			// Measured on MySQL 8.4: with the role active the server used `f%`,
			// which holds INSERT alone, and listed no trigger.
			name: "with a role active on MySQL, wildcard rows do not rank by specificity",
			lines: []string{
				"GRANT INSERT ON `f%`.* TO `a`@`%`",
				"GRANT SELECT, TRIGGER ON `fx%`.* TO `a`@`%`",
				"GRANT `r`@`%` TO `a`@`%`",
			},
			options:   mysqlgrants.Options{ActiveRole: true},
			privilege: "TRIGGER",
			want:      false,
		},
		{
			name: "with a role granted and not active on MySQL, wildcard rows rank by specificity",
			lines: []string{
				"GRANT INSERT ON `f%`.* TO `a`@`%`",
				"GRANT SELECT, TRIGGER ON `fx%`.* TO `a`@`%`",
				"GRANT `r`@`%` TO `a`@`%`",
			},
			privilege: "TRIGGER",
			want:      true,
		},
		{
			name: "with a role active on MySQL, a literal row still wins",
			lines: []string{
				"GRANT TRIGGER ON `fx`.* TO `a`@`%`",
				"GRANT SELECT ON `f%`.* TO `a`@`%`",
				"GRANT `r`@`%` TO `a`@`%`",
			},
			options:   mysqlgrants.Options{ActiveRole: true},
			privilege: "SELECT",
			want:      false,
		},
		{
			// Measured on MySQL 8.4.13 and 26.10.0: the account reads qabc
			// with SET ROLE NONE and is refused it with its role active.
			name: "with a role granted and not active on MySQL, a row the account's lookup applies",
			lines: []string{
				"GRANT SELECT ON `qa\\bc`.* TO `a`@`%`",
				"GRANT `r`@`%` TO `a`@`%`",
			},
			database:  "qabc",
			privilege: "SELECT",
			want:      true,
		},
		{
			name:      "with a role active on MySQL, a row only the account's lookup applies",
			lines:     []string{"GRANT SELECT ON `qa\\bc`.* TO `a`@`%`", "GRANT `r`@`%` TO `a`@`%`"},
			options:   mysqlgrants.Options{ActiveRole: true},
			database:  "qabc",
			privilege: "SELECT",
			want:      false,
		},
		{
			// Measured on MySQL 8.4.13 and 26.10.0 with partial_revokes ON:
			// an account holding the row itself does not read x_y, and with a
			// role holding it active SHOW GRANTS prints the row as the
			// account's and the session reads x_y.
			name:      "with partial_revokes on and a role active, a row only the role's lookup applies",
			lines:     []string{"GRANT SELECT ON `X_Y`.* TO `a`@`%`", "GRANT `r`@`%` TO `a`@`%`"},
			options:   mysqlgrants.Options{LiteralDatabaseNames: true, ActiveRole: true},
			database:  "x_y",
			privilege: "SELECT",
			want:      true,
		},
		{
			name:      "with partial_revokes on and no role active, a row only the role's lookup applies",
			lines:     []string{"GRANT SELECT ON `X_Y`.* TO `a`@`%`", "GRANT `r`@`%` TO `a`@`%`"},
			options:   mysqlgrants.Options{LiteralDatabaseNames: true},
			database:  "x_y",
			privilege: "SELECT",
			want:      false,
		},
		{
			name:      "with partial_revokes on, a wildcard is an ordinary character",
			lines:     []string{"GRANT TRIGGER ON `f%`.* TO `a`@`%`"},
			options:   mysqlgrants.Options{LiteralDatabaseNames: true},
			privilege: "TRIGGER",
			want:      false,
		},
		{
			name: "a partial revoke takes a global privilege away on one database",
			lines: []string{
				"GRANT SELECT, SHOW VIEW, TRIGGER ON *.* TO `a`@`%`",
				"REVOKE TRIGGER ON `fx`.* FROM `a`@`%`",
			},
			options:   mysqlgrants.Options{LiteralDatabaseNames: true},
			privilege: "TRIGGER",
			want:      false,
		},
		{
			name: "a partial revoke leaves the rest of the global row",
			lines: []string{
				"GRANT SELECT, SHOW VIEW, TRIGGER ON *.* TO `a`@`%`",
				"REVOKE TRIGGER ON `fx`.* FROM `a`@`%`",
			},
			options:   mysqlgrants.Options{LiteralDatabaseNames: true},
			privilege: "SELECT",
			want:      true,
		},
		{
			name: "a partial revoke on another database takes nothing here",
			lines: []string{
				"GRANT TRIGGER ON *.* TO `a`@`%`",
				"REVOKE TRIGGER ON `other`.* FROM `a`@`%`",
			},
			options:   mysqlgrants.Options{LiteralDatabaseNames: true},
			privilege: "TRIGGER",
			want:      true,
		},
		{
			name:      "ANSI_QUOTES spells identifiers in double quotes",
			lines:     []string{`GRANT SELECT ON "fx".* TO "a"@"%"`},
			privilege: "SELECT",
			want:      true,
		},
		{
			name:      "a privilege on columns does not hold on the table or above",
			lines:     []string{"GRANT SELECT (`id`), INSERT ON `fx`.* TO `a`@`%`"},
			privilege: "SELECT",
			want:      false,
		},
		{
			name:      "the privilege beside one on columns does hold",
			lines:     []string{"GRANT SELECT (`id`, `name`), INSERT ON `fx`.* TO `a`@`%`"},
			privilege: "INSERT",
			want:      true,
		},
		{
			name:      "a proxy grant holds nothing",
			lines:     []string{"GRANT PROXY ON ''@'%' TO 'root'@'localhost' WITH GRANT OPTION"},
			privilege: "PROXY",
			want:      false,
		},
		{
			name:      "a line that is no grant holds nothing",
			lines:     []string{"SET DEFAULT ROLE `r` FOR `a`@`%`", "", "GRANT", "GRANT SELECT", "GRANT SELECT ON", "GRANT SELECT ON `fx`", "GRANT SELECT ON `fx`.*"},
			privilege: "SELECT",
			want:      false,
		},
		{
			name:      "a database whose name holds a dot",
			lines:     []string{"GRANT SELECT ON `f.x`.* TO `a`@`%`"},
			database:  "f.x",
			privilege: "SELECT",
			want:      true,
		},
		{
			name:      "a database whose name holds a backtick",
			lines:     []string{"GRANT SELECT ON `f``x`.* TO `a`@`%`"},
			database:  "f`x",
			privilege: "SELECT",
			want:      true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			grants := mysqlgrants.Parse(test.lines, test.options)
			c.Assert(grants.OnDatabase(databaseOr(test.database, "fx")).Holds(test.privilege), qt.Equals, test.want)
		})
	}
}

// databaseOr is the row's database, or the one most rows ask about.
func databaseOr(database, fallback string) string {
	if database == "" {
		return fallback
	}
	return database
}

// TestLikeSemantics holds the database-level pattern to the server's LIKE over a
// grid of patterns and names, including the ones a greedy match gets wrong.
func TestLikeSemantics(t *testing.T) {
	tests := []struct {
		pattern string
		name    string
		want    bool
	}{
		{pattern: "fx", name: "fx", want: true},
		{pattern: "fx", name: "fxy", want: false},
		{pattern: "fx", name: "f", want: false},
		{pattern: "%", name: "anything", want: true},
		{pattern: "%", name: "", want: true},
		{pattern: "_", name: "a", want: true},
		{pattern: "_", name: "ab", want: false},
		{pattern: "f%x", name: "fx", want: true},
		{pattern: "f%x", name: "faaax", want: true},
		{pattern: "f%x", name: "faaay", want: false},
		{pattern: "%x%y", name: "axbxcy", want: true},
		{pattern: "%x%y", name: "axbxc", want: false},
		{pattern: "a_c", name: "abc", want: true},
		{pattern: "a_c", name: "ac", want: false},
		{pattern: `a\_c`, name: "a_c", want: true},
		{pattern: `a\_c`, name: "abc", want: false},
		{pattern: `a\%c`, name: "a%c", want: true},
		{pattern: `a\%c`, name: "aXc", want: false},
		{pattern: `a\\c`, name: `a\c`, want: true},
		{pattern: `ab%\`, name: `abx\`, want: true},
		{pattern: `ab%\`, name: "abxy", want: false},
		{pattern: `a\`, name: `a\`, want: true},
		{pattern: `ptah\_rt\_%`, name: "ptah_rt_x", want: true},
		{pattern: `ptah\_rt\_%`, name: "ptahXrt_x", want: false},
		{pattern: "ab%%", name: "ab", want: true},
		{pattern: "abc", name: "ab", want: false},
	}

	for _, test := range tests {
		t.Run(test.pattern+" "+test.name, func(t *testing.T) {
			c := qt.New(t)
			grants := mysqlgrants.Parse([]string{"GRANT SELECT ON `" + test.pattern + "`.* TO `a`@`%`"}, mysqlgrants.Options{})
			c.Assert(grants.OnDatabase(test.name).Holds("SELECT"), qt.Equals, test.want)
		})
	}
}

// TestOnTable asks what an account holds on one table, at any level.
func TestOnTable(t *testing.T) {
	tests := []struct {
		name      string
		lines     []string
		options   mysqlgrants.Options
		table     string
		privilege string
		want      bool
	}{
		{
			name:      "a row on the table",
			lines:     []string{"GRANT TRIGGER ON `fx`.`child` TO `a`@`%`"},
			table:     "child",
			privilege: "TRIGGER",
			want:      true,
		},
		{
			name:      "a row on another table",
			lines:     []string{"GRANT TRIGGER ON `fx`.`child` TO `a`@`%`"},
			table:     "parent",
			privilege: "TRIGGER",
			want:      false,
		},
		{
			name:      "a row on the database",
			lines:     []string{"GRANT TRIGGER ON `fx`.* TO `a`@`%`"},
			table:     "parent",
			privilege: "TRIGGER",
			want:      true,
		},
		{
			name:      "a row on a table of another database",
			lines:     []string{"GRANT TRIGGER ON `other`.`child` TO `a`@`%`"},
			table:     "child",
			privilege: "TRIGGER",
			want:      false,
		},
		{
			name:      "ALL PRIVILEGES on the table",
			lines:     []string{"GRANT ALL PRIVILEGES ON `fx`.`child` TO `a`@`%`"},
			table:     "child",
			privilege: "TRIGGER",
			want:      true,
		},
		{
			name:      "a table name folds with lower_case_table_names",
			lines:     []string{"GRANT TRIGGER ON `fx`.`Child` TO `a`@`%`"},
			options:   mysqlgrants.Options{FoldCase: true},
			table:     "child",
			privilege: "TRIGGER",
			want:      true,
		},
		{
			name:      "a table name is not a pattern",
			lines:     []string{"GRANT TRIGGER ON `fx`.`c_ild` TO `a`@`%`"},
			table:     "child",
			privilege: "TRIGGER",
			want:      false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			grants := mysqlgrants.Parse(test.lines, test.options)
			c.Assert(grants.OnTable("fx", test.table).Holds(test.privilege), qt.Equals, test.want)
		})
	}
}

// TestGlobal separates what holds on every database from what holds on one.
func TestGlobal(t *testing.T) {
	tests := []struct {
		name      string
		lines     []string
		database  string
		privilege string
		want      bool
	}{
		{
			name:      "a global row",
			lines:     []string{"GRANT SHOW_ROUTINE ON *.* TO `a`@`%`"},
			privilege: "SHOW_ROUTINE",
			want:      true,
		},
		{
			name:      "ALL PRIVILEGES on a database is not global",
			lines:     []string{"GRANT ALL PRIVILEGES ON `fx`.* TO `a`@`%`"},
			privilege: "SHOW_ROUTINE",
			want:      false,
		},
		{
			name: "a partial revoke on the database asked about",
			lines: []string{
				"GRANT SELECT ON *.* TO `a`@`%`",
				"REVOKE SELECT ON `fx`.* FROM `a`@`%`",
			},
			database:  "fx",
			privilege: "SELECT",
			want:      false,
		},
		{
			name: "a partial revoke when no one database is asked about",
			lines: []string{
				"GRANT SELECT ON *.* TO `a`@`%`",
				"REVOKE SELECT ON `fx`.* FROM `a`@`%`",
			},
			privilege: "SELECT",
			want:      true,
		},
		{
			name: "a partial revoke of ALL PRIVILEGES",
			lines: []string{
				"GRANT ALL PRIVILEGES ON *.* TO `a`@`%`",
				"REVOKE ALL PRIVILEGES ON `fx`.* FROM `a`@`%`",
			},
			database:  "fx",
			privilege: "SELECT",
			want:      false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			grants := mysqlgrants.Parse(test.lines, mysqlgrants.Options{})
			c.Assert(grants.Global(test.database).Holds(test.privilege), qt.Equals, test.want)
		})
	}
}

// FuzzParse holds the parser to reading any line without a panic: the lines come
// from a server, and a shape it has not met must grant nothing rather than stop
// the read.
func FuzzParse(f *testing.F) {
	f.Add("GRANT SELECT (`id`), INSERT ON `fx`.`t` TO `a`@`%` WITH GRANT OPTION")
	f.Add("REVOKE ALL PRIVILEGES ON `fx`.* FROM 'a'@'%'")
	f.Add("GRANT `r`@`%`,`s`@`%` TO `a`@`%`")
	f.Add("GRANT EXECUTE ON PROCEDURE `fx`.`p` TO `a`@`%`")
	f.Add("GRANT SELECT ON \"f\"\"x\".* TO \"a\"")
	f.Add("GRANT ( ON")
	f.Fuzz(func(_ *testing.T, line string) {
		grants := mysqlgrants.Parse([]string{line}, mysqlgrants.Options{})
		_ = grants.OnTable("fx", "t").Holds("SELECT")
	})
}

// TestGrantable asks whether an account may grant EXECUTE and ALTER ROUTINE
// on the routines of database fx onward. The grant option is what a row
// prints WITH GRANT OPTION, at the database or above it; ALL PRIVILEGES does
// not carry it.
func TestGrantable(t *testing.T) {
	tests := []struct {
		name  string
		lines []string
		names []string
		want  bool
	}{
		{
			name:  "both privileges on the database with the grant option",
			lines: []string{"GRANT EXECUTE, ALTER ROUTINE ON `fx`.* TO `a`@`%` WITH GRANT OPTION"},
			names: []string{"EXECUTE", "ALTER ROUTINE"},
			want:  true,
		},
		{
			name:  "ALL PRIVILEGES on the database without the grant option",
			lines: []string{"GRANT ALL PRIVILEGES ON `fx`.* TO `a`@`%`"},
			names: []string{"EXECUTE"},
			want:  false,
		},
		{
			name:  "ALL PRIVILEGES on the database with the grant option",
			lines: []string{"GRANT ALL PRIVILEGES ON `fx`.* TO `a`@`%` WITH GRANT OPTION"},
			names: []string{"EXECUTE", "ALTER ROUTINE"},
			want:  true,
		},
		{
			name:  "the grant option on every database and the privilege on this one",
			lines: []string{"GRANT USAGE ON *.* TO `a`@`%` WITH GRANT OPTION", "GRANT EXECUTE ON `fx`.* TO `a`@`%`"},
			names: []string{"EXECUTE"},
			want:  true,
		},
		{
			name:  "one privilege of two",
			lines: []string{"GRANT EXECUTE ON `fx`.* TO `a`@`%` WITH GRANT OPTION"},
			names: []string{"EXECUTE", "ALTER ROUTINE"},
			want:  false,
		},
		{
			name:  "the grant option alone",
			lines: []string{"GRANT SELECT ON `fx`.* TO `a`@`%` WITH GRANT OPTION"},
			want:  true,
		},
		{
			name:  "the grant option on another database",
			lines: []string{"GRANT EXECUTE ON `fy`.* TO `a`@`%` WITH GRANT OPTION", "GRANT EXECUTE ON `fx`.* TO `a`@`%`"},
			names: []string{"EXECUTE"},
			want:  false,
		},
		{
			name:  "a routine-level row, which the DROP of the routine takes",
			lines: []string{"GRANT EXECUTE, ALTER ROUTINE ON PROCEDURE `fx`.`p` TO `a`@`%` WITH GRANT OPTION"},
			names: []string{"EXECUTE"},
			want:  false,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			grants := mysqlgrants.Parse(test.lines, mysqlgrants.Options{})

			c.Assert(grants.OnDatabase("fx").Grantable(test.names...), qt.Equals, test.want)
		})
	}
}

// TestOptions_MatchesDatabase applies a database-level row to a database name
// as the server's privilege check does: `_` is one byte, so two of them match
// a two-byte letter and one does not, and a backslash takes the next byte
// literally, so an escaped wildcard matches only itself, and one that ends the
// pattern is the byte itself.
func TestOptions_MatchesDatabase(t *testing.T) {
	tests := []struct {
		name    string
		options mysqlgrants.Options
		pattern string
		db      string
		want    bool
	}{
		{name: "a percent sign", pattern: "cs%", db: "cs1", want: true},
		{name: "an underscore", pattern: "c_1", db: "cs1", want: true},
		{name: "two underscores over a two-byte letter", pattern: "nx__d", db: "nxéd", want: true},
		{name: "one underscore over a two-byte letter", pattern: "nx_d", db: "nxéd"},
		{name: "an escaped underscore", pattern: `ab\_c`, db: "ab_c", want: true},
		{name: "an escaped underscore over another letter", pattern: `ab\_c`, db: "abxc"},
		{name: "an escaped percent sign over an underscore", pattern: `ab\%c`, db: "ab_c"},
		{name: "an escaped percent sign over itself", pattern: `ab\%c`, db: "ab%c", want: true},
		{name: "an escaped backslash", pattern: `ab\\c`, db: `ab\c`, want: true},
		{name: "a trailing backslash", pattern: `ab%\`, db: `abx\`, want: true},
		{name: "a trailing backslash over another byte", pattern: `ab%\`, db: "abxy"},
		{name: "another case", pattern: "WC%", db: "wc1"},
		{name: "another case, folded", options: mysqlgrants.Options{FoldCase: true}, pattern: "WC%", db: "wc1", want: true},
		{name: "a letter the server lowers, folded", options: mysqlgrants.Options{FoldCase: true}, pattern: "MN_Y_İ%", db: "mn_y_i1", want: true},
		{name: "a capital the server keeps, folded", options: mysqlgrants.Options{FoldCase: true}, pattern: "MN_Y_ẞ%", db: "mn_y_ß1"},
		{name: "a literal name", options: mysqlgrants.Options{LiteralDatabaseNames: true}, pattern: "cs%", db: "cs1"},
		{name: "a literal name over itself", options: mysqlgrants.Options{LiteralDatabaseNames: true}, pattern: "cs%", db: "cs%", want: true},
		{
			name:    "a literal name in another case, folded",
			options: mysqlgrants.Options{LiteralDatabaseNames: true, FoldCase: true}, pattern: "CS%", db: "cs%", want: true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(test.options.MatchesDatabase(test.pattern, test.db), qt.Equals, test.want)
		})
	}
}

func TestGrantable_OverlappingDatabaseGrants(t *testing.T) {
	tests := []struct {
		name, first, second string
		want                bool
	}{
		{"first lacks option", "GRANT ALL PRIVILEGES ON `qa%`.* TO `a`@`%`", "GRANT EXECUTE ON `qa_`.* TO `a`@`%` WITH GRANT OPTION", false},
		{"second lacks option", "GRANT EXECUTE ON `qa_`.* TO `a`@`%` WITH GRANT OPTION", "GRANT ALL PRIVILEGES ON `qa%`.* TO `a`@`%`", false},
		{"both hold all", "GRANT ALL PRIVILEGES ON `qa%`.* TO `a`@`%`", "GRANT ALL PRIVILEGES ON `qa_`.* TO `a`@`%` WITH GRANT OPTION", false},
		{"both grantable", "GRANT ALL PRIVILEGES ON `qa%`.* TO `a`@`%` WITH GRANT OPTION", "GRANT EXECUTE ON `qa_`.* TO `a`@`%` WITH GRANT OPTION", true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			held := mysqlgrants.Parse([]string{test.first, test.second}, mysqlgrants.Options{}).OnDatabase("qac")
			c.Assert(held.Holds("EXECUTE"), qt.IsTrue)
			c.Assert(held.Grantable("EXECUTE"), qt.Equals, test.want)
		})
	}
}

func TestLiteralDatabasePattern(t *testing.T) {
	c := qt.New(t)
	pattern := mysqlgrants.DatabasePattern(`a_b%c\d`)
	c.Assert(pattern, qt.Equals, `a\_b\%c\\d`)
	options := mysqlgrants.Options{}
	c.Assert(options.MatchesDatabase(pattern, `a_b%c\d`), qt.IsTrue)
	c.Assert(options.MatchesDatabase(pattern, `axb%c\d`), qt.IsFalse)
}
