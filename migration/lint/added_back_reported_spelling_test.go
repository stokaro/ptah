package lint_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/migration/lint"
)

// keyOfC is a foreign key fk_c_p of c to p(id) as a live read reports it,
// with its schema and actions given.
func keyOfC(schema, onDelete, onUpdate string) lintext.BaselineConstraint {
	return lintext.BaselineConstraint{
		Version: 2, Schema: schema, Table: "c", Name: "fk_c_p", Kind: lintext.BaselineForeignKey, Columns: []string{"p_id"},
		ForeignSchema: schema, ForeignTable: "p", ForeignColumns: []string{"id"}, OnDelete: onDelete, OnUpdate: onUpdate,
	}
}

// checkOfC is a CHECK ck_c of c as a live MySQL-family read reports it.
func checkOfC(condition string) lintext.BaselineConstraint {
	return lintext.BaselineConstraint{Version: 2, Table: "c", Name: "ck_c", Kind: lintext.BaselineCheck, Check: condition}
}

const (
	// keyAddedBack drops fk_c_p, adds a column and adds the key back with
	// no action.
	keyAddedBack = "ALTER TABLE c DROP CONSTRAINT fk_c_p;\nALTER TABLE c ADD COLUMN note int;\n" +
		"ALTER TABLE c ADD CONSTRAINT fk_c_p FOREIGN KEY (p_id) REFERENCES p (id);"
	// checkDrop drops ck_c and adds a column; a test appends the add-back.
	checkDrop = "ALTER TABLE c DROP CONSTRAINT ck_c;\nALTER TABLE c ADD COLUMN note int;\n"
)

// TestAnalyzeFS_AddedBackAsTheServerReportsIt_HappyPath pins add-backs that
// restore a constraint a live read reports in another spelling than the file
// writes. MariaDB reports a key declared without an action as RESTRICT, which
// means NO ACTION on the MySQL family; MySQL and MariaDB report each column
// of a CHECK in backticks, measured on MySQL 8.4 and MariaDB 11.4 as
// (`p_id` > 0) and `p_id` > 0 for CHECK (p_id > 0).
func TestAnalyzeFS_AddedBackAsTheServerReportsIt_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		options lint.Options
		sql     string
	}{
		{
			name:    "a MariaDB key read as RESTRICT, added back without an action",
			options: targetIn("mariadb", "", keyOfC("", "RESTRICT", "RESTRICT")),
			sql:     keyAddedBack,
		},
		{
			name:    "a MySQL key read as NO ACTION, added back with RESTRICT",
			options: targetIn("mysql", "", keyOfC("", "NO ACTION", "NO ACTION")),
			sql: "ALTER TABLE c DROP CONSTRAINT fk_c_p;\n" +
				"ALTER TABLE c ADD CONSTRAINT fk_c_p FOREIGN KEY (p_id) REFERENCES p (id) ON DELETE RESTRICT ON UPDATE RESTRICT;",
		},
		{
			name:    "a PostgreSQL key read without an action, added back without one",
			options: targetIn("postgres", "public", keyOfC("public", "NO ACTION", "NO ACTION"), publicKeyOfP),
			sql:     keyAddedBack,
		},
		{
			name:    "a MySQL CHECK read in backticks and parentheses",
			options: targetIn("mysql", "", checkOfC("(`p_id` > 0)")),
			sql:     checkDrop + "ALTER TABLE c ADD CONSTRAINT ck_c CHECK (p_id > 0);",
		},
		{
			name:    "a MariaDB CHECK read in backticks",
			options: targetIn("mariadb", "", checkOfC("`p_id` > 0")),
			sql:     checkDrop + "ALTER TABLE c ADD CONSTRAINT ck_c CHECK (p_id > 0);",
		},
		{
			name:    "a CHECK added back in backticks",
			options: targetIn("mariadb", "", checkOfC("`p_id` > 0")),
			sql:     checkDrop + "ALTER TABLE c ADD CONSTRAINT ck_c CHECK (`p_id` > 0);",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := analyzeAddedBackOptions(c, test.sql, test.options)

			c.Assert(got, qt.IsNil)
		})
	}
}

// TestAnalyzeFS_AddedBackAsTheServerReportsIt_FailurePath pins the spellings
// that stay apart: RESTRICT on PostgreSQL, which checks it at another time
// than NO ACTION, another column, a backtick inside a string literal, and a
// name that needs its backticks.
func TestAnalyzeFS_AddedBackAsTheServerReportsIt_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		options lint.Options
		sql     string
	}{
		{
			name:    "a PostgreSQL key read as RESTRICT, added back without an action",
			options: targetIn("postgres", "public", keyOfC("public", "RESTRICT", "NO ACTION"), publicKeyOfP),
			sql:     keyAddedBack,
		},
		{
			name:    "a CHECK on another column",
			options: targetIn("mysql", "", checkOfC("(`q_id` > 0)")),
			sql:     checkDrop + "ALTER TABLE c ADD CONSTRAINT ck_c CHECK (p_id > 0);",
		},
		{
			name:    "a backtick inside a string literal",
			options: targetIn("mysql", "", checkOfC("(`p_id` <> '`x`')")),
			sql:     checkDrop + "ALTER TABLE c ADD CONSTRAINT ck_c CHECK (p_id <> 'x');",
		},
		{
			name:    "a name that needs its backticks",
			options: targetIn("mariadb", "", checkOfC("`1e1` > 0")),
			sql:     checkDrop + "ALTER TABLE c ADD CONSTRAINT ck_c CHECK (1e1 > 0);",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := analyzeAddedBackOptions(c, test.sql, test.options)

			c.Assert(got, qt.DeepEquals, []string{"integrity/drop-untyped-constraint"})
		})
	}
}
