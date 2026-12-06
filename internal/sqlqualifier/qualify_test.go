package sqlqualifier_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlqualifier"
)

// TestQualifiedViewBody_HappyPath pins the relations a view body reads by a
// bare name, which a session with no database selected refuses with Error
// 1046, and the names that are not relations of the database and stay as
// written. Every qualified body was created on MySQL 26.10 and MariaDB 12.3
// with no database selected, and every kept name is one those servers accept
// there unqualified.
func TestQualifiedViewBody_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		{name: "a bare table", body: "SELECT id FROM t", want: "SELECT id FROM `app`.t"},
		{name: "a quoted table", body: "SELECT id FROM `t` AS x", want: "SELECT id FROM `app`.`t` AS x"},
		{
			name: "a join and a subquery", body: "SELECT t.id FROM t JOIN u ON t.id = u.id WHERE t.id IN (SELECT id FROM w)",
			want: "SELECT t.id FROM `app`.t JOIN `app`.u ON t.id = u.id WHERE t.id IN (SELECT id FROM `app`.w)",
		},
		{name: "a comma join", body: "SELECT 1 FROM t, u", want: "SELECT 1 FROM `app`.t, `app`.u"},
		{name: "a table of another database", body: "SELECT id FROM other.t", want: "SELECT id FROM other.t"},
		{
			name: "a common table expression",
			body: "WITH c AS (SELECT id FROM t), d (x) AS (SELECT 1) SELECT c.id FROM c JOIN d ON c.id = d.x",
			want: "WITH c AS (SELECT id FROM `app`.t), d (x) AS (SELECT 1) SELECT c.id FROM c JOIN d ON c.id = d.x",
		},
		{name: "DUAL", body: "SELECT 1 AS a FROM DUAL", want: "SELECT 1 AS a FROM DUAL"},
		{name: "a quoted dual", body: "SELECT 1 AS a FROM `dual`", want: "SELECT 1 AS a FROM `app`.`dual`"},
		{
			name: "a table function", body: "SELECT j.x FROM JSON_TABLE('[1]', '$[*]' COLUMNS (x int PATH '$')) AS j",
			want: "SELECT j.x FROM JSON_TABLE('[1]', '$[*]' COLUMNS (x int PATH '$')) AS j",
		},
		{name: "a string naming a table", body: "SELECT 'FROM t' AS a FROM t", want: "SELECT 'FROM t' AS a FROM `app`.t"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlqualifier.QualifiedViewBody(test.body, "mysql", "app"), qt.Equals, test.want)
		})
	}
}

// TestQualifiedViewBody_KeepsABodyWithNoDatabase pins that a statement for one
// database, whose session selects it, keeps its body as declared.
func TestQualifiedViewBody_KeepsABodyWithNoDatabase(t *testing.T) {
	c := qt.New(t)
	c.Assert(sqlqualifier.QualifiedViewBody("SELECT id FROM t", "mysql", ""), qt.Equals, "SELECT id FROM t")
}

// TestQualifiedSequences_HappyPath pins the sequences a MariaDB default reads
// by a bare name, which a session with no database selected refuses with
// Error 1046, and the names that stay as written.
func TestQualifiedSequences_HappyPath(t *testing.T) {
	tests := []struct {
		name       string
		expression string
		want       string
	}{
		{name: "nextval", expression: "NEXTVAL(s)", want: "NEXTVAL(`app`.s)"},
		{name: "lastval and setval", expression: "lastval(`s`) + setval(s, 5)", want: "lastval(`app`.`s`) + setval(`app`.s, 5)"},
		{name: "next value for", expression: "NEXT VALUE FOR s", want: "NEXT VALUE FOR `app`.s"},
		{name: "previous value for", expression: "PREVIOUS VALUE FOR s", want: "PREVIOUS VALUE FOR `app`.s"},
		{name: "a sequence of another database", expression: "NEXTVAL(other.s)", want: "NEXTVAL(other.s)"},
		{name: "no sequence", expression: "COALESCE(a, 1)", want: "COALESCE(a, 1)"},
		{name: "a string naming a sequence", expression: "CONCAT('NEXTVAL(s)', 'x')", want: "CONCAT('NEXTVAL(s)', 'x')"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlqualifier.QualifiedSequences(test.expression, "mariadb", "app"), qt.Equals, test.want)
		})
	}
}
