package chnamedcollection_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/chnamedcollection"
)

func lookup(values map[string]string) func(string) (string, bool) {
	return func(name string) (string, bool) {
		value, found := values[name]
		return value, found
	}
}

func TestVariable(t *testing.T) {
	c := qt.New(t)
	c.Assert(chnamedcollection.Variable("prod-db", "access key"), qt.Equals, "PTAH_SECRET_COLLECTION_PROD_DB_ACCESS_KEY")
}

func TestExpand_HappyPath(t *testing.T) {
	values := lookup(map[string]string{"PTAH_SECRET_A": `it's \1`, "PTAH_SECRET_B": "b"})
	tests := []struct{ name, statement, want string }{
		{
			name:      "every value of a creation",
			statement: "CREATE NAMED COLLECTION c AS a = $PTAH_SECRET_A NOT OVERRIDABLE, b = $PTAH_SECRET_B, k = 'kept'",
			want:      `CREATE NAMED COLLECTION c AS a = 'it\'s \\1' NOT OVERRIDABLE, b = 'b', k = 'kept'`,
		},
		{
			name:      "a change among other statements",
			statement: "SELECT 1; ALTER NAMED COLLECTION c ON CLUSTER x SET b = $PTAH_SECRET_B DELETE d",
			want:      "SELECT 1; ALTER NAMED COLLECTION c ON CLUSTER x SET b = 'b' DELETE d",
		},
		{name: "a replacement", statement: "CREATE OR REPLACE NAMED COLLECTION c AS b = $PTAH_SECRET_B", want: "CREATE OR REPLACE NAMED COLLECTION c AS b = 'b'"},
		{name: "no reference", statement: "CREATE TABLE t (a String DEFAULT '$x')", want: "CREATE TABLE t (a String DEFAULT '$x')"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := chnamedcollection.Expand(test.statement, values)
			c.Assert(err, qt.IsNil)
			c.Assert(got.Text, qt.Equals, test.want)
		})
	}
}

// A reference reaches the server only as the value of a key, and a statement
// with one that would reach anything else is not sent.
func TestExpand_FailurePath(t *testing.T) {
	values := lookup(map[string]string{"PTAH_SECRET_A": "hunter2"})
	tests := []struct{ name, statement, want string }{
		{name: "another statement", statement: "SELECT $PTAH_SECRET_A", want: `a PTAH_SECRET_ variable stands only after the = of a key .*: \$PTAH_SECRET_A at offset 7`},
		{name: "a name", statement: "CREATE NAMED COLLECTION $PTAH_SECRET_A AS k = 'v'", want: ".* at offset 24"},
		{name: "another case", statement: "CREATE NAMED COLLECTION c AS k = $ptah_secret_a", want: `.*\$ptah_secret_a is not spelled with the PTAH_SECRET_ prefix in upper case`},
		{name: "in quotes", statement: "CREATE NAMED COLLECTION c AS k = '$PTAH_SECRET_A'", want: `.* would store that text as the value; write \$PTAH_SECRET_A without quotes`},
		{name: "an unset variable", statement: "CREATE NAMED COLLECTION c AS k = $PTAH_SECRET_OTHER", want: "a value of a named collection comes from the environment variable PTAH_SECRET_OTHER, which is not set"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := chnamedcollection.Expand(test.statement, values)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(err.Error(), qt.Not(qt.Contains), "hunter2")
			c.Assert(got.Text, qt.Equals, "")
		})
	}
}

func TestLiterals(t *testing.T) {
	tests := []struct {
		name, statement string
		want            []string
	}{
		{name: "a creation", statement: "CREATE NAMED COLLECTION c AS a = 'x', b = 5 OVERRIDABLE, d = $PTAH_SECRET_D", want: []string{"'x'", "5"}},
		{name: "a secret without quotes", statement: "ALTER NAMED COLLECTION c SET a = hunter2 DELETE b; SELECT 1", want: []string{"hunter2 DELETE b"}},
		{name: "a number with its sign", statement: "ALTER NAMED COLLECTION c SET a = - 5 NOT OVERRIDABLE DELETE b, d", want: []string{"- 5"}},
		{name: "a call with a comma", statement: "CREATE NAMED COLLECTION c AS a = disk(key = 'x', 5), b = 6", want: []string{"disk(key = 'x', 5)", "6"}},
		{name: "another statement", statement: "CREATE TABLE collection (a String DEFAULT 'x')"},
		{name: "a drop", statement: "DROP NAMED COLLECTION c"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var got []string
			for _, token := range chnamedcollection.Literals(test.statement) {
				got = append(got, token.Value)
			}
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// A secret without quotes can hold a comma, a word of the statement, or a # or --
// that the lexer reads as a comment. Nothing of it is in the question, and a word
// stands for it, which the server refuses too.
func TestWithoutValues_OfATextThatIsNoValue(t *testing.T) {
	for _, text := range []string{
		"Secret7", `"Secret7"`, "ab Secret7", "ab-Secret7", "'ab' 'Secret7'", "'ab'Secret7", "ab,Secret7", "1, Secret7", "ab#Secret7", "1#Secret7", "'ab'#Secret7",
		"ab--Secret7", "ab /* Secret7 */", "ab NOT Secret7", "1 NOT Secret7", "ab DELETE Secret7", "1 DELETE b Secret7", "ab OVERRIDABLE Secret7", "1 OVERRIDABLE Secret7",
		"(1, Secret7)", "0b102Secret7", "1__0Secret7", "-true, k = Secret7", "#Secret7", "#Secret7\n, b = 1", ", Secret7",
	} {
		t.Run(text, func(t *testing.T) {
			c := qt.New(t)
			statement := "CREATE NAMED COLLECTION c AS host = 'h', password = " + text

			c.Assert(chnamedcollection.WithoutValues(statement), qt.Equals, "CREATE NAMED COLLECTION c AS host = 'value', password = value")
			literals := chnamedcollection.Literals(statement)
			c.Assert(literals, qt.HasLen, 2)
			c.Assert(statement[literals[1].Start:literals[1].End], qt.Contains, "Secret7")
		})
	}
}

func TestWithoutValues(t *testing.T) {
	for _, test := range [][2]string{
		{"CREATE NAMED COLLECTION c AS host = $PTAH_SECRET_H, port = -5 NOT OVERRIDABLE, pw = 'it\\'s'", "CREATE NAMED COLLECTION c AS host = 'value', port = 'value' NOT OVERRIDABLE, pw = 'value'"},
		{"/* x */ ALTER NAMED COLLECTION c SET k = ${PTAH_SECRET_H} DELETE other; SELECT 'a = b'", "/* x */ ALTER NAMED COLLECTION c SET k = 'value' DELETE other; SELECT 'a = b'"},
		{"CREATE NAMED COLLECTION c AS a = - 1.5e-3, b = 'x' 'y', c = 1; SELECT 2", "CREATE NAMED COLLECTION c AS a = 'value', b = value; SELECT 2"},
		{"CREATE NAMED COLLECTION c AS a = -0x1F OVERRIDABLE, b = 1_000.5, c = - inf, d = +.5e1_0 NOT OVERRIDABLE, e = 0b1_0, f = - /* c */ 0x1.8p-3",
			"CREATE NAMED COLLECTION c AS a = 'value' OVERRIDABLE, b = 'value', c = 'value', d = 'value' NOT OVERRIDABLE, e = 'value', f = 'value'"},
		{`CREATE NAMED COLLECTION c AS a = True, b = NULL, c = 'it''s, \' b', d = ‘a, b’, e = $t$a, 'b$t$, f = x'41', g = B'01'`,
			"CREATE NAMED COLLECTION c AS a = 'value', b = 'value', c = 'value', d = 'value', e = 'value', f = 'value', g = 'value'"},
		{"CREATE NAMED COLLECTION c AS a = disk(type = 's3', key = 'x') OVERRIDABLE, b = 1", "CREATE NAMED COLLECTION c AS a = 'value' OVERRIDABLE, b = 'value'"},
		{"SELECT 1 AS named_collection WHERE a = 'x'", "SELECT 1 AS named_collection WHERE a = 'x'"},
		{"DROP NAMED COLLECTION c", "DROP NAMED COLLECTION c"},
	} {
		t.Run(test[0], func(t *testing.T) {
			c := qt.New(t)

			c.Assert(chnamedcollection.WithoutValues(test[0]), qt.Equals, test[1])
		})
	}
}
