package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/parser"
	"ptah.run/internal/sqlschema"
)

// externalRoutine is what a routine in another language keeps: its kind,
// language and source.
type externalRoutine struct {
	Kind     string
	Language string
	Body     string
}

// TestToDatabase_AMySQLRoutineInJavaScriptKeepsItsSource_HappyPath pins a
// MySQL routine in JavaScript read from SQL: its language, and its source as
// MySQL 26.10 stores it, the text between the quotes with a literal's escapes
// undone and the spaces around it kept. The characteristics come in any order
// before AS, as the server takes them.
func TestToDatabase_AMySQLRoutineInJavaScriptKeepsItsSource_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want externalRoutine
	}{
		{
			name: "a string literal",
			sql:  `CREATE FUNCTION f(x INT) RETURNS INT DETERMINISTIC LANGUAGE JAVASCRIPT AS 'let s = ''a''; return x + 1;'`,
			want: externalRoutine{Kind: "function", Language: "javascript", Body: "let s = 'a'; return x + 1;"},
		},
		{
			name: "dollar quotes after another characteristic",
			sql:  "CREATE FUNCTION f(x INT) RETURNS INT LANGUAGE JAVASCRIPT DETERMINISTIC AS $$ let y = x; return y; $$",
			want: externalRoutine{Kind: "function", Language: "javascript", Body: " let y = x; return y; "},
		},
		{
			name: "a tagged procedure with a comment in its language clause",
			sql:  "CREATE PROCEDURE p(IN x INT) LANGUAGE /* js */ javascript AS $js$ let y = '$$'; $js$",
			want: externalRoutine{Kind: "procedure", Language: "javascript", Body: " let y = '$$'; "},
		},
		{
			name: "an SQL routine",
			sql:  "CREATE FUNCTION f() RETURNS INT LANGUAGE SQL DETERMINISTIC RETURN 1",
			want: externalRoutine{Kind: "function", Language: "sql", Body: "RETURN 1"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			routines := routinesOf(c, "mysql", test.sql)

			c.Assert(routines, qt.HasLen, 1)
			got := routines[0]
			c.Assert(externalRoutine{Kind: got.Kind, Language: got.Language, Body: got.Body}, qt.DeepEquals, test.want)
		})
	}
}

// TestToDatabase_AMySQLRoutineInJavaScriptKeepsItsSource_FailurePath pins the
// routines in another language the reader refuses: one on MariaDB, which runs
// no JavaScript, and one with text after its source, which MySQL refuses too.
// Neither is read as an SQL routine.
func TestToDatabase_AMySQLRoutineInJavaScriptKeepsItsSource_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		want    string
	}{
		{
			name:    "MariaDB",
			dialect: "mariadb",
			sql:     "CREATE FUNCTION f() RETURNS INT LANGUAGE JAVASCRIPT AS 'return 1;'",
			want:    `.*it is written in language JAVASCRIPT, which Ptah does not model on this target`,
		},
		{
			name:    "text after the source",
			dialect: "mysql",
			sql:     "CREATE FUNCTION f() RETURNS INT LANGUAGE JAVASCRIPT AS 'return 1;' DETERMINISTIC",
			want:    `.*a mysql function whose body was kept as text.*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			statements, err := parser.NewParser(test.sql, parser.WithDialect(test.dialect)).Parse()
			c.Assert(err, qt.IsNil)

			database, err := sqlschema.ToDatabase(statements, test.dialect)

			c.Assert(err, qt.ErrorIs, sqlschema.ErrUnmodeledStatement)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(database.Functions, qt.HasLen, 0)
		})
	}
}

func TestReadMySQLFunctionHeader_FailurePath(t *testing.T) {
	for _, test := range []struct{ header, want string }{
		{"WIBBLE RETURNS INT DETERMINISTIC", "WIBBLE"},
		{"RETURNS INT WIBBLE DETERMINISTIC", "WIBBLE"},
		{"RETURNS INT WIBBLE (x)", "WIBBLE"},
		{"RETURNS INT UNSIGNED /* tail */ WIBBLE", "WIBBLE"},
		{"RETURNS VARCHAR(15) CHARACTER SET utf8mb4 WIBBLE", "WIBBLE"},
		{"RETURNS DECIMAL(12,2) DETERMINISTIC WIBBLE", "WIBBLE"},
		{"RETURNS INT LANGUAGE JAVASCRIPT USING (lib AS l)", "USING"},
		{"RETURNS INT SQL SECURITY WIBBLE", "WIBBLE"},
		{"DETERMINISTIC", "RETURNS"},
		{"RETURNS", "return type"},
	} {
		t.Run(test.header, func(t *testing.T) {
			c := qt.New(t)
			sql := "CREATE FUNCTION f()\n" + test.header + "\nRETURN 1;"
			db, _, err := sqlschema.Read([]byte(sql), "mysql")
			c.Assert(err, qt.ErrorMatches, "(?s).*"+test.want+".*")
			c.Assert(db.Functions, qt.HasLen, 0)
		})
	}
}

func TestReadMySQLFunctionHeader_HappyPath(t *testing.T) {
	for _, typ := range []string{
		"int(10) unsigned zerofill", "double precision", "decimal(12, 2) signed",
		"character varying(10) character set utf8mb4 collate utf8mb4_bin",
		"varchar(10) charset utf8mb4 binary", "long varchar", "char(10) ascii",
		"enum('DETERMINISTIC','USING','COMMENT') character set utf8mb4",
		"set('a','b')", "timestamp(6)", "json",
	} {
		t.Run(typ, func(t *testing.T) {
			c := qt.New(t)
			sql := "CREATE FUNCTION f() /* header */ RETURNS " + typ + " DETERMINISTIC RETURN 1;"
			db, _, err := sqlschema.Read([]byte(sql), "mysql")
			c.Assert(err, qt.IsNil)
			c.Assert(db.Functions, qt.HasLen, 1)
			c.Assert(db.Functions[0].Returns, qt.Equals, typ)
			c.Assert(db.Functions[0].Volatility, qt.Equals, "IMMUTABLE")
			c.Assert(db.Functions[0].Body, qt.Equals, "RETURN 1")
		})
	}
}
