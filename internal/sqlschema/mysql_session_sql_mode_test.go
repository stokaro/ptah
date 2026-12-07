package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/parser"
	"ptah.run/internal/sqlschema"
)

// sessionModeTable is the table the routines and triggers of these tests
// belong to.
const sessionModeTable = "CREATE TABLE t (id int PRIMARY KEY, n tinyint);\n"

// sessionModeObjects is a function and a trigger, created after whatever
// the row writes before them.
const sessionModeObjects = "CREATE FUNCTION f() RETURNS tinyint DETERMINISTIC RETURN 200;\n" +
	"CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 200;\n"

// TestRead_MySQLSessionSQLMode_HappyPath reads the `SET sql_mode` before a
// routine or a trigger as the mode the object is created under and keeps, as
// MySQL and MariaDB keep the mode of the session that created it. A dump
// writes the mode before each object as `/*!50003 SET sql_mode = '...' */`
// and restores the session's after it through a user variable. Skipped, the
// SET left the object with no mode, and a plan created it under the target
// session's, which a strict mode makes refuse what the object did.
func TestRead_MySQLSessionSQLMode_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		before string
		want   []string
	}{
		{name: "no SET", want: []string{"f: none", "tr: none"}},
		{name: "a literal", before: "SET sql_mode = 'NO_ENGINE_SUBSTITUTION';\n",
			want: []string{"f: NO_ENGINE_SUBSTITUTION", "tr: NO_ENGINE_SUBSTITUTION"}},
		{name: "SESSION, := and a quoted name", before: "SET SESSION `sql_mode` := 'no_engine_substitution';\n",
			want: []string{"f: NO_ENGINE_SUBSTITUTION", "tr: NO_ENGINE_SUBSTITUTION"}},
		{name: "@@SESSION.", before: "SET @@SESSION.sql_mode = '';\n", want: []string{"f: ", "tr: "}},
		{name: "a dump's executable comment",
			before: "/*!50003 SET @saved_sql_mode       = @@sql_mode */ ;\n" +
				"/*!50003 SET sql_mode              = 'NO_ENGINE_SUBSTITUTION' */ ;\n",
			want: []string{"f: NO_ENGINE_SUBSTITUTION", "tr: NO_ENGINE_SUBSTITUTION"}},
		{name: "restored through a user variable",
			before: "/*!50003 SET @saved_sql_mode       = @@sql_mode */ ;\n" +
				"/*!50003 SET sql_mode              = 'NO_ENGINE_SUBSTITUTION' */ ;\n" +
				"/*!50003 SET sql_mode              = @saved_sql_mode */ ;\n",
			want: []string{"f: none", "tr: none"}},
		{name: "a dump's header",
			before: "/*!40101 SET @OLD_SQL_MODE=@@SQL_MODE, SQL_MODE='NO_AUTO_VALUE_ON_ZERO' */;\n",
			want:   []string{"f: NO_AUTO_VALUE_ON_ZERO", "tr: NO_AUTO_VALUE_ON_ZERO"}},
		{name: "a dump's footer",
			before: "/*!40101 SET @OLD_SQL_MODE=@@SQL_MODE, SQL_MODE='NO_AUTO_VALUE_ON_ZERO' */;\n" +
				"/*!40101 SET SQL_MODE=@OLD_SQL_MODE */;\n",
			want: []string{"f: none", "tr: none"}},
		{name: "a value read before the statement",
			before: "SET sql_mode = 'TRADITIONAL', @y = @@sql_mode;\nSET sql_mode = @y;\n",
			want:   []string{"f: none", "tr: none"}},
		{name: "a GLOBAL scope word holds for the next assignment",
			before: "SET GLOBAL max_connect_errors = 101, sql_mode = 'ANSI';\n", want: []string{"f: none", "tr: none"}},
		{name: "an @@GLOBAL. prefix holds for its own",
			before: "SET @@GLOBAL.max_connect_errors = 101, sql_mode = 'NO_ENGINE_SUBSTITUTION';\n",
			want:   []string{"f: NO_ENGINE_SUBSTITUTION", "tr: NO_ENGINE_SUBSTITUTION"}},
		{name: "an unread mode set again as a literal",
			before: "SET sql_mode = CONCAT(@@sql_mode, ',ANSI');\nSET sql_mode = 'STRICT_ALL_TABLES';\n",
			want:   []string{"f: STRICT_ALL_TABLES", "tr: STRICT_ALL_TABLES"}},
		{name: "a lexical mode is held out", before: "SET sql_mode = 'ANSI_QUOTES,STRICT_ALL_TABLES,NO_BACKSLASH_ESCAPES';\n",
			want: []string{"f: STRICT_ALL_TABLES", "tr: STRICT_ALL_TABLES"}},
	}
	for _, dialect := range []string{"mysql", "mariadb"} {
		for _, test := range tests {
			t.Run(dialect+" "+test.name, func(t *testing.T) {
				c := qt.New(t)

				database, _, err := sqlschema.Read([]byte(sessionModeTable+test.before+sessionModeObjects), dialect)

				c.Assert(err, qt.IsNil)
				c.Assert(objectModes(database), qt.DeepEquals, test.want)
			})
		}
	}
}

// TestRead_MySQLSessionSQLMode_FailurePath refuses a routine or a trigger
// created under a mode the reader cannot read, and one whose text a lexical
// mode would read differently, rather than guess the mode.
func TestRead_MySQLSessionSQLMode_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		before  string
		objects string
		want    string
	}{
		{name: "an expression", before: "SET sql_mode = CONCAT(@@sql_mode, ',ANSI');\n", objects: sessionModeObjects,
			want: "(?s).*the function follows `SET sql_mode = CONCAT\\(@@sql_mode, ',ANSI'\\)`, whose sql_mode is not a string literal.*"},
		{name: "DEFAULT", before: "SET sql_mode = DEFAULT;\n", objects: sessionModeObjects,
			want: "(?s).*the function follows `SET sql_mode = DEFAULT`.*"},
		{name: "a user variable the document does not set", before: "SET sql_mode = @unset;\n",
			objects: "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW SET NEW.n = 200;\n",
			want:    "(?s).*the trigger follows `SET sql_mode = @unset`.*"},
		// MariaDB does not run the first gate, and MySQL reads the second as a
		// comment, so each server is left with the other one.
		{name: "a gate on a version the reader cannot tell",
			before:  "/*!80000 SET sql_mode = 'ANSI' */;\n/*M!100500 SET sql_mode = 'ANSI' */;\n",
			objects: "CREATE PROCEDURE p() SELECT 1;\n",
			want:    "(?s).*the procedure follows `/\\*M?!(80000|100500) SET sql_mode = 'ANSI' \\*/`.*"},
		{name: "ANSI_QUOTES and a double quote", before: "SET sql_mode = 'ANSI_QUOTES';\n",
			objects: "CREATE PROCEDURE p() SELECT \"id\" FROM t;\n",
			want:    `(?s).*the procedure is created under sql_mode "ANSI_QUOTES", whose ANSI_QUOTES changes what " means.*`},
		{name: "NO_BACKSLASH_ESCAPES and a backslash", before: "SET sql_mode = 'NO_BACKSLASH_ESCAPES';\n",
			objects: "CREATE FUNCTION f() RETURNS varchar(4) DETERMINISTIC RETURN 'a\\\\b';\n",
			want:    `(?s).*the function is created under sql_mode "NO_BACKSLASH_ESCAPES", whose NO_BACKSLASH_ESCAPES changes what \\ means.*`},
	}
	for _, dialect := range []string{"mysql", "mariadb"} {
		for _, test := range tests {
			t.Run(dialect+" "+test.name, func(t *testing.T) {
				c := qt.New(t)

				database, _, err := sqlschema.Read([]byte(sessionModeTable+test.before+test.objects), dialect)

				c.Assert(err, qt.ErrorIs, parser.ErrUnreadSQLMode)
				c.Assert(err, qt.ErrorMatches, test.want)
				c.Assert(database.Functions, qt.HasLen, 0)
				c.Assert(database.Triggers, qt.HasLen, 0)
			})
		}
	}
}

// objectModes answers each function and trigger of database with the
// sql_mode it states, as `name: mode`, functions first, and `name: none`
// where it states none.
func objectModes(database schemamodel.Database) []string {
	var modes []string
	for _, function := range database.Functions {
		modes = append(modes, function.Name+": "+modeText(function.SQLMode))
	}
	for _, trigger := range database.Triggers {
		modes = append(modes, trigger.Name+": "+modeText(trigger.SQLMode))
	}
	return modes
}

// modeText is a stated mode, or "none".
func modeText(mode *string) string {
	if mode == nil {
		return "none"
	}
	return *mode
}
