// Package sqlmode reads a MySQL-family session's sql_mode, the
// comma-separated list of modes `SELECT @@SESSION.sql_mode` answers. It is the
// one place that list is parsed: the connector reads it to mark a session
// whose string literals read differently and to make a loose session strict,
// and the migrator reads it to refuse a transaction mode its statement
// boundaries cannot follow, and they have to agree on what names a mode.
package sqlmode

import (
	"fmt"
	"slices"
	"strings"
)

// NoBackslashEscapes is the mode under which a backslash in a string literal
// is the character rather than the start of an escape.
const NoBackslashEscapes = "NO_BACKSLASH_ESCAPES"

// AnsiQuotes is the mode under which "..." is a quoted name, in which a
// backslash is a character, rather than a string.
const AnsiQuotes = "ANSI_QUOTES"

// MSSQL is MariaDB's mode under which [...] is a quoted name. The server
// writes it in the list whenever a session sets it, alone or within the
// combination of the same name.
const MSSQL = "MSSQL"

// StrictTransTables and StrictAllTables are the strict modes. A session that
// names either fails an ALTER TABLE that would store a value a column cannot
// hold, on a transactional table and on a MyISAM one alike, since the
// statement builds the new table before it swaps it in. A session that names
// neither lets the statement store the nearest value the column can hold, and
// warn: an ENUM member nothing declares becomes the empty string, and a
// string longer than its column is cut.
const (
	StrictTransTables = "STRICT_TRANS_TABLES"
	StrictAllTables   = "STRICT_ALL_TABLES"
)

// strictDependent are the modes whose effect a strict mode changes. Without
// one, ERROR_FOR_DIVISION_BY_ZERO stores NULL for a division by zero, and
// NO_ZERO_DATE stores a zero date, each with a warning; NO_ZERO_IN_DATE stores
// a date with a zero month or day as a zero date. With one, each of them fails
// the statement, so a copy of a table whose rows the session stored this way
// fails though it would change none of them.
var strictDependent = []string{"ERROR_FOR_DIVISION_BY_ZERO", "NO_ZERO_DATE", "NO_ZERO_IN_DATE"}

// Strict reports whether sqlMode names a strict mode.
func Strict(sqlMode string) bool {
	return Has(sqlMode, StrictTransTables) || Has(sqlMode, StrictAllTables)
}

// WithStrict returns the mode under which a session that sqlMode leaves
// loose keeps the values its tables store: sqlMode with STRICT_ALL_TABLES
// added and the modes whose effect a strict mode changes taken out, so a
// statement fails where it would change a stored value and stores what the
// loose session would store everywhere else. Every other mode stays, in its
// order, since modes such as ANSI_QUOTES decide how the server reads the
// statements. It returns sqlMode itself when sqlMode is [Strict].
func WithStrict(sqlMode string) string {
	if Strict(sqlMode) {
		return sqlMode
	}
	var kept []string
	for name := range strings.SplitSeq(sqlMode, ",") {
		name = strings.TrimSpace(name)
		if name == "" || slices.ContainsFunc(strictDependent, func(mode string) bool { return strings.EqualFold(name, mode) }) {
			continue
		}
		kept = append(kept, name)
	}
	return strings.Join(append(kept, StrictAllTables), ",")
}

// Has reports whether sqlMode names mode. A name is matched whole, after
// trimming spaces, and in any case: the server writes the list in upper case
// and accepts a mode in any case when one is set.
func Has(sqlMode, mode string) bool {
	for name := range strings.SplitSeq(sqlMode, ",") {
		if strings.EqualFold(strings.TrimSpace(name), mode) {
			return true
		}
	}
	return false
}

// lexical are the modes that change how the server reads the text of a
// statement, and nothing a body does once it is read: where a string, a
// quoted name or an escape ends. A stored body is read and written again in
// the spelling of the session that reads it, so these modes belong to the
// session, never to the object.
var lexical = []string{AnsiQuotes, NoBackslashEscapes}

// Traditional is the combination mode the MySQL family stores together with
// the modes it stands for: setting it sets each of traditionalModes as well,
// and the server lists all of them.
const Traditional = "TRADITIONAL"

// traditionalModes are the modes TRADITIONAL sets, on MySQL and on MariaDB
// together; MariaDB adds NO_AUTO_CREATE_USER. Measured on MySQL 26.10 and
// MariaDB 12.3.
var traditionalModes = []string{
	StrictTransTables, StrictAllTables, "NO_ZERO_IN_DATE", "NO_ZERO_DATE",
	"ERROR_FOR_DIVISION_BY_ZERO", "NO_ENGINE_SUBSTITUTION", "NO_AUTO_CREATE_USER",
}

// Held is the sql_mode a stored routine or trigger keeps, as Ptah models it:
// the modes of sqlMode in upper case and in their order, each once, without
// the modes that only decide how the server reads the statement's text
// (ANSI_QUOTES and NO_BACKSLASH_ESCAPES). An empty result is a mode too: the
// object runs with no mode at all.
func Held(sqlMode string) string {
	var held []string
	for name := range strings.SplitSeq(sqlMode, ",") {
		name = strings.ToUpper(strings.TrimSpace(name))
		if name == "" || slices.Contains(lexical, name) || slices.Contains(held, name) {
			continue
		}
		held = append(held, name)
	}
	return strings.Join(held, ",")
}

// Same reports whether two modes run a stored body alike: [Held] of each
// names the same modes, in any order. A mode that names TRADITIONAL compares
// without the modes TRADITIONAL sets, since the server lists them whenever it
// is set and the list differs between MySQL and MariaDB.
func Same(a, b string) bool {
	return slices.Equal(modeSet(a), modeSet(b))
}

// modeSet is the sorted set [Same] compares.
func modeSet(sqlMode string) []string {
	names := strings.Split(Held(sqlMode), ",")
	if slices.Contains(names, Traditional) {
		names = slices.DeleteFunc(names, func(name string) bool { return slices.Contains(traditionalModes, name) })
	}
	names = slices.DeleteFunc(names, func(name string) bool { return name == "" })
	slices.Sort(names)
	return names
}

// ParsingMode names the first mode of sqlMode that changes a body's
// operators, expression types, evaluation order or procedural grammar, and
// returns "" where it names none. Composite modes are included even when a
// catalog reports them without their expanded flags. The modes that decide
// how the server reads a statement's text, such as ANSI_QUOTES and
// NO_BACKSLASH_ESCAPES, are separate: they change how a token is spelled
// rather than the operations a body performs. Ptah cannot carry a body
// written for such a mode, so the reader refuses an object stored under one
// and a plan refuses to create an object under one.
func ParsingMode(sqlMode string) string {
	for mode := range strings.SplitSeq(sqlMode, ",") {
		mode = strings.ToUpper(strings.TrimSpace(mode))
		switch mode {
		case "PIPES_AS_CONCAT", "HIGH_NOT_PRECEDENCE", "IGNORE_SPACE", "REAL_AS_FLOAT",
			"EMPTY_STRING_IS_NULL", "SIMULTANEOUS_ASSIGNMENT", "NO_UNSIGNED_SUBTRACTION",
			"ANSI", "ORACLE", "DB2", "MAXDB", "MSSQL", "POSTGRESQL", "MYSQL323", "MYSQL40":
			return mode
		}
	}
	return ""
}

// Check refuses a sql_mode a plan cannot create an object under: a name that
// holds a character other than a letter, a digit or an underscore, which no
// mode has, and a mode [ParsingMode] names.
func Check(sqlMode string) error {
	for name := range strings.SplitSeq(sqlMode, ",") {
		name = strings.TrimSpace(name)
		if strings.ContainsFunc(name, func(r rune) bool {
			return (r < 'A' || r > 'Z') && (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '_'
		}) {
			return fmt.Errorf("sql_mode %q names %q, which is not a mode: a mode is written in letters, digits and underscores", sqlMode, name)
		}
	}
	if mode := ParsingMode(sqlMode); mode != "" {
		return fmt.Errorf("sql_mode %q includes %s, which changes how the server reads a body; Ptah cannot read an object back "+
			"that keeps it: manage the object in migration SQL", sqlMode, mode)
	}
	return nil
}

// The statements a plan creates a routine or a trigger that carries its own
// sql_mode between, as mysqldump writes them: SaveStatement keeps the
// session's mode in a user variable, [CarriedStatement] sets the object's,
// and RestoreStatement sets the session's again. The window a plan runs in
// reads the carried one as the mode of the object the next statement creates.
const (
	SaveStatement    = "SET @ptah_sql_mode = @@SESSION.sql_mode"
	RestoreStatement = "SET SESSION sql_mode = @ptah_sql_mode"
)

// CarriedStatement is the statement that sets the sql_mode a routine or a
// trigger carries, literal being the mode as a string literal the session
// reads: `SET SESSION sql_mode = 'NO_ENGINE_SUBSTITUTION'`.
func CarriedStatement(literal string) string {
	return "SET SESSION sql_mode = " + literal
}

// ForSession is the sql_mode a session sets to create an object that keeps
// held: held, as [Held] reads it, with the modes of session that decide how
// the server reads the statement's text. The statement is written in the
// session's spelling, so it is read in it, and the object runs under held.
func ForSession(held, session string) string {
	modes := Held(held)
	for name := range strings.SplitSeq(session, ",") {
		name = strings.ToUpper(strings.TrimSpace(name))
		if slices.Contains(lexical, name) {
			modes = strings.Trim(modes+","+name, ",")
		}
	}
	return modes
}
