// Package mysqlroutine holds the single description of how Ptah's
// PostgreSQL-shaped stored-function fields are encoded into the MySQL family's
// own routine model, and how they are recovered from its catalog.
//
// It exists because the renderer and the reader are two halves of one round
// trip and were written as two independent translations. Every property whose
// two halves disagreed produced the same failure: the renderer wrote a value
// the reader could not recover, [compare.FunctionDefinitions] compared the two
// spellings exactly, and the schema planned the same destructive
// DROP-then-CREATE on every apply, forever. Volatility, routine type aliases
// and the security mode each reached that state separately. Putting both
// directions in one file is what makes the round trip checkable by reading it:
// a change to the write half that is not mirrored in the read half is visible
// here rather than three packages away.
//
// The mapping is constrained by measurement, not by preference. See
// [Characteristic] for the grid of declarations the engines actually accept.
package mysqlroutine

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"ptah.run/core/platform/capability"
	"ptah.run/internal/mysqlcharset"
	"ptah.run/internal/mysqlenum"
)

// Language is the one routine language MySQL and MariaDB run, as their catalog
// reports it. A routine that declares no language is in it.
const Language = "sql"

// Security is the SQL SECURITY a routine that states none runs with on MySQL
// and MariaDB: its definer's rights. Measured on MySQL 26.7.0 and MariaDB
// 12.3.2, a procedure and a function created with no SQL SECURITY clause both
// report SECURITY_TYPE DEFINER.
const Security = "DEFINER"

// Volatility values, spelled as [schemamodel.Function.Canonicalize] leaves them.
const (
	Immutable = "IMMUTABLE"
	Stable    = "STABLE"
	Volatile  = "VOLATILE"
)

// IdentityKey returns the key under which two spellings of one stored routine
// name are the same routine on a MySQL-family target.
//
// Stored-routine names are case-insensitive on both engines, and that is
// independent of the table-name rules [identifier.Semantics] carries: both
// report TableNames as ComparisonExact, and lower_case_table_names does not
// govern routines. Measured on MySQL 26.7.0, with `foo` in the catalog,
// `SELECT Foo(1)` resolves to it and `CREATE FUNCTION BAR` is refused with
// Error 1304 "FUNCTION BAR already exists" while `bar` is present.
//
// It lives here because THREE callers must agree on it: the comparator, which
// matches a desired routine to a live one; the declaration validator, which
// refuses two declarations the target cannot tell apart; and anything that
// later needs the same question answered. When only the comparator folded, two
// declarations differing by case passed validation as two objects and collapsed
// to one in the comparator's map -- an apply against an empty database created
// ONE function from TWO declarations and reported success, with the discarded
// one named nowhere.
func IdentityKey(name string) string {
	return strings.ToLower(name)
}

// RunsLanguage reports whether a routine declared in this language becomes real
// DDL on a MySQL-family target whose descriptor lists external as the
// ExternalLanguages of its [ptah.run/core/platform/descriptor.RoutineGrammar].
//
// MySQL and MariaDB run SQL, and MySQL runs JavaScript too. An empty value is
// a routine that declares no language, which is a routine in the target's.
//
// It lives here, next to the rest of the family's routine rules, because TWO
// callers must agree on it and they are in different packages. The renderer
// uses it to decide whether to emit DDL or a named skip; the planner uses it to
// decide whether a replacement may emit its DROP. When only the renderer knew,
// the planner emitted an executable `DROP FUNCTION` in front of a CREATE that
// rendered nothing, and `schema apply` deleted a live routine and created
// nothing in its place -- measured on MySQL 26.7.0 and MariaDB 12.3.2, zero
// rows in information_schema.ROUTINES after an apply that reported success.
// One predicate, two consumers, so the two halves cannot drift apart again.
func RunsLanguage(language string, external []string) bool {
	normalized := strings.ToLower(strings.TrimSpace(language))
	return normalized == "" || normalized == Language || slices.Contains(external, normalized)
}

// External reports whether language is a routine language other than SQL,
// one whose body is a string the server keeps as written rather than a
// statement it parses.
func External(language string) bool {
	normalized := strings.ToLower(strings.TrimSpace(language))
	return normalized != "" && normalized != Language
}

// LanguageFromCharacteristics returns the language a routine's
// characteristics name in a LANGUAGE clause, read as [LanguageFromCatalog]
// reads the catalog's: [Language] when no clause names one, and an error for
// a language external leaves out. A characteristic is LANGUAGE and the name,
// with any comment between them, so the name is its last word. The last
// clause wins, as the server reads repeated characteristics.
func LanguageFromCharacteristics(characteristics, external []string) (string, error) {
	named := ""
	for _, characteristic := range characteristics {
		words := strings.Fields(characteristic)
		if len(words) > 1 && strings.EqualFold(words[0], "LANGUAGE") {
			named = words[len(words)-1]
		}
	}
	return LanguageFromCatalog(named, external)
}

// LanguageFromCatalog returns the language of a routine whose
// information_schema.ROUTINES row reports reported in EXTERNAL_LANGUAGE, in
// lower case. MySQL reports SQL for a routine in SQL and JAVASCRIPT for one in
// JavaScript, measured on MySQL 26.10.0; MariaDB 12.3.4 reports NULL, which
// reads as the empty string, for every routine. Both an SQL routine and a NULL
// are [Language]. It returns an error naming a language that external leaves
// out, as [RunsLanguage] reads external: such a routine read as SQL is
// written again as an SQL routine whose body is another language's source,
// which the server refuses or runs as another program.
func LanguageFromCatalog(reported string, external []string) (string, error) {
	language := strings.ToLower(strings.TrimSpace(reported))
	switch {
	case language == "" || language == Language:
		return Language, nil
	case slices.Contains(external, language):
		return language, nil
	default:
		return "", fmt.Errorf("it is written in language %s, which Ptah does not model on this target", strings.ToUpper(language))
	}
}

// QuotedBody returns the source of a routine in an external language from the
// body SHOW CREATE prints after the routine's head: AS and the source between
// two dollar-quote delimiters, such as `AS $$return x + 1$$`. MySQL 26.10.0
// prints `$$`, or `$JAVASCRIPT$` where the source holds `$$`, whatever
// spelling created the routine, a string literal among them, and keeps the
// source between them byte for byte. The source is not SQL, so nothing in it
// is unescaped. It returns an error for a body of any other shape.
func QuotedBody(stored string) (string, error) {
	text := strings.TrimSpace(stored)
	keyword, rest, ok := strings.Cut(text, "$")
	if !ok || !strings.EqualFold(strings.TrimSpace(keyword), "AS") || strings.TrimSpace(keyword) == keyword {
		return "", fmt.Errorf("the body %q does not start with AS and a dollar quote", headOf(text))
	}
	tag, _, ok := strings.Cut(rest, "$")
	if !ok || strings.ContainsFunc(tag, notTagCharacter) {
		return "", fmt.Errorf("the body %q opens no dollar quote", headOf(text))
	}
	delimiter := "$" + tag + "$"
	quoted := "$" + rest
	if len(quoted) < 2*len(delimiter) || !strings.HasSuffix(quoted, delimiter) {
		return "", fmt.Errorf("the body %q does not end with %s", headOf(text), delimiter)
	}
	return quoted[len(delimiter) : len(quoted)-len(delimiter)], nil
}

// notTagCharacter reports whether r cannot stand in a dollar-quote tag, which
// is ASCII letters, digits and underscores.
func notTagCharacter(r rune) bool {
	return r != '_' && (r > unicode.MaxASCII || !unicode.IsLetter(r) && !unicode.IsDigit(r))
}

// headOf returns the first characters of a body, enough to name it in an
// error.
func headOf(body string) string {
	const length = 40
	runes := []rune(body)
	if len(runes) <= length {
		return body
	}
	return string(runes[:length]) + "..."
}

// Characteristic returns the routine characteristic clause that encodes
// volatility for a MySQL-family target.
//
// # Why the mapping is forced
//
// MySQL describes a routine on two axes that information_schema.ROUTINES
// reports separately: IS_DETERMINISTIC and SQL_DATA_ACCESS. PostgreSQL
// describes it on one, with three values. Encoding three values needs three
// distinct (IS_DETERMINISTIC, SQL_DATA_ACCESS) cells that the server accepts.
//
// Not every cell is available. With binary logging on and
// log_bin_trust_function_creators off -- the mysql:26.7 image's own
// defaults -- the server refuses any declaration carrying none of
// DETERMINISTIC, NO SQL or READS SQL DATA with Error 1418. Measured on MySQL
// 26.7.0 by creating all fifteen combinations of {unset, DETERMINISTIC, NOT
// DETERMINISTIC} x {unset, NO SQL, CONTAINS SQL, READS SQL DATA, MODIFIES SQL
// DATA} and reading the catalog back, exactly these cells survive:
//
//	IS_DETERMINISTIC  SQL_DATA_ACCESS     accepted
//	YES               CONTAINS SQL        yes
//	YES               NO SQL              yes
//	YES               READS SQL DATA      yes
//	YES               MODIFIES SQL DATA   yes
//	NO                NO SQL              yes
//	NO                READS SQL DATA      yes
//	NO                CONTAINS SQL        NO -- Error 1418
//	NO                MODIFIES SQL DATA   NO -- Error 1418
//
// MariaDB 12.3.2 ships with binary logging off and accepts all fifteen, so the
// MySQL row is the binding one: the family shares one shape, and a shape MySQL
// refuses is not one.
//
// IMMUTABLE must be DETERMINISTIC -- that axis is load-bearing for the
// optimizer and for replication, and misstating it is a lie the server acts
// on. STABLE and VOLATILE must therefore both be NOT DETERMINISTIC, and there
// are exactly two accepted NOT DETERMINISTIC cells. The assignment is forced
// up to which of the two gets which value.
//
// VOLATILE keeps READS SQL DATA, the spelling stokaro/ptah#1461 shipped. It is
// the value [schemamodel.Function.Canonicalize] gives every function whose
// annotation omits volatility, so it is the common case and every function
// already deployed by that release carries it; moving it would rewrite the
// catalog entry of every existing routine to fix a value almost nobody
// declares. STABLE takes the cell that is left.
//
// SQL_DATA_ACCESS is advisory rather than enforced -- measured on MySQL 26.7.0,
// a routine declared NOT DETERMINISTIC NO SQL whose body is
// `RETURN (SELECT COUNT(*) FROM t)` was created and returned 3 -- so this uses
// a descriptive field as an encoding channel. That is the cost of the fix and
// it is named here rather than hidden: a STABLE routine's catalog row says
// NO SQL whatever its body reads.
func Characteristic(volatility string) (string, error) {
	switch strings.ToUpper(strings.TrimSpace(volatility)) {
	case Immutable:
		return "DETERMINISTIC", nil
	case Stable:
		return "NOT DETERMINISTIC NO SQL", nil
	case Volatile, "":
		return "READS SQL DATA", nil
	default:
		return "", fmt.Errorf(
			"unknown function volatility %q: this target encodes %s, %s and %s onto "+
				"the routine characteristics its catalog can report back, and has "+
				"no cell for another value; declare one of them",
			volatility, Immutable, Stable, Volatile)
	}
}

// Data access characteristics, as information_schema.ROUTINES reports them in
// SQL_DATA_ACCESS.
const (
	NoSQL           = "NO SQL"
	ContainsSQL     = "CONTAINS SQL"
	ReadsSQLData    = "READS SQL DATA"
	ModifiesSQLData = "MODIFIES SQL DATA"
)

// impliedDataAccess is the data access [Characteristic] writes for each
// volatility, and the server's CONTAINS SQL where it writes none.
var impliedDataAccess = map[string]string{
	Immutable: ContainsSQL,
	Stable:    NoSQL,
	Volatile:  ReadsSQLData,
}

// KeptDataAccess returns the data access a routine of volatility keeps beside
// the volatility, where access is the data access the catalog reports in
// SQL_DATA_ACCESS or a declaration states. It is empty where the volatility
// implies access.
//
// [Characteristic] writes three of the cells the server accepts. A routine
// Ptah did not create can hold another: a function declared DETERMINISTIC NO
// SQL, or a procedure declared MODIFIES SQL DATA. Its volatility alone writes
// it again as DETERMINISTIC CONTAINS SQL or READS SQL DATA, a characteristic
// the server and a replica act on. The data access the volatility does not
// imply is therefore kept beside it, and [Characteristics] writes it back. A
// routine whose data access is the implied one carries none, so a routine a
// declaration without one created compares equal to it.
//
// Every routine keeps it, a NOT DETERMINISTIC function with CONTAINS SQL or
// MODIFIES SQL DATA included. Whether a CREATE can write that one back
// depends on the server ([WrittenDataAccess]), not on the routine.
func KeptDataAccess(volatility, access string) string {
	normalized := strings.Join(strings.Fields(strings.ToUpper(access)), " ")
	stated := strings.ToUpper(strings.TrimSpace(volatility))
	if normalized == "" || impliedDataAccess[stated] == normalized {
		return ""
	}
	return normalized
}

// WrittenDataAccess returns the data access a CREATE writes beside the
// volatility for a routine of kind ("function" or "procedure"), as
// [KeptDataAccess] reads access, and the data access it cannot keep, on a
// target with caps. A target whose caps hold
// [capability.UncheckedFunctionDataAccess] accepts every data access beside
// NOT DETERMINISTIC.
//
// With binary logging on and log_bin_trust_function_creators off, the
// defaults of MySQL 26.10, CREATE FUNCTION refuses NOT DETERMINISTIC CONTAINS
// SQL and NOT DETERMINISTIC MODIFIES SQL DATA with Error 1418, measured on
// MySQL 26.10 and MariaDB 12.3, so a plan that dropped such a function to
// create it again would lose it. On a target not known to accept them, such
// a function is written as its volatility alone, READS SQL DATA, and lost
// names the data access it held. A procedure, a DETERMINISTIC function and
// every other cell are written as they are, and lost is empty.
func WrittenDataAccess(kind, volatility, access string, caps capability.Capabilities) (written, lost string) {
	kept := KeptDataAccess(volatility, access)
	stated := strings.ToUpper(strings.TrimSpace(volatility))
	if stated == "" {
		stated = Volatile
	}
	if kept == "" || caps.Has(capability.UncheckedFunctionDataAccess) || strings.EqualFold(strings.TrimSpace(kind), "procedure") ||
		stated == Immutable || VolatilityFromCatalog("NO", kept) != stated {
		return kept, ""
	}
	return "", kept
}

// Characteristic changes a routine comparison reports that ALTER FUNCTION and
// ALTER PROCEDURE make in place on MySQL and MariaDB.
const (
	DataAccessChange = "data_access"
	SecurityChange   = "security"
	CommentChange    = "comment"
)

// AltersInPlace reports whether a routine whose comparison reports changes,
// declared with security, is changed by ALTER FUNCTION or ALTER PROCEDURE
// rather than dropped and created again: every change is its data access, its
// SQL SECURITY or its COMMENT, and a changed security names DEFINER or
// INVOKER. Any other change, such as the body, the parameters, the return
// type, the deterministic flag or the sql_mode, needs a CREATE.
//
// The ALTER keeps what a CREATE would reset: the definer, the grants on the
// routine and the sql_mode it was created under. The MySQL-family planner
// writes the ALTER exactly where this answers true, and the comparison's
// definer guard lets the change through for the same answer, so the two
// cannot disagree about a routine.
func AltersInPlace(changes map[string]string, security string) bool {
	if len(changes) == 0 {
		return false
	}
	for change := range changes {
		switch change {
		case DataAccessChange, CommentChange:
		case SecurityChange:
			if clause, err := SecurityClause(security); err != nil || clause == "" {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// AlteredDataAccess is the data access characteristic an ALTER FUNCTION or
// ALTER PROCEDURE writes for a routine of kind and volatility whose data
// access is dataAccess, on a target with caps: the one [Characteristics]
// writes into the routine's CREATE, and the one the volatility implies where
// that writes none. ALTER FUNCTION refuses NOT DETERMINISTIC CONTAINS SQL and
// NOT DETERMINISTIC MODIFIES SQL DATA with Error 1418 as CREATE FUNCTION
// does, measured on MySQL 26.10 and MariaDB 12.3 with binary logging on, so
// [WrittenDataAccess] decides both. A pair [Characteristics] refuses is
// refused here too.
func AlteredDataAccess(kind, volatility, dataAccess string, caps capability.Capabilities) (string, error) {
	if _, err := Characteristics(kind, volatility, dataAccess, caps); err != nil {
		return "", err
	}
	if written, _ := WrittenDataAccess(kind, volatility, dataAccess, caps); written != "" {
		return written, nil
	}
	normalized := strings.ToUpper(strings.TrimSpace(volatility))
	if normalized == "" {
		normalized = Volatile
	}
	return impliedDataAccess[normalized], nil
}

// Characteristics returns the characteristic clause for a routine of kind
// ("function" or "procedure") and volatility whose data access is dataAccess,
// as [KeptDataAccess] reads it, on a target with caps. An empty data access,
// the one the volatility implies, and one [WrittenDataAccess] says the target
// is not known to accept write [Characteristic]'s clause.
//
// Any other data access is written with the deterministic flag the volatility
// takes, and the clause reads back as the same volatility and data access. A
// pair with no such cell is refused: STABLE is written NOT DETERMINISTIC NO
// SQL, so a STABLE routine with another data access, or a VOLATILE one with NO
// SQL, would read back as the other volatility and be planned again on every
// run.
func Characteristics(kind, volatility, dataAccess string, caps capability.Capabilities) (string, error) {
	characteristic, err := Characteristic(volatility)
	if err != nil || strings.TrimSpace(dataAccess) == "" {
		return characteristic, err
	}
	access := strings.Join(strings.Fields(strings.ToUpper(dataAccess)), " ")
	if !slices.Contains([]string{NoSQL, ContainsSQL, ReadsSQLData, ModifiesSQLData}, access) {
		return "", fmt.Errorf("unknown routine data access %q: MySQL and MariaDB have %s, %s, %s and %s",
			dataAccess, NoSQL, ContainsSQL, ReadsSQLData, ModifiesSQLData)
	}
	normalized := strings.ToUpper(strings.TrimSpace(volatility))
	if normalized == "" {
		normalized = Volatile
	}
	if impliedDataAccess[normalized] == access {
		return characteristic, nil
	}
	deterministic := "NO"
	if normalized == Immutable {
		deterministic = "YES"
	}
	if VolatilityFromCatalog(deterministic, access) != normalized {
		return "", fmt.Errorf("a %s routine cannot state %s: the pair reads back as volatility %s, "+
			"since %s is written NOT DETERMINISTIC NO SQL", normalized, access,
			VolatilityFromCatalog(deterministic, access), Stable)
	}
	if written, _ := WrittenDataAccess(kind, normalized, access, caps); written == "" {
		return characteristic, nil
	}
	if deterministic == "YES" {
		return "DETERMINISTIC " + access, nil
	}
	return "NOT DETERMINISTIC " + access, nil
}

// VolatilityFromCatalog recovers the volatility that [Characteristic] wrote,
// from the two columns it is visible in.
//
// It is the exact inverse of [Characteristic] over the values that function
// emits, which is what closes the round trip. A routine Ptah did not create
// can land on a cell this mapping reads differently from how its author meant
// it -- a hand-written NOT DETERMINISTIC NO SQL routine reads back as STABLE.
// That is the same trade the encoding makes in the other direction and it
// cannot be avoided while the catalog has no field for the value itself.
func VolatilityFromCatalog(isDeterministic, sqlDataAccess string) string {
	if strings.EqualFold(strings.TrimSpace(isDeterministic), "YES") {
		return Immutable
	}
	if strings.EqualFold(strings.TrimSpace(sqlDataAccess), "NO SQL") {
		return Stable
	}
	return Volatile
}

// Stated is what a routine's characteristics state, as [FromCharacteristics]
// reads them. A value the characteristics do not state is empty, and the
// target's own applies.
type Stated struct {
	// Security is DEFINER or INVOKER.
	Security string
	// Volatility is the volatility the deterministic flag and the data access
	// encode, as [VolatilityFromCatalog] reads them.
	Volatility string
	// DataAccess is the data access the volatility does not imply, as
	// [KeptDataAccess] reads it.
	DataAccess string
}

// FromCharacteristics reads the security mode, the volatility and the data
// access that a routine's characteristics state, as a CREATE statement writes
// them before the body: `SQL SECURITY INVOKER`, `DETERMINISTIC`, `NO SQL`. It
// is the declared counterpart of [VolatilityFromCatalog], [KeptDataAccess]
// and the catalog's SECURITY_TYPE, so a routine read from SQL states what the
// server reports for the same routine, and it reads back what
// [Characteristics] writes.
//
// Where a characteristic is written more than once the last one counts, as on
// the server: measured on MySQL 26.7.0 and MariaDB 12.3.3, `DETERMINISTIC NOT
// DETERMINISTIC` reports NO and `SQL SECURITY INVOKER SQL SECURITY DEFINER`
// reports DEFINER. COMMENT and LANGUAGE are skipped whole, so a comment that
// reads like a characteristic is not taken for one.
func FromCharacteristics(characteristics []string) Stated {
	var stated Stated
	deterministic, dataAccess, statesVolatility := "NO", ContainsSQL, false
	for _, characteristic := range characteristics {
		words := strings.Fields(strings.ToUpper(characteristic))
		if len(words) > 0 && (words[0] == "COMMENT" || words[0] == "LANGUAGE") {
			continue
		}
		for len(words) > 0 {
			switch {
			case hasWords(words, "SQL", "SECURITY", "DEFINER"), hasWords(words, "SQL", "SECURITY", "INVOKER"):
				stated.Security, words = words[2], words[3:]
			case hasWords(words, "NOT", "DETERMINISTIC"):
				deterministic, statesVolatility, words = "NO", true, words[2:]
			case hasWords(words, "DETERMINISTIC"):
				deterministic, statesVolatility, words = "YES", true, words[1:]
			case hasWords(words, "NO", "SQL"), hasWords(words, "CONTAINS", "SQL"):
				dataAccess, statesVolatility, words = strings.Join(words[:2], " "), true, words[2:]
			case hasWords(words, "READS", "SQL", "DATA"), hasWords(words, "MODIFIES", "SQL", "DATA"):
				dataAccess, statesVolatility, words = strings.Join(words[:3], " "), true, words[3:]
			default:
				words = words[1:]
			}
		}
	}
	if statesVolatility {
		stated.Volatility = VolatilityFromCatalog(deterministic, dataAccess)
		stated.DataAccess = KeptDataAccess(stated.Volatility, dataAccess)
	}
	return stated
}

// hasWords reports whether words begins with prefix.
func hasWords(words []string, prefix ...string) bool {
	return len(words) >= len(prefix) && slices.Equal(words[:len(prefix)], prefix)
}

// SecurityClause returns the SQL SECURITY clause for a security mode, and
// refuses a value it cannot render.
//
// An unset value renders no clause, which leaves the server its own default.
// Anything else that is neither DEFINER nor INVOKER is refused rather than
// silently dropped. Dropping it was worse than it looks: a misspelled
// `security="INVKOER"` emitted no clause at all, so MySQL applied DEFINER --
// the broader of the two rights -- the apply succeeded, and the next
// comparison reported `security: DEFINER -> INVKOER` and planned the same
// replacement forever. An operator who asked for invoker rights got definer
// rights and a permanent diff, which is the opposite of what they wrote.
func SecurityClause(security string) (string, error) {
	switch strings.ToUpper(strings.TrimSpace(security)) {
	case "":
		return "", nil
	case "DEFINER":
		return "SQL SECURITY DEFINER", nil
	case "INVOKER":
		return "SQL SECURITY INVOKER", nil
	default:
		return "", fmt.Errorf(
			"unknown function security mode %q: MySQL and MariaDB have DEFINER and "+
				"INVOKER, and omitting the clause makes the server apply DEFINER, "+
				"which is broader than an operator asking for anything else can have meant",
			security)
	}
}

// routineTypeAliases maps a declared type spelling onto the base type the
// catalog reports for it.
//
// The engines canonicalize these themselves; this table only teaches the
// desired side the answer the catalog will give, so the two sides meet. Every
// row was measured by declaring `RETURNS <spelling>` on MySQL 26.7.0 and
// MariaDB 12.3.2 and reading DTD_IDENTIFIER back. Both engines agreed on the
// base type for every row, so one table serves the family; they disagree only
// about the legacy display width, which [NormalizeType] strips separately.
// A spelling belongs here only if the catalog form is decided by the
// declaration ALONE. Two families are deliberately absent and refused instead;
// see [ambiguousRoutineTypes].
var routineTypeAliases = map[string]string{
	"integer":           "int",
	"int4":              "int",
	"int1":              "tinyint",
	"int2":              "smallint",
	"int3":              "mediumint",
	"middleint":         "mediumint",
	"int8":              "bigint",
	"dec":               "decimal",
	"numeric":           "decimal",
	"fixed":             "decimal",
	"bool":              "tinyint",
	"boolean":           "tinyint",
	"double precision":  "double",
	"character":         "char",
	"character varying": "varchar",
	"char varying":      "varchar",
	"float4":            "float",
	"float8":            "double",
	"long":              "mediumtext",
	"long varchar":      "mediumtext",
}

// ambiguousRoutineTypes are declared spellings whose catalog form is NOT
// decided by the declaration alone, mapped to the reason and the unambiguous
// spellings that replace them.
//
// They are refused rather than folded, and refused rather than merely left out
// of [routineTypeAliases], because leaving them out is not neutral: the desired
// side would keep the declared spelling, the catalog would report something
// else, and the comparator would plan the same destructive replacement on every
// apply -- the very drift this package exists to end. A spelling that cannot
// round-trip has to be refused at the point of declaration or it becomes a
// permanent diff.
//
//   - REAL depends on the connection's SQL mode. Measured on MySQL 26.7.0,
//     `RETURNS REAL` reports DTD_IDENTIFIER `double` under the image's default
//     sql_mode and `float` with REAL_AS_FLOAT added to the same session. Folding
//     it to `double` is therefore right for one deployment and wrong for the
//     other, and nothing in the declaration says which. DOUBLE, DOUBLE PRECISION
//     and FLOAT are all mode-independent -- measured under REAL_AS_FLOAT, they
//     still report `double`, `double` and `float` -- so the operator has an
//     unambiguous way to say either thing.
//
//   - The NATIONAL spellings carry a character set that DTD_IDENTIFIER does not
//     show. Measured on the same server, `NATIONAL VARCHAR(10)` and `VARCHAR(10)`
//     BOTH report `varchar(10)`, and they differ only in a column this reader
//     does not select:
//
//     DTD_IDENTIFIER  CHARACTER_SET_NAME  COLLATION_NAME
//     varchar(10)     utf8mb3             utf8mb3_general_ci   <- NATIONAL
//     varchar(10)     utf8mb4             utf8mb4_0900_ai_ci   <- plain
//
//     NCHAR, NVARCHAR and NATIONAL CHAR behave identically. Treating them as
//     equivalent made a real character-set change invisible: switching a
//     parameter between the two spellings produced no modification at all, so
//     the authored change was never applied. Comparing the charset properly
//     needs it read on the catalog side AND derived from the declaration on the
//     desired side, which is a larger change than this one.
var ambiguousRoutineTypes = map[string]string{
	"real": "REAL is read back as `double` or `float` depending on whether the " +
		"connection's sql_mode includes REAL_AS_FLOAT, so Ptah cannot tell which " +
		"type this declaration means; declare DOUBLE or FLOAT",
	"national character":         nationalCharsetReason,
	"national character varying": nationalCharsetReason,
	"national char varying":      nationalCharsetReason,
	"nchar varchar":              nationalCharsetReason,
	"nchar varying":              nationalCharsetReason,
	"national char":              nationalCharsetReason,
	"national varchar":           nationalCharsetReason,
	"nchar":                      nationalCharsetReason,
	"nvarchar":                   nationalCharsetReason,
}

const nationalCharsetReason = "the NATIONAL spellings select the server's national " +
	"character set, which information_schema reports in CHARACTER_SET_NAME rather than " +
	"in the type Ptah compares, so a change to or from one would be invisible; declare " +
	"CHAR or VARCHAR and set the character set on the column or the schema"

// ValidateSignature refuses a routine signature Ptah cannot compare faithfully.
//
// It is the type half of the same rule [Characteristic] and [SecurityClause]
// hold for volatility and the security mode: a value this target cannot
// represent is refused at the point of declaration rather than reinterpreted
// into something that reads back as a different value forever.
func ValidateSignature(parameters, returns string) error {
	if err := validateType(returns); err != nil {
		return fmt.Errorf("return type: %w", err)
	}
	for _, declaration := range splitTopLevel(parameters, ',') {
		_, name, dataType := parameterParts(declaration)
		if name == "" {
			continue
		}
		if err := validateType(dataType); err != nil {
			return fmt.Errorf("parameter %s: %w", name, err)
		}
	}
	return nil
}

func validateType(dataType string) error {
	trimmed := strings.TrimSpace(dataType)
	if trimmed == "" {
		return nil
	}
	base, rest := splitTypeBase(trimmed)
	if reason, ambiguous := ambiguousRoutineTypes[strings.ToLower(base)]; ambiguous {
		return fmt.Errorf("%s cannot be compared faithfully on this target: %s", base, reason)
	}
	// ZEROFILL pads to a width, so the width is the point of the declaration --
	// and when it is left out, the server materializes its own default rather
	// than recording "unspecified". Measured on MySQL 26.7.0 and MariaDB
	// 12.3.2, `INT ZEROFILL` is reported as `int(10) unsigned zerofill` on
	// both, which the desired side cannot predict without a per-type table of
	// engine defaults. Written with a width it round-trips exactly, so the
	// refusal asks for the one thing that makes the declaration decidable.
	if strings.Contains(strings.ToLower(rest), "zerofill") && !strings.HasPrefix(rest, "(") {
		return fmt.Errorf(
			"%s declares ZEROFILL without a display width: the width is what ZEROFILL "+
				"pads to, and the server substitutes its own default, which the "+
				"declaration cannot predict; write the width, as in %s(10) ZEROFILL",
			trimmed, base)
	}
	return nil
}

// integerRoutineTypes are the types whose parenthesized argument is a display
// width rather than a size. Everything else -- varchar(20), decimal(10,2) --
// carries meaning in the parentheses and keeps it.
var integerRoutineTypes = map[string]struct{}{
	"tinyint":   {},
	"smallint":  {},
	"mediumint": {},
	"int":       {},
	"bigint":    {},
}

// NormalizeType canonicalizes one routine type so a desired spelling and a
// catalog spelling of the same type are one string.
//
// It runs on BOTH sides. That is the whole point: normalizing only the catalog
// left `returns="INTEGER"` canonicalized to `integer` on the desired side
// against `int` from information_schema, which
// [compare.FunctionDefinitions] compares exactly, so an already-matching
// function planned another destructive drop and create on every inspection.
//
// Two normalizations happen, and they are independent:
//
//   - The alias is resolved, so `integer`, `int4` and `int` are one type. This
//     is the desired side learning what the catalog will say.
//   - The legacy integer display width is dropped, so `int(11)` and `int` are
//     one type. This is the two ENGINES disagreeing with each other: measured
//     on the same declaration, MySQL 26.7.0 reports `int` where MariaDB 12.3.2
//     reports `int(11)`. Without it the identical schema converged on one and
//     reported a permanent `parameters, returns` diff on the other.
//
// The width is dropped, not the rest: `int(11) unsigned` keeps its unsigned.
func NormalizeType(dataType string) string {
	return NormalizeTypeWithFacts(dataType, TypeFacts{})
}

// TypeFacts supplies database and character-set defaults for routine signatures.
type TypeFacts struct {
	Database          Collation
	DefaultCollations map[string]string
	CharsetAliases    map[string]string
}

// NormalizeTypeWithFacts resolves string types against the connected
// database's charset and collation when those facts are available.
func NormalizeTypeWithFacts(dataType string, facts TypeFacts) string {
	trimmed := strings.TrimSpace(dataType)
	if trimmed == "" {
		return ""
	}

	base, rest := splitTypeBase(trimmed)
	lowered := strings.ToLower(strings.Join(strings.Fields(base), " "))
	if alias, ok := routineTypeAliases[lowered]; ok {
		lowered = alias
	}

	var width string
	if strings.HasPrefix(rest, "(") {
		closing := closeParen(rest)
		if closing < 0 {
			return strings.TrimSpace(lowered + rest)
		}
		width, rest = rest[1:closing], rest[closing+1:]
	}
	suffix := normalizeTypeSuffix(rest)
	charset, suffix := facts.resolveCharset(suffix)

	// The display width is dropped for integers because the two engines
	// disagree about it -- EXCEPT under ZEROFILL, where it stops being a
	// display width and becomes the padding target. Measured on MySQL 26.7.0
	// AND MariaDB 12.3.2, which agree exactly here:
	//
	//	INT(5) ZEROFILL           -> int(5) unsigned zerofill
	//	INT(10) ZEROFILL          -> int(10) unsigned zerofill
	//	INT(5) UNSIGNED ZEROFILL  -> int(5) unsigned zerofill
	//
	// Dropping it collapsed `INT(5) ZEROFILL` and `INT(10) ZEROFILL` onto one
	// `int zerofill`, so changing the padding width produced no modification and
	// was never applied -- a real change made invisible, the same failure as the
	// collapsed volatility. ZEROFILL without a width is refused instead; see
	// [validateType].
	if lowered == "serial" {
		return "bigint unsigned"
	}
	baseType := routineTypeWithWidth(lowered, width, suffix, charset)
	return strings.TrimSpace(baseType + " " + suffix)
}

// routineTypeWithWidth keeps material type arguments and fills in the default
// lengths and scale the catalog supplies.
func routineTypeWithWidth(base, width, suffix, charset string) string {
	if base == "enum" || base == "set" {
		if spelling, ok := mysqlenum.Spelling(base + "(" + width + ")"); ok {
			return spelling
		}
	}
	if _, integer := integerRoutineTypes[base]; integer && !strings.Contains(suffix, "zerofill") {
		return base
	}
	return routineSizedType(base, width, charset)
}

func routineSizedType(base, width, charset string) string {
	args := splitTopLevel(width, ',')
	for i, arg := range args {
		args[i] = strings.TrimSpace(arg)
	}
	width = strings.Join(args, ",")
	switch base {
	case "decimal":
		if width == "" {
			return "decimal(10,0)"
		}
		if len(args) == 1 {
			width += ",0"
		}
	case "binary", "bit", "char":
		if width == "" {
			width = "1"
		}
	case "datetime", "timestamp", "time":
		if width == "0" {
			return base
		}
	case "year":
		if width == "4" {
			return base
		}
	case "float":
		if bits, err := strconv.ParseUint(width, 10, 8); err == nil && bits <= 53 {
			if bits <= 24 {
				return "float"
			}
			return "double"
		}
	case "text":
		if tier := textTier(width, charset); tier != "" {
			return tier
		}
	}
	if width == "" {
		return base
	}
	return base + "(" + width + ")"
}

func textTier(width, charset string) string {
	characters, err := strconv.ParseUint(width, 10, 32)
	maxWidth := mysqlcharset.MaxWidth(charset)
	if err != nil || maxWidth <= 0 {
		return ""
	}
	switch size := characters * uint64(maxWidth); {
	case size <= 255:
		return "tinytext"
	case size <= 65535:
		return "text"
	case size <= 16777215:
		return "mediumtext"
	default:
		return "longtext"
	}
}

// resolveCharset returns the effective character set and the suffix needed to
// distinguish it from the database default. Keep other attributes as written.
func (f TypeFacts) resolveCharset(suffix string) (charset, canonicalSuffix string) {
	var collation string
	var kept []string
	words := strings.Fields(suffix)
	for i := 0; i < len(words); i++ {
		switch word := words[i]; {
		case word == "charset" && i+1 < len(words):
			i++
			charset = strings.Trim(words[i], "`'\"")
		case word == "collate" && i+1 < len(words):
			i++
			collation = strings.Trim(words[i], "`'\"")
		case word != "signed":
			kept = append(kept, word)
		}
	}
	if charset == "" {
		if collation != "" {
			kept = append(kept, "collate", collation)
		}
		return f.Database.Charset, strings.Join(kept, " ")
	}
	if alias := f.CharsetAliases[charset]; alias != "" {
		charset = alias
	} else if charset == "utf8" && f.CharsetAliases == nil {
		charset = "utf8mb3"
	}
	defaultCollation := f.DefaultCollations[charset]
	if collation == "" {
		collation = defaultCollation
	}
	if charset == "binary" {
		kept = append(kept, "charset binary")
	} else if clause := strings.TrimSpace(CharacterSetClause(Collation{Charset: charset, Collation: collation}, f.Database, defaultCollation)); clause != "" {
		kept = append(kept, clause)
	}
	return charset, strings.Join(kept, " ")
}

// normalizeTypeSuffix canonicalizes the attributes trailing a routine type.
//
// ZEROFILL implies UNSIGNED, and both engines write that implication out:
// `INT(5) ZEROFILL` is reported as `int(5) unsigned zerofill`. The desired side
// carries whatever the operator typed, so without this a faithful declaration
// still reported drift against the catalog on every inspection.
func normalizeTypeSuffix(suffix string) string {
	lowered := strings.ToLower(strings.TrimSpace(suffix))
	if lowered == "" {
		return ""
	}
	if !strings.Contains(lowered, "zerofill") {
		// CHARACTER SET and CHARSET are one clause, and [CharacterSetClause]
		// writes the second.
		return strings.ReplaceAll(strings.Join(strings.Fields(lowered), " "), "character set ", "charset ")
	}
	return "unsigned zerofill"
}

// closeParen returns the index of the ")" closing the "(" at the start of s, or
// -1. Parentheses and quotes inside a quoted literal do not count.
func closeParen(s string) int {
	depth := 0
	for i := 0; i < len(s); i++ {
		if quote := s[i]; quote == '\'' || quote == '"' || quote == '`' {
			i = skipQuoted(s, i)
			continue
		}
		switch s[i] {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

// skipQuoted returns the index of the closing quote of the literal that opens
// at start, or len(s)-1 when the literal is unterminated. Both escape forms the
// engines accept are honored: a doubled quote and a backslash.
func skipQuoted(s string, start int) int {
	quote := s[start]
	for i := start + 1; i < len(s); i++ {
		if s[i] == '\\' {
			i++
			continue
		}
		if s[i] == quote {
			if i+1 < len(s) && s[i+1] == quote {
				i++
				continue
			}
			return i
		}
	}
	return len(s) - 1
}

// splitTopLevel splits s at every separator outside parentheses and outside a
// quoted literal.
//
// A routine parameter list is not a comma-separated list of anything simple:
// `p ENUM('x,y')` holds a comma that belongs to the member, and
// `d DECIMAL(10,2)` holds one that belongs to the type. Splitting on every
// comma turned the first into two parameters and reassembled it as
// `p enum('x, y')`, which made `ENUM('x,y')` and `ENUM('x','y')` -- genuinely
// different member sets, and reported as such by both catalogs -- normalize to
// the same string, so changing one to the other produced no modification.
func splitTopLevel(s string, separator byte) []string {
	var (
		parts []string
		depth int
		start int
	)
	for i := 0; i < len(s); i++ {
		if quote := s[i]; quote == '\'' || quote == '"' || quote == '`' {
			i = skipQuoted(s, i)
			continue
		}
		switch s[i] {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case separator:
			if depth == 0 {
				parts = append(parts, s[start:i])
				start = i + 1
			}
		}
	}
	return append(parts, s[start:])
}

// splitTypeBase separates a type's name from its parenthesized argument and
// any trailing attributes.
//
// Multi-word base names are why this is not a split on the first space:
// `double precision` and `character varying(20)` are one type name each, and
// cutting at the first space would leave `double` and `character` to be
// resolved as if the second word were an attribute like `unsigned`.
func splitTypeBase(dataType string) (base, rest string) {
	if open := strings.Index(dataType, "("); open >= 0 {
		return strings.Join(strings.Fields(dataType[:open]), " "), dataType[open:]
	}
	fields := strings.Fields(dataType)
	for size := min(len(fields), 2); size >= 1; size-- {
		candidate := strings.ToLower(strings.Join(fields[:size], " "))
		_, isAlias := routineTypeAliases[candidate]
		// The ambiguous table is consulted too, or `NATIONAL VARCHAR` written
		// without a length would split at the space and be validated as the
		// base name `national`, which is in neither table -- so the refusal
		// would not fire and the spelling would pass through unnoticed.
		_, isAmbiguous := ambiguousRoutineTypes[candidate]
		if isAlias || isAmbiguous {
			return strings.Join(fields[:size], " "), strings.Join(fields[size:], " ")
		}
	}
	return fields[0], strings.Join(fields[1:], " ")
}

// NormalizeParameterList applies [NormalizeType] to every declaration in a
// comma-separated routine parameter list, and writes each parameter's name as
// [ParameterName] does.
//
// The list is the same shape on both sides -- the reader builds `name type`
// pairs from information_schema.PARAMETERS and the desired side carries the
// operator's `params="a INTEGER"` -- so normalizing it here is what makes
// `a integer` and `a int` one signature, and a name written bare or between
// backquotes one name. A procedure parameter's mode, IN, OUT or INOUT, stays
// in front of its name.
func NormalizeParameterList(parameters string) string {
	return NormalizeParameterListWithFacts(parameters, TypeFacts{})
}

// NormalizeParameterListWithFacts applies [NormalizeTypeWithFacts] to each
// parameter without changing its name or argument mode.
func NormalizeParameterListWithFacts(parameters string, facts TypeFacts) string {
	trimmed := strings.TrimSpace(parameters)
	if trimmed == "" {
		return ""
	}
	declarations := splitTopLevel(trimmed, ',')
	normalized := make([]string, 0, len(declarations))
	for _, declaration := range declarations {
		mode, name, dataType := parameterParts(declaration)
		if name == "" && dataType == "" {
			continue
		}
		if name == "" {
			normalized = append(normalized, NormalizeTypeWithFacts(dataType, facts))
			continue
		}
		normalized = append(normalized, mode+ParameterName(unquoteName(name))+" "+NormalizeTypeWithFacts(dataType, facts))
	}
	return strings.Join(normalized, ", ")
}

// parameterMode reports whether word is a procedure parameter's mode.
func parameterMode(word string) bool {
	switch strings.ToUpper(word) {
	case "IN", "OUT", "INOUT":
		return true
	}
	return false
}

// splitParameterDeclaration separates `name type` at the first space that is
// not inside a quoted literal or parentheses.
//
// It is not strings.Fields followed by a Join, which is what this replaces:
// that rebuilds the type with single spaces everywhere, so a member value
// written `ENUM('x,  y')` came back as `ENUM('x, y')` and a change to the
// spacing inside a literal became invisible. Splitting once, and keeping the
// remainder verbatim, leaves the type's own bytes alone -- which matters
// because those bytes are the value being compared.
func splitParameterDeclaration(declaration string) (name, dataType string) {
	trimmed := strings.TrimSpace(declaration)
	if trimmed == "" {
		return "", ""
	}
	for i := 0; i < len(trimmed); i++ {
		if quote := trimmed[i]; quote == '\'' || quote == '"' || quote == '`' {
			i = skipQuoted(trimmed, i)
			continue
		}
		if trimmed[i] == '(' {
			break
		}
		if trimmed[i] == ' ' || trimmed[i] == '\t' || trimmed[i] == '\n' {
			return trimmed[:i], strings.TrimSpace(trimmed[i+1:])
		}
	}
	return "", trimmed
}

// parameterParts keeps validation and comparison on the same type when
// a procedure declares the parameter mode.
func parameterParts(declaration string) (mode, name, dataType string) {
	name, dataType = splitParameterDeclaration(declaration)
	if parameterMode(name) {
		if moded, rest := splitParameterDeclaration(dataType); moded != "" {
			return name + " ", moded, rest
		}
	}
	return "", name, dataType
}
