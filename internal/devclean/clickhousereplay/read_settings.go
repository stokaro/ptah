package clickhousereplay

import (
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/lexer"
)

// Some settings hold text the server reads as SQL, or as the name of a table
// or a database, and some change what every later read of the session returns.
// Measured on 26.11 and 24.10 against 127.0.0.1:9:
//
//   - SELECT s FROM t SETTINGS additional_result_filter = '(SELECT count()
//     FROM url(...)) >= 0' dials the address, in CREATE VIEW ... SETTINGS and
//     after a session SET too. The guard reads the filter as a string, so
//     nothing it checks sees the url call.
//   - SET additional_result_filter = '0' leaves every later SELECT of the
//     session empty, the formatQuery question the guard asks the server and
//     the catalog reads of the run included.
//   - SET limit = 1 cuts every later read of the session to one row.
//   - On 26.11, SET database = 'x' is USE: a later unqualified CREATE TABLE
//     creates the table in x.

// sqlTextSettings are the settings of either line, read from system.settings,
// whose value is SQL text, or a table or a database the server reads: a
// filter, a sort, a select list, a custom key, the table a query without FROM
// reads, and the current database. A SET of one is refused on every run,
// since it changes every later statement of the session and the guard's own
// reads with it. The same setting in a statement's SETTINGS is refused on a
// run that does not trust its SQL: the guard does not read what the text
// does, as it does not read a table function's URL.
var sqlTextSettings = map[string]bool{
	"additional_result_filter": true, "additional_table_filters": true, "parallel_replicas_custom_key": true,
	"cluster_table_function_pushed_down_filter": true, "database": true, "filter": true,
	"implicit_table_at_top_level": true, "order": true, "select": true, "sort": true,
}

// sessionReadSettings are the settings that change what every later read of
// the session returns: limit and offset, and an overflow mode other than
// throw, which ends a read early and returns what it has. A SET of one is
// refused on every run. The same setting in a statement's SETTINGS changes
// only that statement and replays. final is left alone: it changes what a
// read of a ReplacingMergeTree or a CollapsingMergeTree table returns, and
// the guard's reads are of the catalog.
var sessionReadSettings = map[string]bool{"limit": true, "offset": true}

// formatOverrideSettings are the settings of 26.11 that replace the format a
// statement names; 24.10 has none of them (code 115). Measured on 26.11,
// `INSERT INTO s SETTINGS input_format = 'Values' FORMAT CSV (concat('ev-',
// toString(1+1)))` stores ev-2, and so do SETTINGS format = 'Values' before
// FORMAT TSV and a session SET input_format = 'Values' before such an INSERT:
// the server evaluates the rows as Values expressions, and a url call there
// dials. The guard reads the rows of a CSV or TSV INSERT as data and leaves
// them out ([sqlTokens]). output_format replaces the format of every result.
// A SET of one is refused on every run, and the same setting in a statement's
// SETTINGS on a run that does not trust its SQL.
//
// The input_format_values_* settings are left alone. They narrow what Values
// evaluates: with input_format_values_interpret_expressions and
// input_format_values_deduce_templates_of_expressions both 0, both lines refuse
// an expression in a row (code 344), and the guard reads every Values row as
// evaluated whatever they say.
var formatOverrideSettings = map[string]bool{"format": true, "input_format": true, "output_format": true}

// refusedSetting is a setting assignment [readSettingAssignment] refuses.
type refusedSetting struct {
	// name is the setting's name, lower case.
	name string
	// reason says why the assignment is refused.
	reason string
	// everyRun reports a refusal that a run trusting its SQL keeps.
	everyRun bool
}

const (
	sqlTextReason = "the server reads its value as SQL, or as the name of a table or a database, " +
		"and the guard does not read what that text does"
	sessionReadReason = "it changes what every later read of the session returns, the guard's own reads included"
	mapValueReason    = "its value is a map, which the guard does not read: the map-valued query setting " +
		"both lines have, additional_table_filters, maps a table to a filter in SQL"
	formatOverrideReason = "it replaces the format the statement names, so the server reads the statement's rows " +
		"in a format the guard did not read them with: with input_format = 'Values', the rows of FORMAT CSV " +
		"are SQL expressions the server evaluates"
	pageReason = "every later query of the session pages its result: without limit the server refuses each one " +
		"(code 36 on 26.11), and with limit each read skips (page - 1) * limit rows, the guard's own reads included"
)

// readSettingAssignment reads the assignments of a SET and of every SETTINGS
// clause in tokens and returns the first one the guard refuses:
//
//   - a value that is a map, {...}, in a SET or in SETTINGS, on every run;
//   - a [sqlTextSettings] or [formatOverrideSettings] setting, in a SET on
//     every run and in SETTINGS on a run that does not trust its SQL;
//   - in a SET, page, a [sessionReadSettings] setting or an overflow mode
//     other than throw, on every run.
//
// A name is read as the server reads it, quoted or not, and compared in any
// letter case. Only the statement's SQL is read: the rows of an INSERT whose
// rows follow its header are data, so a CSV row that holds the word SETTINGS
// is not a settings clause ([sqlTokens]).
func readSettingAssignment(tokens []lexer.Token) (refusedSetting, bool) {
	tokens = sqlTokens(tokens)
	session := keywordAt(tokens, 0, "SET")
	var lists []int
	if session {
		lists = append(lists, 1)
	}
	for index := range tokens {
		if keywordAt(tokens, index, "SETTINGS") {
			lists = append(lists, index+1)
		}
	}
	for _, start := range lists {
		inSet := session && start == 1
		assignments, _ := settingAssignments(tokens, start)
		for _, assignment := range assignments {
			name := strings.ToLower(tokenText(tokens[assignment.name]))
			switch {
			case assignment.value < len(tokens) && tokens[assignment.value].MatchOperatorValue("{"):
				return refusedSetting{name: name, reason: mapValueReason, everyRun: true}, true
			case sqlTextSettings[name]:
				return refusedSetting{name: name, reason: sqlTextReason, everyRun: inSet}, true
			case formatOverrideSettings[name]:
				return refusedSetting{name: name, reason: formatOverrideReason, everyRun: inSet}, true
			case inSet && name == "page":
				return refusedSetting{name: name, reason: pageReason, everyRun: true}, true
			case inSet && (sessionReadSettings[name] || overflowModeOtherThanThrow(tokens, assignment, name)):
				return refusedSetting{name: name, reason: sessionReadReason, everyRun: true}, true
			}
		}
	}
	return refusedSetting{}, false
}

// overflowModeOtherThanThrow reports an assignment of an overflow mode, such
// as result_overflow_mode, to anything but the string throw.
func overflowModeOtherThanThrow(tokens []lexer.Token, assignment settingAssignment, name string) bool {
	if !strings.HasSuffix(name, "_overflow_mode") && !strings.HasSuffix(name, "_overflow_mode_leaf") {
		return false
	}
	value := assignment.value
	return value >= len(tokens) || tokens[value].Type != lexer.TokenString || strings.HasPrefix(tokens[value].Value, `"`) ||
		!strings.EqualFold(tokenText(tokens[value]), "throw")
}

// refuseReadSetting refuses a statement that sets a setting
// [readSettingAssignment] refuses. A run that trusts its SQL
// ([replay.Scope.TrustedSQL]) keeps only the refusals that hold on every run.
func refuseReadSetting(tokens []lexer.Token, scope replay.Scope) error {
	setting, refused := readSettingAssignment(tokens)
	if !refused || scope.TrustedSQL && !setting.everyRun {
		return nil
	}
	return &replay.Refusal{
		Dialect:   platform.ClickHouse,
		Operation: setting.name + " setting",
		Reason:    setting.reason,
		Remedy:    "leave the setting out of the migration",
	}
}
