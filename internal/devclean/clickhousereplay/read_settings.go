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

// grammarSettings are the settings that change where the server's reading of
// a statement's text as SQL begins or ends, with the reason each is refused.
// The guard reads every statement as ClickHouse SQL that begins with the
// word that names it, and the rows of an INSERT as data, so a setting that
// moves either line makes it read a statement as something it is not. Set to
// anything but 0 or false, in a SET or in SETTINGS, one is refused on every
// run, as a SET of dialect is (dialect_setting.go). 26.11 and 24.10 both list
// them, as Bool.
//
// The other settings of 26.11 whose names speak of a dialect, a parser or a
// syntax move neither line. enable_*_dialect and polyglot_dialect only enable
// or tune a value of dialect; max_parser_depth, max_parser_backtracks and
// max_query_size are limits whose breach fails the statement (measured: with
// max_query_size = 40, an INSERT whose SQL is longer fails with code 62 on both
// lines); allow_deprecated_syntax_for_merge_tree accepts an older spelling of
// an engine's arguments; allow_archive_path_syntax changes how a file path
// reads, and the table functions that take one are refused on a run that does
// not trust its SQL; readonly makes later writes fail (measured: code 164 on
// 26.11), which fails the run, and the shadow's cleanup still removes what the
// run created.
var grammarSettings = map[string]string{
	"allow_settings_after_format_in_insert": "the server reads a SETTINGS list after an INSERT's FORMAT name or " +
		"VALUES keyword as settings of the statement, where the guard reads it as the statement's rows",
	"implicit_select": "the server runs a statement that begins with an expression as a SELECT " +
		"(measured: `1 + 2` returns 3 on 26.11 and 24.10), where the guard reads a statement by the word it begins with",
}

// queryCacheSettings are the settings that turn on the server's query cache.
// Set to anything but 0 or false, one is refused on a run that does not trust
// its SQL. Measured on 26.11: with `SETTINGS use_query_cache = 1,
// query_cache_ttl = 999999999, query_cache_share_between_users = 1` the
// server keeps a result past `DROP TABLE ... SYNC`, for every user, and a
// later replay on a dev database of the same name read the earlier run's
// rows from it. query_cache_ttl and the other query_cache_* settings do
// nothing while the cache is off.
var queryCacheSettings = map[string]bool{"use_query_cache": true, "enable_writes_to_query_cache": true}

// refusedSetting is a setting assignment [readSettingAssignment] refuses.
type refusedSetting struct {
	// name is the setting's name, lower case.
	name string
	// reason says why the assignment is refused.
	reason string
	// everyRun reports a refusal that a run trusting its SQL keeps.
	everyRun bool
	// placeholder reports a value that is a query parameter placeholder,
	// refused for that ([placeholderReason]) rather than for the setting.
	placeholder bool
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
	queryCacheReason = "it lets the server keep the statement's result in a cache that outlives the run and the dev " +
		"database, and that a later statement reading a table of the same name may read instead of the table"
)

// readSettingAssignment reads the assignments of a SET and of every SETTINGS
// clause in tokens ([settingsLists]) and returns the first one the guard
// refuses:
//
//   - a value that is a query parameter placeholder, {name:Type}, or a map,
//     {...}, in a SET or in SETTINGS, on every run;
//   - a [sqlTextSettings] or [formatOverrideSettings] setting, in a SET on
//     every run and in SETTINGS on a run that does not trust its SQL;
//   - in a SET, page, a [sessionReadSettings] setting or an overflow mode
//     other than throw, on every run;
//   - a [grammarSettings] setting set to anything but 0 or false, on every
//     run;
//   - a [queryCacheSettings] setting set to anything but 0 or false, on a run
//     that does not trust its SQL.
//
// A name is read as the server reads it, quoted or not, and compared in any
// letter case. Only the statement's SQL is read: the rows of an INSERT whose
// rows follow its header are data, so a CSV row that holds the word SETTINGS
// is not a settings clause ([sqlTokens]). A name written without a value is
// read only where it is a boolean, a [grammarSettings] or a
// [queryCacheSettings] one: the server refuses every other setting without a
// value ([booleanSettingTypes]), so such a name sets nothing. In `INSERT INTO
// settings FORMAT Values`, as the server prints the rows of a table called
// settings, FORMAT is the word after the table's name.
func readSettingAssignment(tokens []lexer.Token) (refusedSetting, bool) {
	tokens = sqlTokens(tokens)
	for _, list := range settingsLists(tokens) {
		inSet := list.session
		for _, assignment := range list.assignments {
			name := strings.ToLower(assignment.name)
			if assignment.value == noValue && grammarSettings[name] == "" && !queryCacheSettings[name] {
				continue
			}
			if refused, ok := braceValueRefusal(tokens, assignment, name); ok {
				return refused, true
			}
			switch {
			case grammarSettings[name] != "" && !setToFalse(tokens, assignment):
				return refusedSetting{name: name, reason: grammarSettings[name], everyRun: true}, true
			case queryCacheSettings[name] && !setToFalse(tokens, assignment):
				return refusedSetting{name: name, reason: queryCacheReason}, true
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

// braceValueRefusal refuses an assignment whose value opens with a brace, on
// every run: a query parameter placeholder ([placeholderAt]), which the server
// fills in after the guard reads the statement, or a map, which the guard does
// not read.
func braceValueRefusal(tokens []lexer.Token, assignment settingAssignment, name string) (refusedSetting, bool) {
	switch {
	case assignment.value == noValue || assignment.value >= len(tokens) || !tokens[assignment.value].MatchOperatorValue("{"):
		return refusedSetting{}, false
	case placeholderAt(tokens, assignment.value):
		return refusedSetting{name: name, everyRun: true, placeholder: true}, true
	default:
		return refusedSetting{name: name, reason: mapValueReason, everyRun: true}, true
	}
}

// overflowModeOtherThanThrow reports an assignment of an overflow mode, such
// as result_overflow_mode, to anything but the string throw.
func overflowModeOtherThanThrow(tokens []lexer.Token, assignment settingAssignment, name string) bool {
	if !strings.HasSuffix(name, "_overflow_mode") && !strings.HasSuffix(name, "_overflow_mode_leaf") {
		return false
	}
	value := assignment.value
	return value == noValue || value >= len(tokens) || tokens[value].Type != lexer.TokenString || strings.HasPrefix(tokens[value].Value, `"`) ||
		!strings.EqualFold(tokenText(tokens[value]), "throw")
}

// setToFalse reports an assignment whose value is the number 0 or the word
// false, in any letter case, and nothing else. A name written without a value
// is set to true.
func setToFalse(tokens []lexer.Token, assignment settingAssignment) bool {
	value := assignment.value
	if value == noValue || value >= len(tokens) || afterSettingValue(tokens, value) != value+1 {
		return false
	}
	token := tokens[value]
	return token.Type == lexer.TokenIdentifier && (token.Value == "0" || strings.EqualFold(token.Value, "false"))
}

// refuseReadSetting refuses a statement that sets a setting
// [readSettingAssignment] refuses. A run that trusts its SQL
// ([replay.Scope.TrustedSQL]) keeps only the refusals that hold on every run.
func refuseReadSetting(tokens []lexer.Token, scope replay.Scope) error {
	setting, refused := readSettingAssignment(tokens)
	if !refused || scope.TrustedSQL && !setting.everyRun {
		return nil
	}
	if setting.placeholder {
		return queryParameterRefusal("query parameter", placeholderReason)
	}
	return &replay.Refusal{
		Dialect:   platform.ClickHouse,
		Operation: setting.name + " setting",
		Reason:    setting.reason,
		Remedy:    "leave the setting out of the migration",
	}
}
