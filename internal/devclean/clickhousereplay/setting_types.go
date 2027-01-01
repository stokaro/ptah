package clickhousereplay

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/lexer"
)

// A setting whose value is text can make the server read SQL or write a file
// that no clause of the statement names. Measured on 26.11:
//
//   - `INSERT INTO s SETTINGS format_schema_source = 'query', format_schema =
//     'SELECT throwIf(1, ''ran'')', format_schema_message_name = 'M' FORMAT
//     Protobuf x` fails with code 395 'ran': the server runs the query the
//     setting holds, and keeps the schema a successful one returns under
//     format_schemas/__cache__, which the cleanup does not remove. CapnProto
//     reads it the same way, and a session SET does it for every later
//     INSERT of those formats. 24.10 has no such setting (code 115).
//   - `INSERT INTO s SETTINGS input_format_record_errors_file_path = 'x.log',
//     input_format_allow_errors_num = 5 FORMAT CSV` with one bad row writes
//     user_files/x.log, which nothing removes; 24.10 writes it too.
//
// So on a run that does not trust its SQL the guard accepts a setting by its
// type, read from the server's system.settings on the session the run
// executes on: a number, a boolean or a span of time ([numericSettingTypes]),
// an overflow mode set to throw ([settingCatalog.throwsAtALimit]), or a setting
// of another type that [allowedTextSettings] lists. Every other setting is
// refused: a string, a map, an enumeration, and a name the server
// does not list. The guard does not look for the settings that do harm, since
// a list of them is only as current as the last server it was measured on.
//
// The refusals of read_settings.go hold beside this rule and are not undone by
// it: limit, offset and page are numbers, and a SET of one is refused on every
// run, since it changes how the guard's own reads of the session return.

// numericSettingTypes are the setting types whose value is a number, a
// boolean or a span of time, some of them with the word auto as a value too.
// Measured with `SELECT DISTINCT type FROM system.settings`, 26.11 has every
// one of them and 24.10 all but BoolAuto, BoolForce, DoubleAuto, FloatAuto and
// Int32.
var numericSettingTypes = map[string]bool{
	"Bool": true, "BoolAuto": true, "BoolForce": true,
	"Double": true, "DoubleAuto": true, "Float": true, "FloatAuto": true,
	"Int32": true, "Int64": true, "MaxThreads": true, "NonZeroUInt64": true, "UInt64": true, "UInt64Auto": true,
	"Milliseconds": true, "Seconds": true,
}

// allowedTextSettings are the settings of an enumeration or a time zone type
// that a migration writes and that do nothing outside the statement that sets
// them, or the session a SET holds for. A setting joins this list only with a
// reason.
var allowedTextSettings = map[string]bool{
	// date_time_input_format says how text becomes a DateTime in the rows and
	// literals the statement reads: basic, best_effort or best_effort_us.
	// Measured on 24.10, `INSERT INTO d VALUES ('2024-01-02T03:04:05Z')` fails
	// with code 6 under basic and stores the row under best_effort, so a
	// migration that inserts ISO 8601 times sets it.
	"date_time_input_format": true,
	// distributed_ddl_output_mode says how the result of an ON CLUSTER query
	// reads: a table of hosts, nothing, or NULL for a host that did not
	// answer. The guard refuses ON CLUSTER, so in a replay it changes no
	// result. A migration written for a cluster sets it beside the DDL.
	"distributed_ddl_output_mode": true,
	// join_algorithm chooses how a JOIN of the statement runs over the tables
	// the statement names, which the guard has read: hash, partial_merge,
	// grace_hash and the others return the same rows, and spill to the
	// server's temporary files at most, which the server removes when the
	// query ends. An INSERT ... SELECT of a migration sets it for a large join.
	"join_algorithm": true,
	// session_timezone gives now() and the DateTime values the session parses
	// and prints a time zone. The server takes only a name its time zone data
	// holds: measured on both lines, '/etc/passwd' and '../../../../etc/passwd'
	// fail with code 36. It does not reach a table: under 'Asia/Tokyo', a
	// DateTime column and a DEFAULT now() are created as DateTime, and read
	// back the same.
	"session_timezone": true,
}

// settingCatalog is what the guard knows of the dev server's settings, read
// from the session a run executes on.
type settingCatalog struct {
	// types maps the name of each setting system.settings lists, aliases
	// included, to its type.
	types map[string]string
	// storage holds the names system.merge_tree_settings lists.
	storage map[string]bool
	// unread says why the catalog was not read, or is "" when it was.
	unread string
}

// noSessionSettings is the catalog of the guard before a session is read.
var noSessionSettings = settingCatalog{unread: "no session was read to take the types from"}

const (
	settingTypesQuery    = `SELECT arrayStringConcat(groupArray(concat(name, '\t', type)), '\n') FROM system.settings`
	storageSettingsQuery = `SELECT arrayStringConcat(groupArray(name), '\n') FROM system.merge_tree_settings`
)

// readSettingCatalog reads the names and types of session's settings, and
// the names of its MergeTree settings. A read that fails, or a system.settings
// that lists nothing, leaves the catalog unread, and every setting refused on
// a run that does not trust its SQL.
func readSettingCatalog(ctx context.Context, session replay.Session) settingCatalog {
	var types, storage string
	if err := session.QueryRowContext(ctx, settingTypesQuery).Scan(&types); err != nil {
		return settingCatalog{unread: fmt.Sprintf("Ptah could not read the server's system.settings: %v", err)}
	}
	if err := session.QueryRowContext(ctx, storageSettingsQuery).Scan(&storage); err != nil {
		return settingCatalog{unread: fmt.Sprintf("Ptah could not read the server's system.merge_tree_settings: %v", err)}
	}
	catalog := settingCatalog{types: make(map[string]string), storage: make(map[string]bool)}
	for line := range strings.Lines(types) {
		if name, settingType, ok := strings.Cut(strings.TrimSuffix(line, "\n"), "\t"); ok {
			catalog.types[name] = settingType
		}
	}
	for line := range strings.Lines(storage) {
		catalog.storage[strings.TrimSuffix(line, "\n")] = true
	}
	if len(catalog.types) == 0 {
		return settingCatalog{unread: "the server's system.settings listed no setting"}
	}
	return catalog
}

// refusal says why the guard refuses the setting name, or returns "" when it
// accepts it. A name is compared as the server compares it, in its letter
// case: measured on both lines, SET MAX_THREADS = 2 is an unknown setting
// (code 115).
func (c settingCatalog) refusal(name string) string {
	if c.unread != "" {
		return "the guard accepts a setting by its type on the server, and " + c.unread
	}
	settingType, listed := c.types[name]
	switch {
	case !listed:
		return "the server's system.settings lists no setting of that name, so the guard cannot read its type"
	case numericSettingTypes[settingType] || allowedTextSettings[name]:
		return ""
	}
	allowed := slices.Sorted(maps.Keys(allowedTextSettings))
	return "its type on the server is " + settingType + ", and a run that does not trust its SQL accepts " +
		"a setting of a number, boolean or time span type, an overflow mode set to throw, or one of " + strings.Join(allowed[:len(allowed)-1], ", ") +
		" and " + allowed[len(allowed)-1] +
		": a setting of text can make the server run SQL or write a file that no clause of the statement names"
}

// throwsAtALimit reports an assignment that sets an overflow mode to throw: the
// statement then fails at a limit that would cut its result short, and the mode
// does nothing else. A plan that adds a CHECK sets three of them on its scans, so
// that a limit in the user's settings cannot hide a row the CHECK refuses.
func (c settingCatalog) throwsAtALimit(tokens []lexer.Token, assignment settingAssignment) bool {
	return c.types[assignment.name] == "OverflowMode" && slices.Contains(overflowModeSettings, assignment.name) &&
		!overflowModeOtherThanThrow(tokens, assignment, assignment.name)
}

// booleanSettingTypes are the setting types whose setting 26.11 sets to true
// when a list names it without a value. Measured on 26.11, a name without a
// value is refused for every other type with code 53, MaxThreads, Double,
// String, Map and OverflowMode among them, and a name system.settings does not
// list with code 115, a custom setting's included (`SELECT 1 SETTINGS SQL_x`).
// 24.10 refuses any name without a value as a syntax error. BoolAuto and
// BoolForce were not measured and are counted here, which reads more lists.
var booleanSettingTypes = map[string]bool{"Bool": true, "BoolAuto": true, "BoolForce": true}

// namesNoSetting reports a list the server does not read as settings: not a
// SET's nor a table's storage settings, with no name given a value, and with
// a name the server refuses without one, as a setting it does not list or of a
// type other than [booleanSettingTypes]. Such a list cannot run as settings,
// so it holds the statement's own words: in `CREATE TABLE k (id UInt64,
// settings String)`, `ADD COLUMN settings String` or `INSERT INTO settings
// VALUES`, the word settings names a column or a table, and the guard reads
// the word after it as a setting with no value. A list read before a session
// is read is a list.
func (c settingCatalog) namesNoSetting(list settingsList) bool {
	if c.unread != "" || list.session || list.storage {
		return false
	}
	refused := false
	for _, assignment := range list.assignments {
		if assignment.value != noValue {
			return false
		}
		if settingType, listed := c.types[assignment.name]; !listed || !booleanSettingTypes[settingType] {
			refused = true
		}
	}
	return refused
}

// storageRefusal is [settingCatalog.refusal] for the setting name in a list
// of a table's storage settings ([settingsList.storage]). A MergeTree setting
// there is the table's, and the scan of storage_settings.go reads it, and a
// name system.settings does not list is a setting of another table engine,
// which the server checks. Measured on 26.11, a query setting there is the
// statement's: `ENGINE = MergeTree ORDER BY a SETTINGS index_granularity =
// 8192, max_threads = 2, log_comment = 'x'` creates the table with
// index_granularity alone. 24.10 refuses a query setting there (code 115).
func (c settingCatalog) storageRefusal(name string) string {
	if c.unread != "" {
		return c.refusal(name)
	}
	if _, listed := c.types[name]; !listed || c.storage[name] {
		return ""
	}
	return c.refusal(name)
}

// refuseUntypedSetting refuses, on a run that does not trust its SQL, a
// statement that sets a setting settings refuses, and a statement with a list
// of settings the guard does not read to its end. Only the statement's SQL is
// read ([sqlTokens]), and a list the server does not read as settings is
// skipped ([settingCatalog.namesNoSetting]).
func refuseUntypedSetting(tokens []lexer.Token, scope replay.Scope, settings settingCatalog) error {
	if scope.TrustedSQL {
		return nil
	}
	tokens = sqlTokens(tokens)
	for _, list := range settingsLists(tokens) {
		if settings.namesNoSetting(list) {
			continue
		}
		if !list.readable {
			return &replay.Refusal{
				Dialect:   platform.ClickHouse,
				Operation: "settings list",
				Reason: "the guard does not read the list to its end, so it cannot tell which settings " +
					"the statement sets",
				Remedy: "write each setting as name = literal, and end the list where its clause ends",
			}
		}
		for _, assignment := range list.assignments {
			if settings.throwsAtALimit(tokens, assignment) {
				continue
			}
			reason := settings.refusal(assignment.name)
			if list.storage {
				reason = settings.storageRefusal(assignment.name)
			}
			if reason != "" {
				return &replay.Refusal{
					Dialect:   platform.ClickHouse,
					Operation: assignment.name + " setting",
					Reason:    reason,
					Remedy:    "leave the setting out of the migration",
				}
			}
		}
	}
	return nil
}

// settingsList is the list of settings after a SET that begins a statement,
// or after a SETTINGS keyword.
type settingsList struct {
	assignments []settingAssignment
	// session reports the list of a SET, which holds for the rest of the
	// session.
	session bool
	// storage reports a list of a table's storage settings: the list that
	// ends an engine clause, or a list in parentheses inside the statement's
	// own, after a column or a projection.
	storage bool
	// readable reports a list read to a token that may end it: the end of a
	// SET, the parenthesis that closes a list in parentheses, or what
	// [endsSettingsList] accepts. A list that ends anywhere else may hold
	// settings the guard did not read.
	readable bool
}

// settingsLists reads every list of settings in tokens: a SET that begins
// the statement, and each SETTINGS keyword, followed by a list in
// parentheses, as a dictionary, a column and a projection take it, or by a
// bare one. A list with no assignment is no list, such as SET ROLE, a column
// called settings or the columns of a table called settings, and is readable:
// the server reads no list whose first word is not a name followed by an
// equals sign, a comma or the list's end.
func settingsLists(tokens []lexer.Token) []settingsList {
	var lists []settingsList
	if keywordAt(tokens, 0, "SET") {
		assignments, end := settingAssignments(tokens, 1)
		lists = append(lists, settingsList{
			assignments: assignments,
			session:     true,
			readable:    len(assignments) == 0 || end == len(tokens),
		})
	}
	engines := engineSettingsKeywords(tokens)
	enclosing := enclosingGroups(tokens)
	for index := range tokens {
		if !keywordAt(tokens, index, "SETTINGS") {
			continue
		}
		start := index + 1
		if start < len(tokens) && tokens[start].MatchOperatorValue("(") {
			closing := closingGroup(tokens, start)
			assignments, end := settingAssignments(tokens, start+1)
			lists = append(lists, settingsList{
				assignments: assignments,
				storage:     enclosing[index] != -1,
				readable:    len(assignments) == 0 || end == closing && tokens[closing].MatchOperatorValue(")"),
			})
			continue
		}
		assignments, end := settingAssignments(tokens, start)
		lists = append(lists, settingsList{
			assignments: assignments,
			storage:     engines[index],
			readable:    len(assignments) == 0 || endsSettingsList(tokens, end),
		})
	}
	return lists
}

// engineSettingsKeywords returns the indexes of the SETTINGS keywords that
// end an engine clause of a statement that creates a table or a view
// ([topLevelEngineNameIndexes]): the first SETTINGS outside parentheses after
// the engine's name that a setting follows, before a word that begins the
// next clause ([endsEngineClause]). A SETTINGS after AS SELECT is the query's,
// and one no setting follows names a column, as in `ORDER BY settings
// SETTINGS index_granularity = 8192`.
func engineSettingsKeywords(tokens []lexer.Token) map[int]bool {
	object, ok := readCreatedObject(tokens)
	if !ok {
		return nil
	}
	keywords := make(map[int]bool)
	for _, engine := range topLevelEngineNameIndexes(tokens, object.afterName) {
		depth := 0
		for index := engine + 1; index < len(tokens); index++ {
			token := tokens[index]
			if token.MatchOperatorValue("(") {
				depth++
				continue
			}
			if token.MatchOperatorValue(")") {
				depth--
				if depth < 0 {
					break
				}
				continue
			}
			if depth > 0 {
				continue
			}
			if keywordAt(tokens, index, "SETTINGS") {
				if assignments, _ := settingAssignments(tokens, index+1); len(assignments) > 0 {
					keywords[index] = true
					break
				}
				continue
			}
			if endsEngineClause(token) {
				break
			}
		}
	}
	return keywords
}

// endsEngineClause reports a word that begins the clause after an engine's:
// the query of AS SELECT, a comment, EMPTY, POPULATE and DEFINER of a
// materialized view, and the next engine of a window view.
func endsEngineClause(token lexer.Token) bool {
	if token.Type != lexer.TokenIdentifier {
		return false
	}
	switch strings.ToUpper(token.Value) {
	case "AS", "COMMENT", "DEFINER", "EMPTY", "ENGINE", "INNER", "POPULATE", "SELECT":
		return true
	default:
		return false
	}
}
