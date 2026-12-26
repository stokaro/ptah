package lintkit

import (
	"cmp"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// Session is where a statement looks up a name that leaves out its schema or
// its database. The zero value is a session in the engine's default schema, or
// in one the text does not name where the engine has none.
//
// A place that the text does not name is a key no schema has, so a name there
// is surely the name of a statement in the same place, and of no other.
type Session struct {
	// schema is the schema of a name that writes none, and empty in the default
	// one.
	schema string
	// database is the database of a name that writes none, and empty in the one
	// the file starts in.
	database string
}

// SessionIn is the session of a connection that creates a table written without
// a schema in schema. It is the zero value where schema is empty, and on an
// engine without a default schema, whose names are compared as written.
func SessionIn(dialect, schema string) Session {
	names := nameReadings.Get(dialect)
	if names.ignoresCase {
		schema = strings.ToLower(schema)
	}
	if names.home == "" || schema == names.home {
		return Session{}
	}
	return Session{schema: schema}
}

// UnknownSession is a session in a schema that nothing names.
func UnknownSession() Session { return Session{schema: unnamed("start")} }

// unnamed is the key of a place the text does not name.
func unnamed(key string) string { return "\x00" + key }

// sessionEffect is what a statement does to where a session looks up names.
type sessionEffect int

const (
	keepsSession sessionEffect = iota
	// unsettlesSchema may give a bare name another schema without a SET: the
	// search path may name the schema a CREATE SCHEMA makes, and an ALTER ROLE
	// changes the path of the next session.
	unsettlesSchema
	movesSchema
	// movesDatabase moves the schema too.
	movesDatabase
)

// ChangesSession reports a statement behind which a name without a schema, in
// its own file or in a later one, may stand in another schema.
func ChangesSession(dialect string, w []string) bool {
	return nameReadings.Get(dialect).sessionEffect(w) != keepsSession
}

// sessionEffect reads the effect of the statement w.
func (r nameReading) sessionEffect(w []string) sessionEffect {
	if len(w) == 0 {
		return keepsSession
	}
	switch w[0] {
	case "USE":
		return r.databaseMove()
	case "SET", "RESET", "DISCARD":
		return r.settingEffect(w)
	case "ALTER":
		return r.alterEffect(w)
	case "CREATE", "DROP":
		if r.searchPath && HasWordPrefix(w[1:], "SCHEMA") {
			return unsettlesSchema
		}
		return keepsSession
	case "EXEC", "EXECUTE":
		if HasWordPrefix(w[1:], "AS") {
			return movesSchema
		}
	case "REVERT":
		return movesSchema
	case "DO":
		return r.blockEffect(w)
	}
	return r.callEffect(w)
}

// databaseMove is the effect of a statement that names the database of the
// session. It moves a name with a schema too where a database holds schemas.
func (r nameReading) databaseMove() sessionEffect {
	if r.home != "" || r.unnamed {
		return movesDatabase
	}
	return movesSchema
}

// settingEffect reads a SET, a RESET or a DISCARD.
func (r nameReading) settingEffect(w []string) sessionEffect {
	at := skipSettingScope(w)
	if at >= len(w) {
		return keepsSession
	}
	return r.settingMove(strings.Trim(w[at], `"`))
}

// settingMove is the effect of a new value for the setting name.
func (r nameReading) settingMove(name string) sessionEffect {
	switch strings.ToUpper(name) {
	case "SEARCH_PATH", "SCHEMA":
		return movesSchema
	case "DATABASE":
		return r.databaseMove()
	case "ALL", "ROLE", "AUTHORIZATION", "SESSION_AUTHORIZATION":
		// "$user" in the search path is the schema named like the role.
		if r.searchPath {
			return movesSchema
		}
	}
	return keepsSession
}

// skipSettingScope returns the index of the name in a SET or a RESET.
func skipSettingScope(w []string) int {
	at := 1
	for at < len(w) && (w[at] == "SESSION" || w[at] == "LOCAL") {
		at++
	}
	return at
}

// alterEffect reads an ALTER.
func (r nameReading) alterEffect(w []string) sessionEffect {
	switch {
	case HasWordPrefix(w, "ALTER", "SESSION"):
		if ContainsWord(w, "CONTAINER") {
			return movesDatabase
		}
		if ContainsWord(w, "CURRENT_SCHEMA") {
			return movesSchema
		}
	case HasWordPrefix(w, "ALTER", "SCHEMA"):
		if r.searchPath && ContainsWord(w, "RENAME") {
			return unsettlesSchema
		}
	case len(w) > 1 && slices.Contains([]string{"ROLE", "USER", "DATABASE"}, w[1]):
		if ContainsWord(w, "SEARCH_PATH") || ContainsWord(w, "DEFAULT_SCHEMA") {
			return unsettlesSchema
		}
	}
	return keepsSession
}

// callEffect reads the calls of PostgreSQL's set_config in w. One whose text
// does not name the setting may set the search path.
func (r nameReading) callEffect(w []string) sessionEffect {
	effect := keepsSession
	for at, word := range w {
		if !strings.EqualFold(strings.Trim(word, `"`), "SET_CONFIG") || !HasWordPrefix(w[at+1:], "(") || at+3 >= len(w) {
			continue
		}
		// A literal in two parts, on two lines, holds a quote between them.
		name := strings.Trim(w[at+2], "'")
		if strings.HasPrefix(w[at+2], "'") && w[at+3] == "," && !strings.Contains(name, "'") {
			effect = max(effect, r.settingMove(name))
		} else {
			effect = max(effect, movesSchema)
		}
	}
	return effect
}

var (
	// blockComment finds the comments of a block, and its strings, which may
	// hold the mark of one.
	blockComment = regexp.MustCompile(`'(?:[^']|'')*'|--[^\n]*|/\*(?s:.*?)\*/`)
	// blockCall finds a call of set_config in a block, with the name of the
	// setting where the call writes one right behind it. A comment or an escape
	// may stand in front of the parenthesis.
	blockCall = regexp.MustCompile(`(?i)\bset_config"?\s*(?:\((?:\s*'([^']*)'\s*,)?|/\*|--|\\)`)
)

// blockEffect reads the calls of set_config in a DO block. A call there is an
// expression, which has no place among the statements of the block.
func (r nameReading) blockEffect(w []string) sessionEffect {
	effect := keepsSession
	for _, word := range w {
		if strings.HasPrefix(word, "'") {
			word = strings.ReplaceAll(strings.Trim(word, "'"), "''", "'")
		}
		for _, call := range blockCall.FindAllStringSubmatch(blockCode(word), -1) {
			if call[1] == "" {
				effect = max(effect, movesSchema)
			}
			effect = max(effect, r.settingMove(call[1]))
		}
	}
	return effect
}

// blockCode is block without its comments. A block that holds a quoted name, an
// escape, a dollar quote of its own or a comment in a comment can write -- where
// no comment starts, so it comes back whole. A call in one of its comments then
// counts, and no call is lost.
func blockCode(block string) string {
	body := block
	if tag := strings.Index(strings.TrimPrefix(block, "$"), "$") + 2; strings.HasPrefix(block, "$") && len(block) >= 2*tag {
		body = block[tag : len(block)-tag]
	}
	nested := false
	code := blockComment.ReplaceAllStringFunc(body, func(found string) string {
		if strings.HasPrefix(found, "'") {
			return found
		}
		nested = nested || strings.HasPrefix(found, "/*") && strings.Contains(found[2:], "/*")
		return " "
	})
	if nested || strings.ContainsAny(body, "\"\\$") {
		return body
	}
	return code
}

// sessionReader follows the session through the statements of a file.
type sessionReader struct {
	names nameReading
	now   Session
	// text is the [lintext.Statement.Text] of the statement read last, outside
	// the session of the source around that text, and inside the one the text
	// started in.
	text            int
	outside, inside Session
	// read counts the statements. set says that a SET moved the schema, which the
	// end of a transaction may undo.
	read int
	set  bool
	// lost is a move at a place nothing read, inside a DO block. No two
	// statements are surely in one place from there on.
	lost sessionEffect
}

// SessionsOf is, for each statement of a file whose session starts at start, the
// session the statement leaves.
func SessionsOf(dialect string, start Session, statements []ObjectStatement) []Session {
	reader := sessionReader{names: nameReadings.Get(dialect), now: start}
	unsettled := slices.ContainsFunc(statements, func(statement ObjectStatement) bool {
		return reader.names.sessionEffect(statement.Words) == unsettlesSchema
	})
	if unsettled {
		reader.now = UnknownSession()
	}
	sessions := make([]Session, 0, len(statements))
	for _, statement := range statements {
		sessions = append(sessions, reader.next(statement))
	}
	return sessions
}

// next is the session behind statement.
func (r *sessionReader) next(statement ObjectStatement) Session {
	r.read++
	r.enter(statement)
	w := statement.Words
	effect := r.names.sessionEffect(w)
	switch {
	case effect == movesSchema && r.now.database != "" && ContainsWord(w, "ALL"):
		// RESET ALL brings back the database too.
		effect = movesDatabase
	case r.set && len(w) > 0 && slices.Contains([]string{"COMMIT", "ROLLBACK", "ABORT", "END"}, w[0]):
		effect = movesSchema
	}
	switch {
	case effect < movesSchema:
	case w[0] == "DO":
		r.lost = max(r.lost, effect)
	default:
		r.now, r.set = r.now.at(r.place(statement), effect), r.set || w[0] != "USE"
	}
	if r.lost > keepsSession {
		return r.now.at(r.number(), r.lost)
	}
	return r.now
}

// at is s behind a move to the place key stands for.
func (s Session) at(key string, effect sessionEffect) Session {
	s.schema = unnamed(key)
	if effect == movesDatabase {
		s.database = s.schema
	}
	return s
}

// enter takes the session into the text statement stands in, which runs in the
// database the EXEC names or in that of the source. What a text of its own
// changes ends with it. A text behind another one may stand in it or behind it,
// so a change in the first leaves the place of the second open.
func (r *sessionReader) enter(statement ObjectStatement) {
	if statement.Text == r.text {
		return
	}
	if r.text == 0 {
		r.outside = r.now
	}
	switch {
	case statement.Text == 0:
		r.now = r.outside
	case r.text != 0 && r.now != r.inside:
		r.now = r.now.at(r.number(), movesDatabase)
	default:
		r.now = r.outside
		if statement.Database != "" {
			r.now = r.now.at(r.databasePlace(statement.Database), movesDatabase)
		}
		r.inside = r.now
	}
	r.text = statement.Text
}

// place is the key of the place a statement moves the session to. A statement
// that names the place leads to one place however often the file repeats it.
func (r *sessionReader) place(statement ObjectStatement) string {
	w, source := statement.Words, statement.SourceWords
	if statement.Partial || len(source) != len(w) {
		return r.number()
	}
	switch {
	case w[0] == "USE" && len(w) == 2:
		return r.databasePlace(source[1])
	case slices.ContainsFunc(source, func(word string) bool { return strings.Contains(strings.ToLower(word), "$user") }):
		// "$user" is the schema named like the role, which another statement
		// may have changed.
		return r.number()
	case HasWordPrefix(w, "SET", "SEARCH_PATH"), HasWordPrefix(w, "SET", "SCHEMA"),
		HasWordPrefix(w, "ALTER", "SESSION", "SET", "CURRENT_SCHEMA"):
		return strings.Join(source, " ")
	default:
		return r.number()
	}
}

// databasePlace is the key of the place a USE of database leads to.
func (r *sessionReader) databasePlace(database string) string {
	return "use " + r.names.fold(database)
}

// number is the key of a place no other statement is in.
func (r *sessionReader) number() string { return strconv.Itoa(r.read) }

// place is the name parts spell for a statement in session.
func (r nameReading) place(parts []string, session Session) placedName {
	return placedName{
		parts:    parts,
		home:     cmp.Or(session.schema, r.home, unnamed("")),
		database: session.database,
	}
}
