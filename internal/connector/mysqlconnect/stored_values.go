package mysqlconnect

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"

	mysqldriver "github.com/go-sql-driver/mysql"

	"ptah.run/internal/connector"
	"ptah.run/internal/lexer"
	"ptah.run/internal/mysqlstored"
	"ptah.run/internal/sqlmode"
)

// A MySQL-family session whose sql_mode names no strict mode lets an ALTER
// TABLE change the values a table stores to fit the column's new definition,
// and warn: an ENUM or SET member the definition drops becomes '' or leaves
// the set, a VARCHAR that narrows cuts its strings, an integer that narrows
// is clamped, and a NULL in a column that turns NOT NULL becomes ''. The
// statement succeeds, so a plan that changes such a column on a loose session
// loses data and exits 0. Under a strict mode the same statement fails with
// one of storedValueErrors and the table is unchanged.

// StoredValuesBySession answers true: the session's sql_mode decides.
func (Service) StoredValuesBySession() bool { return true }

// KeepStoredValues makes a loose session strict, as [sqlmode.WithStrict]
// writes the mode, and returns the window that sets the mode it had again. A
// strict session needs nothing for that, and its window is nil unless its
// mode names ANSI_QUOTES or NO_BACKSLASH_ESCAPES; see [sqlModeWindow.StoredWith].
//
// The server keeps the sql_mode of the session that creates a trigger, a
// stored routine, an event or a MariaDB package, and runs the body under it
// every time. The window gives such a statement the session's own mode, as
// mysqldump does around each body it writes, so the body does not keep the
// strict one and fail a later statement of the application's loose session.
// A routine or a trigger that carries its own mode is created under that one
// instead, as the plan sets it with [sqlmode.CarriedStatement].
// It reads each statement with [mysqlstored.Statement] for the server the
// session reports, so it reads what the server reads, an executable comment
// the server runs included. That reader takes a statement's bytes as UTF-8,
// so a loose session whose client character set is outside the UTF-8 family,
// as a URL's charset or collation parameter or the server's default can make
// it, is refused before the window opens: the server would read a statement
// by other rules, and the window could miss the object it defines.
func (Service) KeepStoredValues(ctx context.Context, session *sql.Conn) (connector.StoredValuesWindow, error) {
	var current, version, charset string
	if err := session.QueryRowContext(ctx, "SELECT @@SESSION.sql_mode, VERSION(), @@character_set_client").
		Scan(&current, &version, &charset); err != nil {
		return nil, fmt.Errorf("query sql_mode: %w", err)
	}
	if sqlmode.Strict(current) {
		if sqlmode.ForSession("", current) == "" {
			return nil, nil
		}
		// The session reads a statement's text by a mode a carried mode
		// would take away, so the window gives it back. It reads no
		// definition, since the session keeps its own mode for them.
		return &sqlModeWindow{session: session, own: current, strict: current, server: readFor(current, version)}, nil
	}
	if !mysqlstored.UTF8CharacterSet(charset) {
		return nil, fmt.Errorf("the session's client character set is %q, and the statements are read as UTF-8 "+
			"to find each one that defines an object keeping the session's sql_mode: connect with a utf8mb4 client "+
			"character set, such as charset=utf8mb4 in the URL, or give the session a strict sql_mode, which needs "+
			"no such reading", charset)
	}
	strict := sqlmode.WithStrict(current)
	if _, err := session.ExecContext(ctx, setSQLMode, strict); err != nil {
		return nil, fmt.Errorf("make sql_mode strict: %w", err)
	}
	return &sqlModeWindow{
		session: session,
		own:     current,
		strict:  strict,
		server:  readFor(current, version),
	}, nil
}

// readFor is the server and session the window reads statements for: the
// dialect and version VERSION() reports, and the modes of sql_mode, the
// session's own, that change where a string, a quoted name or a comment
// ends. The window sets only strict modes, so it keeps those.
func readFor(sqlMode, version string) mysqlstored.Server {
	return mysqlstored.ServerFor(detectMySQLWireDialect(version), mysqlstored.VersionID(version), sqlMode)
}

// setSQLMode sets the session's sql_mode to the one argument it binds.
const setSQLMode = "SET SESSION sql_mode = ?"

// sqlModeWindow is a session KeepStoredValues opened a window on: own is the
// mode the session had, strict the one it runs a plan under, which is own on
// a session that was strict already, and server the server and session its
// statements are read for. carried reports that the last statement that set
// the session's sql_mode was a [sqlmode.CarriedStatement], so the object the next
// definition creates keeps that mode.
//
// A window belongs to one session, which runs one statement at a time, so
// carried needs no lock.
type sqlModeWindow struct {
	session     *sql.Conn
	own, strict string
	server      mysqlstored.Server
	carried     bool
}

// Restore sets the mode the session had again.
func (w *sqlModeWindow) Restore(ctx context.Context) error {
	if _, err := w.session.ExecContext(ctx, setSQLMode, w.own); err != nil {
		return fmt.Errorf("set sql_mode back to %q: %w", w.own, err)
	}
	return nil
}

// StoredWith reports a statement after which the server keeps the session's
// mode with the object, as [mysqlstored.Definition.KeepsSessionMode] reads
// it, and returns the statements that set the session's own mode for it and
// the strict one after it. A statement holding an executable comment the
// reader cannot read, and a CREATE or ALTER whose kind of object it cannot
// read, is refused: either may define such an object.
//
// A plan that creates a routine or a trigger carrying its own sql_mode sets
// that mode first with [sqlmode.CarriedStatement], and sets the session's mode
// again after the definition. The window runs the definition between the two
// as it is, so the object keeps the carried mode. After the carried mode the
// window sets the modes of the session's own that decide how the server reads
// the text, ANSI_QUOTES and NO_BACKSLASH_ESCAPES ([sqlmode.ForSession]): the
// plan writes the definition in the session's spelling. Any other statement
// that sets sql_mode ends the carried mode. On a session that was strict
// already the window reads only those statements.
func (w *sqlModeWindow) StoredWith(statement string) (*connector.StoredSettings, error) {
	read, err := w.read(statement)
	if err != nil {
		return nil, err
	}
	if read.setsMode {
		w.carried = read.carried != nil
	}
	return read.settings, nil
}

// Read reads statement as [sqlModeWindow.StoredWith] does, and records
// nothing.
func (w *sqlModeWindow) Read(statement string) error {
	_, err := w.read(statement)
	return err
}

// windowRead is what the window reads of one statement: the settings it runs
// between, whether it sets the session's sql_mode, and the mode where it is a
// [sqlmode.CarriedStatement].
type windowRead struct {
	settings *connector.StoredSettings
	setsMode bool
	carried  *string
}

// read reads statement for [sqlModeWindow.StoredWith] without recording it.
func (w *sqlModeWindow) read(statement string) (windowRead, error) {
	tokens, err := mysqlstored.Tokens(w.server, statement)
	if err != nil && w.strict == w.own {
		return windowRead{}, nil
	}
	if err != nil {
		return windowRead{}, fmt.Errorf("the strict session cannot tell whether the statement defines a stored body: %w", err)
	}
	if mode, sets := setsSQLMode(tokens, w.server); sets {
		return windowRead{settings: w.readingModesAfter(mode), setsMode: true, carried: mode}, nil
	}
	if w.strict == w.own {
		return windowRead{}, nil
	}
	definition, ok, err := mysqlstored.Read(statement, tokens)
	if err != nil {
		return windowRead{}, fmt.Errorf("the strict session cannot tell whether the statement defines a stored body: %w", err)
	}
	if !ok || !definition.KeepsSessionMode() || w.carried {
		return windowRead{}, nil
	}
	return windowRead{settings: &connector.StoredSettings{
		Own:    connector.SessionStatement{SQL: setSQLMode, Args: []any{w.own}},
		Window: connector.SessionStatement{SQL: setSQLMode, Args: []any{w.strict}},
	}}, nil
}

// readingModesAfter is the statement that gives a carried mode the session's
// reading modes after the statement that sets it, and nil where the session
// has none or for a mode the window does not read.
func (w *sqlModeWindow) readingModesAfter(mode *string) *connector.StoredSettings {
	if mode == nil {
		return nil
	}
	read := sqlmode.ForSession(*mode, w.own)
	if read == sqlmode.Held(*mode) {
		return nil
	}
	return &connector.StoredSettings{Window: connector.SessionStatement{SQL: setSQLMode, Args: []any{read}}}
}

// setsSQLMode reports a statement that sets the session's sql_mode, and the
// mode where it is a [sqlmode.CarriedStatement]: SET SESSION sql_mode = and one
// string literal, nothing else. A SET that names sql_mode in another shape,
// such as one that sets it from a variable, sets it too, to a mode the window
// does not read.
func setsSQLMode(tokens []lexer.Token, server mysqlstored.Server) (*string, bool) {
	if len(tokens) == 0 || !tokens[0].MatchIdentifierValue("SET") {
		return nil, false
	}
	names := slices.IndexFunc(tokens, func(token lexer.Token) bool {
		return token.Type == lexer.TokenIdentifier && strings.EqualFold(token.Value, "sql_mode")
	})
	if names < 0 {
		return nil, false
	}
	if len(tokens) != 5 || names != 2 || !tokens[1].MatchIdentifierValue("SESSION") ||
		!tokens[3].MatchOperatorValue("=") || tokens[4].Type != lexer.TokenString {
		return nil, true
	}
	mode, ok := lexer.StringValue(tokens[4].Value, mysqlstored.LexerOptions(server))
	if !ok {
		return nil, true
	}
	return &mode, true
}

// storedValueErrors are the errors a strict session fails a statement with
// where a loose one would change a stored value: a value out of the column's
// range (1264), cut (1265), of the wrong kind for it (1292, 1366), too long
// for it (1406), or a NULL in a column that no longer takes one (1138).
var storedValueErrors = []uint16{1138, 1264, 1265, 1292, 1366, 1406}

// StoredValueRefusal reports whether err is the server failing a statement
// because it would change a stored value, and the column its message names.
func (Service) StoredValueRefusal(err error) (string, bool) {
	var server *mysqldriver.MySQLError
	if !errors.As(err, &server) || !slices.Contains(storedValueErrors, server.Number) {
		return "", false
	}
	return columnInMessage(server.Message), true
}

// columnInMessage returns the column a stored-value error names, and "" where
// it names none. MySQL writes the name in single quotes, and MariaDB writes
// some errors with the database and the table in front, each part in
// backticks. Neither escapes a quote inside a name, so the name is the text
// between the last "for column " and the last " at row ", without its quotes.
// The value the error quotes comes before it, and may say anything.
func columnInMessage(message string) string {
	start := strings.LastIndex(message, "for column ")
	end := strings.LastIndex(message, " at row ")
	if start < 0 || end < start+len("for column ") {
		return ""
	}
	quoted := message[start+len("for column ") : end]
	if len(quoted) < 2 {
		return ""
	}
	inner := quoted[1 : len(quoted)-1]
	switch {
	case quoted[0] == '\'' && quoted[len(quoted)-1] == '\'':
		return inner
	case quoted[0] == '`' && quoted[len(quoted)-1] == '`':
		parts := strings.SplitN(inner, "`.`", 3)
		return parts[len(parts)-1]
	default:
		return ""
	}
}
