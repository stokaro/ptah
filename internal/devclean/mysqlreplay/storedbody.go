package mysqlreplay

import (
	"errors"
	"slices"

	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/lexer"
	"ptah.run/internal/mysqlstored"
)

// storedBodies reads the body of a trigger or a stored function in the
// database realm, statement by statement, where the realm would otherwise
// refuse every stored body. account is the account the session runs as, and
// reading the rules the statement is read by.
//
// Both servers refuse dynamic SQL in a trigger and in a stored function, at
// CREATE and again when the body runs: measured on MySQL 26.10.0 and MariaDB
// 12.3.4, PREPARE and EXECUTE there, and MariaDB's EXECUTE IMMEDIATE, fail
// with error 1336 at CREATE, and a procedure that runs PREPARE fails with it
// when a trigger or a function calls it. What such a body runs is therefore
// the statements it writes, and the guard checks each of them by the rules
// it checks a statement of the history by.
// A procedure can run PREPARE and EXECUTE, and an event runs on the
// scheduler's timetable, so both stay refused, as does every body this does
// not read; see [storedBodies.reads].
type storedBodies struct {
	account sessionAccount
	reading mysqlstored.Server
}

// validate is [validateMySQLReplayStatement] for a statement that defines an
// object with a body, as [mysqlstored.Read] reads it into definition. A body
// [storedBodies.reads] does not read is refused as an executable stored body.
// One it reads is accepted when its definition and each statement of the body
// pass the rules of the realm: the definition is checked as a statement of
// its own, which reads the whole text for a file operation and for a function
// of another database the body calls, its name and a trigger's table must be
// in the database, and each statement [bodyStatements] finds is checked as a
// statement of the history, a CREATE or ALTER [rejectUnreadableDefinition]
// refuses among them. The head of a compound statement in the body, an
// IF or a WHILE with its condition, is no statement of its own here: the
// statements of its lists are found on their own, and its condition is read
// with the definition. A refusal names the body and what refused it.
func (b storedBodies) validate(
	dialect, database, stmt string,
	tokens []lexer.Token,
	scope replay.Scope,
	definition mysqlstored.Definition,
) error {
	operation := replay.NormalizedIdentifier(tokens[0]) + " executable stored body"
	if !b.reads(stmt, tokens, definition, scope) {
		return replay.Refuse(dialect, operation)
	}
	targets, named := definitionTargets(stmt, tokens, definition)
	if !named {
		return replay.Refuse(dialect, operation)
	}
	if err := rejectMySQLCrossDatabaseTargets(dialect, database, targets); err != nil {
		return withinBody(operation, err)
	}
	if err := validateMySQLStatement(dialect, database, stmt, tokens, scope); err != nil {
		return withinBody(operation, err)
	}
	for _, statement := range bodyStatements(stmt, tokens, b.reading, definition.Kind) {
		if len(statement) == 0 || isMySQLCompoundStatement(statement) {
			continue
		}
		if err := rejectUnreadableDefinition(dialect, stmt, statement); err != nil {
			return withinBody(operation, err)
		}
		if err := validateMySQLReplayStatement(dialect, database, stmt, statement, scope, b); err != nil {
			return withinBody(operation, err)
		}
	}
	return nil
}

// reads reports whether the body definition writes is read rather than
// refused: a CREATE TRIGGER, or a CREATE FUNCTION written in SQL, in the
// database realm, whose DEFINER clause, where it writes one, names the
// account the run connects as.
//
// The rest stays refused: a procedure and an event (see [storedBodies]); an
// ALTER, which changes no body this could read and can change whose
// privileges one runs with; a loadable function, whose library runs in the
// server process; an aggregate function; a function in a language other than
// SQL, such as MySQL's JAVASCRIPT, whose program builds SQL at run time; and
// a body defined for another account, which runs with that account's
// privileges, beyond the session's. A server named as a whole keeps every
// stored body refused, as [replay.Scope.Databases] says.
func (b storedBodies) reads(stmt string, tokens []lexer.Token, definition mysqlstored.Definition, scope replay.Scope) bool {
	switch {
	case scope.Databases || scope.Server || scope.TrustedSQL:
		return false
	case definition.Verb != "CREATE" || definition.Kind != mysqlstored.Trigger && definition.Kind != mysqlstored.Function:
		return false
	case replay.ContainsIdentifier(tokens, "SONAME") || aggregate(tokens) || otherLanguage(tokens, definition):
		return false
	}
	return b.account.definesAsRun(definition, b.reading)
}

// aggregate reports the words AGGREGATE FUNCTION, unquoted, which begin
// MariaDB's aggregate function.
func aggregate(tokens []lexer.Token) bool {
	for index, token := range tokens {
		if isKeyword(token, "AGGREGATE") && isKeyword(replay.TokenAt(tokens, index+1), "FUNCTION") {
			return true
		}
	}
	return false
}

// otherLanguage reports a function whose head states a LANGUAGE other than
// SQL. The head is read up to the first word that can begin a function's
// body, so a column named language in the body is not read as the
// characteristic. A word after LANGUAGE that is not SQL unquoted, a quoted
// name or a string among them, reports true.
func otherLanguage(tokens []lexer.Token, definition mysqlstored.Definition) bool {
	if definition.Kind != mysqlstored.Function {
		return false
	}
	for index, token := range tokens {
		switch {
		case isKeyword(token, "RETURN", "BEGIN", "AS", "IS", "IF", "CASE", "LOOP", "REPEAT", "WHILE", "DECLARE"):
			return false
		case isKeyword(token, "LANGUAGE") && !isOperatorAt(tokens, index-1, ".") && !isKeyword(replay.TokenAt(tokens, index+1), "SQL"):
			return true
		}
	}
	return false
}

// definesAsRun reports whether definition writes no DEFINER clause, or one
// that names the account the run connects as: CURRENT_USER, or a user and a
// host written exactly as the session's account, the host in either case. A
// name padded with white space, which a server may trim, is not read as the
// account. A role is not the account, even one the account holds, so
// MariaDB's CURRENT_ROLE is not, and neither is a name written without a
// host: measured on MariaDB 12.3.4, DEFINER = m_role makes the role m_role
// the definer. Nor is an account a guard that read no session cannot tell
// from the run's.
//
// The account is compared as the server stores the definer, not as
// [accountReadings] reads an account a statement acts on, which reads an
// empty host as % to refuse more: MySQL keeps an empty host as a host of its
// own, so replay with an empty host is another account than 'replay'@'%'
// there, and a session whose row has an empty host is matched by no DEFINER
// clause here.
func (s sessionAccount) definesAsRun(definition mysqlstored.Definition, reading mysqlstored.Server) bool {
	definer := definition.Definer
	switch {
	case definer == nil:
		return true
	case definer.Host == nil:
		return isKeyword(definer.User, "CURRENT_USER")
	case s.rowHost == "":
		// A guard that read no session has no row host either.
		return false
	}
	return accountText(definer.User, reading) == s.user && foldHost(accountText(*definer.Host, reading)) == foldHost(s.rowHost)
}

// definitionTargets returns the names a definition places its body in: the
// object's name and, for a trigger, the table after ON, whose writes fire it
// and whose database the body runs in. It reports false where the head
// writes no name it can read or a trigger names no table.
func definitionTargets(stmt string, tokens []lexer.Token, definition mysqlstored.Definition) ([][]string, bool) {
	at, ok := mysqlstored.NameAt(stmt, tokens)
	if !ok {
		return nil, false
	}
	name, next := replay.QualifiedIdentifierAt(tokens, at)
	if len(name) == 0 {
		return nil, false
	}
	targets := [][]string{name}
	if definition.Kind != mysqlstored.Trigger {
		return targets, true
	}
	on := slices.IndexFunc(tokens[next:], func(token lexer.Token) bool { return isKeyword(token, "ON") })
	if on < 0 {
		return nil, false
	}
	table, _ := replay.QualifiedIdentifierAt(tokens, next+on+1)
	if len(table) == 0 {
		return nil, false
	}
	return append(targets, table), true
}

// withinBody is err, a refusal of a statement of the body or of the
// definition operation names, said as a refusal of that body: the operation
// becomes operation with what refused it.
func withinBody(operation string, err error) error {
	var refusal *replay.Refusal
	if !errors.As(err, &refusal) {
		return err
	}
	within := *refusal
	within.Operation = operation + " with " + refusal.Operation
	return &within
}
