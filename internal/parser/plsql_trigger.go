package parser

import (
	"fmt"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlcompound"
	"ptah.run/internal/tableref"
)

// readsPLSQLTriggers reports whether this read takes CREATE TRIGGER as
// Oracle writes it: a header whose REFERENCING names row aliases and whose
// WHEN takes the condition in parentheses, an ENABLE or DISABLE, and a PL/SQL
// block whose closing semicolon ends the statement. The dialect's routine
// grammar states it.
func (p *Parser) readsPLSQLTriggers() bool {
	return p.target.grammar.Routines.Body == descriptor.RoutinePLSQL
}

// systemTriggerEvents are the events of an Oracle trigger on a schema or a
// database: the system events and the DDL statements. A trigger on any of them
// is refused by name, since the model holds triggers on a table or a view.
var systemTriggerEvents = map[string]bool{
	"LOGON": true, "LOGOFF": true, "STARTUP": true, "SHUTDOWN": true, "SERVERERROR": true,
	"SUSPEND": true, "DB_ROLE_CHANGE": true, "CLONE": true, "UNPLUG": true, "SET": true,
	"DDL": true, "CREATE": true, "ALTER": true, "DROP": true, "ANALYZE": true, "ASSOCIATE": true,
	"AUDIT": true, "COMMENT": true, "DISASSOCIATE": true, "GRANT": true, "NOAUDIT": true,
	"RENAME": true, "REVOKE": true,
}

// readRoutineEdition accepts the default edition property on exported
// routines and triggers. The routine reader also sees the original header.
func (p *Parser) readRoutineEdition() error {
	if !p.readsPLSQLTriggers() {
		return nil
	}
	if p.current.MatchIdentifierValue("NONEDITIONABLE") {
		return ptaherr.At(p.current.Start, fmt.Errorf("NONEDITIONABLE is not supported in a schema file: Ptah cannot preserve the edition property"))
	}
	if !p.current.MatchIdentifierValue("EDITIONABLE") {
		return nil
	}
	p.advance()
	p.skipWhitespace()
	if !p.current.MatchIdentifierValue("PROCEDURE") && !p.current.MatchIdentifierValue("FUNCTION") && !p.current.MatchIdentifierValue("TRIGGER") {
		return ptaherr.At(p.current.Start, fmt.Errorf("expected PROCEDURE, FUNCTION or TRIGGER after EDITIONABLE"))
	}
	return nil
}

// parsePLSQLTrigger reads an Oracle CREATE TRIGGER after its TRIGGER keyword:
//
//	[IF NOT EXISTS] name {BEFORE | AFTER | INSTEAD OF} events ON table
//	[REFERENCING {OLD | NEW} [AS] alias ...] [FOR EACH ROW]
//	[ENABLE | DISABLE] [WHEN (condition)] {DECLARE ... | BEGIN ...} END;
//
// A trigger without FOR EACH ROW fires for each statement, except an INSTEAD
// OF trigger, which Oracle runs for each row either way. The body keeps the
// semicolon after its END, which belongs to the PL/SQL block.
//
// What the model does not hold is refused by name, before the body is read: a
// compound trigger, a trigger on a schema, a database or a nested table
// column, a system or DDL event, a parent row alias, FOLLOWS and PRECEDES, a
// crossedition trigger, and a body that is a CALL.
func (p *Parser) parsePLSQLTrigger(statementStart int) (ast.Node, error) {
	guarded, err := p.parseCreateTriggerIfNotExists()
	if err != nil {
		return nil, err
	}
	nameParts, err := p.parseIdentifierParts("trigger name")
	if err != nil {
		return nil, err
	}
	written := strings.Join(nameParts, ".")
	p.skipWhitespace()
	target, err := p.parsePLSQLTriggerTarget(written)
	if err != nil {
		return nil, err
	}
	triggerName, tableName, err := p.triggerSchema(nameParts, target.table)
	if err != nil {
		return nil, err
	}
	trigger := ast.NewCreateTrigger(triggerName, tableName).SetTiming(target.timing).SetEvent(target.event)
	trigger.IfNotExists = guarded
	p.skipWhitespace()
	if err := p.parsePLSQLTriggerClauses(trigger, written); err != nil {
		return nil, err
	}
	if p.current.MatchIdentifierValue("CALL") {
		return nil, p.notModeledTrigger(written, "runs a CALL of a routine, and Ptah models a trigger whose body is a PL/SQL block")
	}
	if !p.current.MatchIdentifierValue("BEGIN") && !p.current.MatchIdentifierValue("DECLARE") {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected the trigger body, a PL/SQL block opened by DECLARE or BEGIN"))
	}
	body, err := p.collectPLSQLUnitBody(statementStart)
	if err != nil {
		return nil, err
	}
	return trigger.SetBody(body), nil
}

// parsePLSQLAlterTrigger reads Oracle's `ALTER TRIGGER name ENABLE` and
// `ALTER TRIGGER name DISABLE`, with TRIGGER current, as a status-only trigger
// node ([ast.CreateTriggerNode.StatusOnly]) that names no table. It is the
// statement a plan writes for a change of a trigger's status alone, so a
// migration the plan wrote reads back. A schema file applies it to the trigger
// it declares of that name.
//
// Any other ALTER TRIGGER clause is refused by name: COMPILE, RENAME TO,
// EDITIONABLE and NONEDITIONABLE change what the model does not hold. A schema
// on the name is refused as it is on CREATE TRIGGER, since a trigger is in its
// table's schema.
func (p *Parser) parsePLSQLAlterTrigger() (ast.Node, error) {
	p.advance()
	p.skipWhitespace()
	nameParts, err := p.parseIdentifierParts("trigger name")
	if err != nil {
		return nil, err
	}
	written := strings.Join(nameParts, ".")
	if len(nameParts) > 1 {
		return nil, fmt.Errorf("ALTER TRIGGER %s names a schema, and a trigger is in its table's schema; write the trigger's name alone", written)
	}
	p.skipWhitespace()
	clause := strings.ToUpper(p.current.Value)
	if p.current.Type != lexer.TokenIdentifier || (clause != "ENABLE" && clause != "DISABLE") {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("%w: ALTER TRIGGER %s %s; Ptah reads ALTER TRIGGER ENABLE and DISABLE",
			ptaherr.ErrUnsupportedFeature, written, p.current.Value))
	}
	p.advance()
	return ast.NewCreateTrigger(written, "").SetDisabled(clause == "DISABLE").SetStatusOnly(), nil
}

// plsqlTriggerTarget is what an Oracle trigger fires on: its timing, its events
// and its table, as written.
type plsqlTriggerTarget struct {
	timing, event, table string
}

// parsePLSQLTriggerTarget reads the timing, the events and the table of the
// trigger written as written, refusing a compound trigger and a trigger on a
// schema or a database event by name.
func (p *Parser) parsePLSQLTriggerTarget(written string) (plsqlTriggerTarget, error) {
	var target plsqlTriggerTarget
	if p.current.MatchIdentifierValue("FOR") {
		return target, p.notModeledTrigger(written, "is a compound trigger, which Ptah does not model")
	}
	timing, err := p.parseTriggerTiming()
	if err != nil {
		return target, err
	}
	p.skipWhitespace()
	if word := strings.ToUpper(p.current.Value); p.current.Type == lexer.TokenIdentifier && systemTriggerEvents[word] {
		return target, p.notModeledTrigger(written,
			fmt.Sprintf("fires on the %s event of a schema or a database, and Ptah models triggers on a table or a view", word))
	}
	event, err := p.parseTriggerEvents()
	if err != nil {
		return target, err
	}
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "ON"); err != nil {
		return target, fmt.Errorf("expected ON after trigger event: %w", err)
	}
	p.skipWhitespace()
	if p.onSchemaOrDatabase() {
		return target, p.notModeledTrigger(written,
			fmt.Sprintf("fires on %s, and Ptah models triggers on a table or a view", strings.ToUpper(p.current.Value)))
	}
	table, err := p.parseFoundName("trigger table name", pathRelation)
	if err != nil {
		return target, err
	}
	if ref, ok := tableref.Parse(table); ok && ref.Schema != "" && strings.EqualFold(ref.Name, "SCHEMA") {
		return target, p.notModeledTrigger(written, "fires on a schema, and Ptah models triggers on a table or a view")
	}
	return plsqlTriggerTarget{timing: timing, event: event, table: table}, nil
}

// parsePLSQLTriggerClauses reads the clauses between the table and the body
// into trigger: REFERENCING, FOR EACH ROW, ENABLE or DISABLE, and WHEN. An
// edition clause and an order clause are refused by name.
func (p *Parser) parsePLSQLTriggerClauses(trigger *ast.CreateTriggerNode, written string) error {
	oldAlias, newAlias, err := p.parsePLSQLTriggerReferencing(written)
	if err != nil {
		return err
	}
	forEach, err := p.parsePLSQLTriggerLevel(trigger.Timing)
	if err != nil {
		return err
	}
	if err := p.refusePLSQLTriggerClause(written); err != nil {
		return err
	}
	trigger.SetRowAliases(oldAlias, newAlias).SetForEach(forEach).SetDisabled(p.parsePLSQLTriggerStatus())
	if !p.current.MatchIdentifierValue("WHEN") {
		return nil
	}
	if trigger.Timing == "INSTEAD OF" {
		// ORA-25004 on 23: the statement fails and no trigger is created.
		return ptaherr.At(p.current.Start, fmt.Errorf("trigger %s fires INSTEAD OF and has a WHEN condition; "+
			"Oracle takes a WHEN only on a BEFORE or AFTER trigger", written))
	}
	p.advance()
	p.skipWhitespace()
	when, err := p.collectParenthesizedBody("trigger WHEN condition")
	if err != nil {
		return err
	}
	trigger.SetWhen(when)
	p.skipWhitespace()
	return nil
}

// notModeledTrigger refuses the trigger written as name, saying why.
func (p *Parser) notModeledTrigger(name, why string) error {
	return ptaherr.At(p.current.Start, fmt.Errorf("%w: trigger %s %s; keep it out of the schema",
		ptaherr.ErrUnsupportedFeature, name, why))
}

// onSchemaOrDatabase reports whether the word after ON names a schema, a
// database, a pluggable database or a nested table column rather than a table
// or a view.
func (p *Parser) onSchemaOrDatabase() bool {
	if p.current.Type != lexer.TokenIdentifier {
		return false
	}
	switch strings.ToUpper(p.current.Value) {
	case "SCHEMA", "DATABASE", "PLUGGABLE", "NESTED":
		return true
	default:
		return false
	}
}

// parsePLSQLTriggerReferencing reads REFERENCING {OLD | NEW} [AS] alias, each
// at most once and in either order, and returns the aliases, an alias equal to
// its row's own name read as none. PARENT, the row of a nested table trigger,
// is refused.
func (p *Parser) parsePLSQLTriggerReferencing(trigger string) (oldAlias, newAlias string, err error) {
	if !p.current.MatchIdentifierValue("REFERENCING") {
		return "", "", nil
	}
	p.advance()
	p.skipWhitespace()
	seen := make(map[string]bool, 2)
	for p.current.MatchIdentifierValue("OLD") || p.current.MatchIdentifierValue("NEW") || p.current.MatchIdentifierValue("PARENT") {
		row := strings.ToUpper(p.current.Value)
		if row == "PARENT" {
			return "", "", p.notModeledTrigger(trigger, "names a parent row, which only a nested table trigger has, and Ptah does not model one")
		}
		if seen[row] {
			return "", "", ptaherr.At(p.current.Start, fmt.Errorf("REFERENCING names the %s row twice", row))
		}
		seen[row] = true
		p.advance()
		p.skipWhitespace()
		if p.current.MatchIdentifierValue("AS") {
			p.advance()
			p.skipWhitespace()
		}
		alias, err := p.expectIdentifier()
		if err != nil {
			return "", "", fmt.Errorf("expected the name of the %s row: %w", row, err)
		}
		if strings.EqualFold(alias, row) {
			alias = ""
		}
		if row == "OLD" {
			oldAlias = alias
		} else {
			newAlias = alias
		}
		p.skipWhitespace()
	}
	if len(seen) == 0 {
		return "", "", ptaherr.At(p.current.Start, fmt.Errorf("expected OLD or NEW after REFERENCING"))
	}
	return oldAlias, newAlias, nil
}

// parsePLSQLTriggerLevel reads FOR EACH ROW. Without it the trigger fires for
// each statement, and an INSTEAD OF trigger for each row all the same.
func (p *Parser) parsePLSQLTriggerLevel(timing string) (string, error) {
	if !p.current.MatchIdentifierValue("FOR") {
		if timing == "INSTEAD OF" {
			return "ROW", nil
		}
		return "STATEMENT", nil
	}
	p.advance()
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "EACH"); err != nil {
		return "", fmt.Errorf("expected EACH ROW after FOR: %w", err)
	}
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "ROW"); err != nil {
		return "", fmt.Errorf("expected ROW after FOR EACH: %w", err)
	}
	p.skipWhitespace()
	return "ROW", nil
}

// refusePLSQLTriggerClause refuses the clauses between FOR EACH ROW and the
// status that the model does not hold: an edition clause and an order clause.
func (p *Parser) refusePLSQLTriggerClause(trigger string) error {
	if p.current.Type != lexer.TokenIdentifier {
		return nil
	}
	switch word := strings.ToUpper(p.current.Value); word {
	case "FORWARD", "REVERSE", "CROSSEDITION":
		return p.notModeledTrigger(trigger, "is a crossedition trigger, which Ptah does not model")
	case "FOLLOWS", "PRECEDES":
		return p.notModeledTrigger(trigger, fmt.Sprintf("states %s, which Ptah does not model on Oracle", word))
	default:
		return nil
	}
}

// parsePLSQLTriggerStatus reads ENABLE or DISABLE and reports whether the
// trigger is created disabled.
func (p *Parser) parsePLSQLTriggerStatus() bool {
	switch {
	case p.current.MatchIdentifierValue("DISABLE"):
		p.advance()
		p.skipWhitespace()
		return true
	case p.current.MatchIdentifierValue("ENABLE"):
		p.advance()
		p.skipWhitespace()
	}
	return false
}

// collectPLSQLUnitBody reads a PL/SQL block from the current token through
// the semicolon that ends the unit, and returns it with that semicolon, which
// belongs to the block: the server creates a unit without it INVALID.
//
// The unit ends where the Oracle statement splitter ends it, so a reader and
// an executor of one script agree: the block tracker of package sqlcompound
// decides which semicolon is body text, an END IF; or a nested block's END;
// included. It reads the statement's header first, from statementStart.
func (p *Parser) collectPLSQLUnitBody(statementStart int) (string, error) {
	bodyStart := p.current.Start
	state := sqlcompound.New(p.dialect)
	prefix := lexer.NewLexerWithOptions(p.input[statementStart:bodyStart], routineCursor{parser: p}.FamilyOptions())
	for token := prefix.NextToken(); token.Type != lexer.TokenEOF; token = prefix.NextToken() {
		observeCompound(&state, token)
	}
	for !p.isAtEnd() {
		if err := p.checkTimeout(); err != nil {
			return "", err
		}
		token := p.current
		if token.Type == lexer.TokenSemicolon && !state.KeepSemicolonInsideStatement() {
			end := token.Start
			if state.TerminatorBelongsToStatement() {
				end = token.End
			}
			body := p.rawStatementFragment(bodyStart, end)
			p.advance()
			return body, nil
		}
		observeCompound(&state, token)
		p.advance()
	}
	if state.Unterminated() {
		return "", ptaherr.At(p.current.Start, fmt.Errorf("unterminated trigger body"))
	}
	return p.rawStatementFragment(bodyStart, p.previous.End), nil
}

// atPLSQLUnitTerminator reports whether the current token is a slash alone on
// its line right after a PL/SQL unit, the line SQL*Plus and SQLcl take as the
// end of the unit and the order to run it. read is the statements read so
// far, the unit last.
//
// After any other statement such a line runs the statement a second time in
// those tools, so it is not skipped there and the read refuses it as it
// refuses any statement it cannot read.
func (p *Parser) atPLSQLUnitTerminator(read []ast.Node) bool {
	if len(read) == 0 || !p.readsPLSQLTriggers() || !p.current.MatchOperatorValue("/") || !plsqlUnit(read[len(read)-1]) {
		return false
	}
	if p.previous.Type != lexer.TokenWhitespace || !strings.ContainsAny(p.previous.Value, "\r\n") {
		return false
	}
	rest := p.input[p.current.End:]
	line, _, _ := strings.Cut(rest, "\n")
	return strings.TrimSpace(line) == ""
}

// plsqlUnit reports whether node is a unit whose body is a PL/SQL block: a
// trigger or a routine.
func plsqlUnit(node ast.Node) bool {
	switch node.(type) {
	case *ast.CreateTriggerNode, *ast.CreateFunctionNode, *ast.RoutineNode:
		return true
	default:
		return false
	}
}
