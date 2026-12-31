package parser

import (
	"errors"
	"fmt"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/lexer"
	"ptah.run/internal/mysqlname"
	"ptah.run/internal/tableref"
)

// replacingTrigger keeps OR REPLACE, or SQL Server's OR ALTER, on a trigger
// parsed into a CreateTriggerNode. A trigger kept as raw SQL carries its own
// text and is returned unchanged.
func replacingTrigger(node ast.Node, err error) (ast.Node, error) {
	if err != nil {
		return nil, err
	}
	if trigger, ok := node.(*ast.CreateTriggerNode); ok {
		return trigger.SetReplace(), nil
	}
	return node, nil
}

// endsRoutineSettingValue reports whether a keyword starts the next clause of a
// routine header, and therefore ends the value being read.

func (p *Parser) parseCreateTrigger(statementStart int) (ast.Node, error) {
	if err := p.expect(lexer.TokenIdentifier, "TRIGGER"); err != nil {
		return nil, err
	}
	p.skipWhitespace()

	if p.readsTransactSQLTriggers() {
		return p.parseTransactSQLTrigger()
	}
	if p.readsPLSQLTriggers() {
		return p.parsePLSQLTrigger(statementStart)
	}

	guarded, err := p.parseCreateTriggerIfNotExists()
	if err != nil {
		return nil, err
	}

	nameParts, err := p.parseIdentifierParts("trigger name")
	if err != nil {
		return nil, err
	}
	p.skipWhitespace()

	timing, err := p.parseTriggerTiming()
	if err != nil {
		return nil, err
	}
	p.skipWhitespace()

	event, err := p.parseTriggerEvents()
	if err != nil {
		return nil, err
	}
	p.skipWhitespace()

	if err := p.expect(lexer.TokenIdentifier, "ON"); err != nil {
		return nil, fmt.Errorf("expected ON after trigger event: %w", err)
	}
	p.skipWhitespace()

	tableName, err := p.parseFoundName("trigger table name", pathRelation)
	if err != nil {
		return nil, err
	}
	triggerName, tableName, err := p.triggerSchema(nameParts, tableName)
	if err != nil {
		return nil, err
	}
	p.skipWhitespace()

	oldTable, newTable, err := p.parseOptionalTriggerReferencing()
	if err != nil {
		return nil, err
	}
	p.skipWhitespace()

	forEach, err := p.parseOptionalTriggerForEach()
	if err != nil {
		return nil, err
	}
	p.skipWhitespace()

	when, err := p.parseOptionalTriggerWhen()
	if err != nil {
		return nil, err
	}
	p.skipWhitespace()

	trigger := ast.NewCreateTrigger(triggerName, tableName).
		SetTiming(timing).
		SetEvent(event).
		SetForEach(forEach).
		SetReferencing(oldTable, newTable).
		SetWhen(when)
	trigger.IfNotExists = guarded

	if p.current.MatchIdentifierValue("EXECUTE") {
		return p.parseTriggerExecuteClause(trigger)
	}
	if err := p.parseOptionalTriggerOrder(trigger); err != nil {
		return nil, err
	}

	body, err := p.collectTriggerBody()
	if err != nil {
		return nil, err
	}
	return trigger.SetBody(body), nil
}

// triggerSchema is the name of a trigger whose name was written as nameParts,
// and the table it is on, written as table, once the schema on the name is
// read. A trigger has no schema of its own in the schema model: it is in its
// table's.
//
// Where the dialect's trigger name may carry a schema
// ([descriptor.RoutineGrammar.TriggerNameSchema]), the schema is the table's:
// a table named without one is read in it, and a table in another schema is
// refused, as the server refuses it. The schemas compare by the dialect's
// rule for table names ([identifier.Semantics.TableIdentityKey]): SQLite
// matches ASCII letters in either case, so `MAIN.t ON main.u` is one schema.
// A MySQL or MariaDB server folds database names only when it was started
// with lower_case_table_names 1 or 2. A connection that read the setting says
// so ([WithNameFolding]), and on such a server the schemas also compare as the
// server lowers them ([mysqlname.Lowered]): MySQL 26.10.0 and MariaDB 12.3.3
// started with 1 create `Q1.t ON q1.u` as q1.t. A file read without that
// answer compares the schemas as written, and so does one read for a server
// started with 0, which refuses `Q1.t ON q1.u` with ERROR 1435. A schema
// that is the dialect's default leaves an unqualified table as written, as it
// reads everywhere else. Elsewhere a
// trigger name takes no schema, and one is refused: kept, the name was the
// whole qualified spelling, and the server created a trigger whose name holds
// a dot. A parser with no dialect keeps the name as written.
func (p *Parser) triggerSchema(nameParts []string, table string) (name, onTable string, err error) {
	written := strings.Join(nameParts, ".")
	if len(nameParts) == 1 || p.dialect == "" {
		return written, table, nil
	}
	if !p.target.grammar.Routines.TriggerNameSchema || len(nameParts) > 2 {
		return "", "", fmt.Errorf("trigger name %s names a schema, and a trigger here is in its table's schema; "+
			"write the trigger's name alone and qualify its table", written)
	}
	key := identifier.ForDialect(p.dialect).TableIdentityKey
	folds := p.nameFolding == catalog.NameFoldingFolds
	same := func(left, right string) bool {
		return key(left) == key(right) || mysqlname.NamesOf(folds).Same(left, right)
	}
	schema := unquotedNamePart(nameParts[0])
	ref, ok := tableref.Parse(table)
	switch {
	case ok && ref.Qualified && !same(ref.Schema, schema):
		return "", "", p.triggerOutsideTableSchema(written, schema, table, ref.Schema)
	case ok && !ref.Qualified && !same(schema, p.target.defaultSchema):
		table = nameParts[0] + "." + table
	}
	return nameParts[1], table, nil
}

// triggerOutsideTableSchema refuses the trigger written as written, in
// schema, on table, in tableSchema, and says how to write it. Where the two
// schemas differ only as a server that folds names lowers them, it says why
// they are two: the connection read a server that keeps names apart, or no
// connection said.
func (p *Parser) triggerOutsideTableSchema(written, schema, table, tableSchema string) error {
	refusal := fmt.Sprintf("trigger %s is in schema %s and its table %s in schema %s; "+
		"a trigger has to be in its table's schema, so write the trigger's name alone or qualify it with %s",
		written, schema, table, tableSchema, tableSchema)
	if mysqlname.Lowered(schema) != mysqlname.Lowered(tableSchema) {
		return errors.New(refusal)
	}
	if p.nameFolding == catalog.NameFoldingExact {
		return errors.New(refusal + "; the two differ only in letter case, and this server keeps such names apart")
	}
	return errors.New(refusal + "; the two differ only in letter case, which a server that folds names reads as one, " +
		"and no connection said whether this one does")
}

// parseTriggerExecuteClause reads the PostgreSQL
// EXECUTE FUNCTION|PROCEDURE name() tail of a CREATE TRIGGER.
//
// The argument list contains text values, separate from the function's own
// parameter list. Keeping them on the node prevents schema reads from
// treating an existing argument-bearing trigger as absent (issue #5978).
func (p *Parser) parseTriggerExecuteClause(trigger *ast.CreateTriggerNode) (ast.Node, error) {
	p.advance()
	p.skipWhitespace()
	if !p.current.MatchIdentifierValue("FUNCTION") && !p.current.MatchIdentifierValue("PROCEDURE") {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected FUNCTION or PROCEDURE after EXECUTE"))
	}
	p.advance()
	p.skipWhitespace()

	functionName, err := p.parseQualifiedIdentifier("trigger function name")
	if err != nil {
		return nil, err
	}
	called, err := p.expressionOnPath(functionName + "()")
	if err != nil {
		return nil, ptaherr.At(p.current.Start, err)
	}
	functionName = strings.TrimSuffix(called, "()")
	p.skipWhitespace()
	if !p.current.MatchOperatorValue("(") {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected '(' after trigger function name"))
	}
	p.advance()
	p.skipWhitespace()
	var arguments []string
	for !p.current.MatchOperatorValue(")") {
		if p.current.Type != lexer.TokenString && p.current.Type != lexer.TokenIdentifier {
			return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected a trigger function argument, got %s %q", p.current.Type, p.current.Value))
		}
		value := p.current.Value
		if p.current.Type == lexer.TokenString {
			var ok bool
			value, ok = lexer.StringValue(value, p.stringLiteralOptions())
			if !ok {
				return nil, ptaherr.At(p.current.Start, fmt.Errorf("invalid trigger function string argument"))
			}
		}
		arguments = append(arguments, value)
		p.advance()
		p.skipWhitespace()
		if p.current.MatchOperatorValue(")") {
			break
		}
		if err := p.expect(lexer.TokenOperator, ","); err != nil {
			return nil, fmt.Errorf("expected ',' between trigger function arguments: %w", err)
		}
		p.skipWhitespace()
		if p.current.MatchOperatorValue(")") {
			return nil, ptaherr.At(p.current.Start, fmt.Errorf("missing trigger function argument after ','"))
		}
	}
	p.advance()

	return trigger.SetFunctionName(functionName).SetFunctionArguments(arguments).SetExternalFunction(), nil
}

// parseCreateTriggerIfNotExists reads the IF NOT EXISTS after CREATE TRIGGER
// where the dialect's server takes it
// ([descriptor.StatementGrammar.TriggerIfNotExists]) and refuses it by name
// where the server refuses it. PostgreSQL 18.7 and CockroachDB 26.4.2 answer
// a syntax error at NOT; SQLite 3.54.0, MySQL 26.10, MariaDB 12.3 and Oracle
// 23.26.4 take the guard.
// Without the refusal the guard is dropped, and a file the server refuses
// passes the read and is applied. A trigger named if is read as a name.
func (p *Parser) parseCreateTriggerIfNotExists() (bool, error) {
	if !p.current.MatchIdentifierValue("IF") || !p.nextIsWord("NOT") {
		return false, nil
	}
	if p.dialect != "" && !p.target.grammar.Statements.TriggerIfNotExists {
		return false, ptaherr.At(p.current.Start, fmt.Errorf("CREATE TRIGGER IF NOT EXISTS: %s takes no IF NOT EXISTS on CREATE TRIGGER", p.dialect))
	}
	if _, err := p.parseOptionalIfNotExists(); err != nil {
		return false, err
	}
	p.skipWhitespace()
	return true, nil
}

func (p *Parser) parseTriggerTiming() (string, error) {
	switch {
	case p.target.grammar.Statements.TriggerDefaultsBefore && (p.current.MatchIdentifierValue("INSERT") || p.current.MatchIdentifierValue("UPDATE") || p.current.MatchIdentifierValue("DELETE")):
		return "BEFORE", nil
	case p.current.MatchIdentifierValue("BEFORE"), p.current.MatchIdentifierValue("AFTER"):
		timing := strings.ToUpper(p.current.Value)
		p.advance()
		return timing, nil
	case p.current.MatchIdentifierValue("INSTEAD"):
		p.advance()
		p.skipWhitespace()
		if err := p.expect(lexer.TokenIdentifier, "OF"); err != nil {
			return "", fmt.Errorf("expected OF after INSTEAD in trigger timing: %w", err)
		}
		return "INSTEAD OF", nil
	default:
		return "", ptaherr.At(p.current.Start, fmt.Errorf("expected trigger timing, got %s", p.current.Type))
	}
}

// parseTriggerEvents reads the events a trigger fires on: one of INSERT,
// UPDATE [OF column, ...], DELETE and TRUNCATE, or several joined by OR, which
// is every form PostgreSQL 18 accepts. The answer keeps the order written and
// separates the members with " OR " and the columns with ", ", whatever
// spacing the source used.
func (p *Parser) parseTriggerEvents() (string, error) {
	var events []string
	for {
		event, err := p.parseTriggerEvent()
		if err != nil {
			return "", err
		}
		events = append(events, event)
		p.skipWhitespace()
		if !p.current.MatchIdentifierValue("OR") {
			return strings.Join(events, " OR "), nil
		}
		p.advance()
		p.skipWhitespace()
	}
}

func (p *Parser) parseTriggerEvent() (string, error) {
	switch {
	case p.current.MatchIdentifierValue("INSERT"), p.current.MatchIdentifierValue("DELETE"),
		p.current.MatchIdentifierValue("TRUNCATE"):
		event := strings.ToUpper(p.current.Value)
		p.advance()
		return event, nil
	case p.current.MatchIdentifierValue("UPDATE"):
		return p.parseUpdateTriggerEvent()
	default:
		return "", ptaherr.At(p.current.Start, fmt.Errorf("expected trigger event, got %s", p.current.Type))
	}
}

// parseUpdateTriggerEvent reads UPDATE and the column list an OF clause gives
// it, stopping before the OR or ON that follows the last column.
func (p *Parser) parseUpdateTriggerEvent() (string, error) {
	p.advance()
	p.skipWhitespace()
	if !p.current.MatchIdentifierValue("OF") {
		return "UPDATE", nil
	}
	p.advance()
	p.skipWhitespace()

	var columns []string
	for {
		column, err := p.expectIdentifier()
		if err != nil {
			return "", fmt.Errorf("expected trigger UPDATE OF column: %w", err)
		}
		columns = append(columns, column)
		p.skipWhitespace()
		if !p.current.MatchOperatorValue(",") {
			return "UPDATE OF " + strings.Join(columns, ", "), nil
		}
		p.advance()
		p.skipWhitespace()
	}
}

// parseOptionalTriggerReferencing reads the REFERENCING clause of a trigger
// with transition tables: OLD TABLE [AS] name and NEW TABLE [AS] name, in
// either order, each at most once.
//
// It reads the clause on a PostgreSQL-family read only. Oracle spells a
// different clause the same way -- REFERENCING OLD AS o, row aliases rather
// than tables -- which [Parser.parsePLSQLTrigger] reads.
func (p *Parser) parseOptionalTriggerReferencing() (oldTable, newTable string, err error) {
	if !p.current.MatchIdentifierValue("REFERENCING") || !p.readsPostgresTriggerClauses() {
		return "", "", nil
	}
	p.advance()
	p.skipWhitespace()
	for p.current.MatchIdentifierValue("OLD") || p.current.MatchIdentifierValue("NEW") {
		which := strings.ToUpper(p.current.Value)
		p.advance()
		p.skipWhitespace()
		if err := p.expect(lexer.TokenIdentifier, "TABLE"); err != nil {
			return "", "", fmt.Errorf("expected TABLE after REFERENCING %s: %w", which, err)
		}
		p.skipWhitespace()
		if p.current.MatchIdentifierValue("AS") {
			p.advance()
			p.skipWhitespace()
		}
		name, err := p.expectIdentifier()
		if err != nil {
			return "", "", fmt.Errorf("expected transition table name: %w", err)
		}
		target := &newTable
		if which == "OLD" {
			target = &oldTable
		}
		if *target != "" {
			return "", "", ptaherr.At(p.current.Start, fmt.Errorf("REFERENCING names the %s transition table twice", which))
		}
		*target = name
		p.skipWhitespace()
	}
	if oldTable == "" && newTable == "" {
		return "", "", ptaherr.At(p.current.Start, fmt.Errorf("expected OLD TABLE or NEW TABLE after REFERENCING"))
	}
	return oldTable, newTable, nil
}

// parseOptionalTriggerWhen reads a WHEN clause and returns its condition
// without the parentheses, on a PostgreSQL-family read. SQLite writes a WHEN
// of its own, without parentheses, and it stays in the text the body reader
// keeps, as it does on a read that names no dialect. Oracle's is read by
// [Parser.parsePLSQLTrigger].
func (p *Parser) parseOptionalTriggerWhen() (string, error) {
	if !p.current.MatchIdentifierValue("WHEN") || !p.readsPostgresTriggerClauses() {
		return "", nil
	}
	p.advance()
	p.skipWhitespace()
	return p.collectParenthesizedBody("trigger WHEN condition")
}

// readsPostgresTriggerClauses reports whether this read takes WHEN and
// REFERENCING as PostgreSQL defines them, as the dialect's descriptor states.
func (p *Parser) readsPostgresTriggerClauses() bool {
	return p.target.grammar.Routines.TriggerConditions
}

// parseOptionalTriggerForEach reads FOR [EACH] ROW or STATEMENT. PostgreSQL
// makes EACH optional.
func (p *Parser) parseOptionalTriggerForEach() (string, error) {
	if !p.current.MatchIdentifierValue("FOR") {
		if p.target.grammar.Routines.StatementTriggerByDefault {
			return "STATEMENT", nil
		}
		return "ROW", nil
	}
	p.advance()
	p.skipWhitespace()
	if p.current.MatchIdentifierValue("EACH") {
		p.advance()
		p.skipWhitespace()
	}

	forEach, err := p.expectIdentifier()
	if err != nil {
		return "", fmt.Errorf("expected trigger FOR EACH target: %w", err)
	}
	return strings.ToUpper(forEach), nil
}

// parseOptionalTriggerOrder reads MySQL's trigger_order clause, `FOLLOWS name`
// or `PRECEDES name`, between FOR EACH ROW and the body, on MySQL and MariaDB
// and in a document read with no dialect. Left in the body, the clause is
// compared with a body the server reports without it, and the trigger is
// planned again on every run.
func (p *Parser) parseOptionalTriggerOrder(trigger *ast.CreateTriggerNode) error {
	if p.dialect != "" && !p.target.grammar.Routines.TriggerStatementBody {
		return nil
	}
	follows := p.current.MatchIdentifierValue("FOLLOWS")
	if !follows && !p.current.MatchIdentifierValue("PRECEDES") {
		return nil
	}
	p.advance()
	p.skipWhitespace()
	other, err := p.expectIdentifier()
	if err != nil {
		return fmt.Errorf("expected the trigger name of the trigger order clause: %w", err)
	}
	p.skipWhitespace()
	if follows {
		trigger.SetFollows(other)
		return nil
	}
	trigger.SetPrecedes(other)
	return nil
}
