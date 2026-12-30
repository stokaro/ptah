package parser

import (
	"fmt"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/lexer"
)

// parseCreateTemporary reads what follows CREATE TEMP or CREATE TEMPORARY.
//
// A temporary table, view or sequence is refused by name with
// [TemporaryRefusal], which says why. A temporary trigger is read as the trigger it creates and noted
// for the schema read to refuse ([Parser.TemporaryTrigger]): the linters read
// a migration file with this parser, and they report a temporary trigger as
// they report any other.
func (p *Parser) parseCreateTemporary(target string, statementStart int) (ast.Node, error) {
	p.advance()
	p.skipWhitespace()
	// A T-SQL trigger is never temporary; SQL Server answers Msg 343, Unknown
	// object type 'TEMP', so the target is refused as any other is.
	if p.current.MatchIdentifierValue("TRIGGER") && !p.readsTransactSQLTriggers() {
		node, err := p.parseCreateTrigger(statementStart)
		if trigger, ok := node.(*ast.CreateTriggerNode); ok && err == nil {
			p.recordTemporaryTrigger(trigger, target)
		}
		return node, err
	}
	return p.refuseTemporaryTarget(target)
}

// refuseTemporaryTarget refuses the object the word or words target, such as
// TEMP or GLOBAL TEMPORARY, made temporary: a table, a view or a sequence is
// refused by name with [TemporaryRefusal], and any other target as one the
// grammar does not have after those words.
//
// Measured on PostgreSQL 18.7: CREATE TEMP SEQUENCE creates the sequence in
// the session's pg_temp_N, and MariaDB documents CREATE TEMPORARY SEQUENCE as
// a sequence of the session alone.
func (p *Parser) refuseTemporaryTarget(target string) (ast.Node, error) {
	switch kind := strings.ToUpper(p.current.Value); {
	case p.current.Type == lexer.TokenIdentifier && (kind == "TABLE" || kind == "VIEW" || kind == "SEQUENCE"):
		return nil, ptaherr.At(p.current.Start, TemporaryRefusal("CREATE "+target+" "+kind, strings.ToLower(kind)))
	default:
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("unsupported CREATE %s target: %s", target, p.current.Value))
	}
}

// parseCreateScopedTemporary reads what follows CREATE GLOBAL, LOCAL or
// PRIVATE when TEMP or TEMPORARY comes next, which the dispatch checked.
//
// The words name a temporary object, and each is refused with the temporary
// refusal of [refuseTemporaryTarget]. Measured on PostgreSQL 18.7: CREATE
// GLOBAL TEMP TABLE warns that GLOBAL is deprecated and creates a temporary
// table in pg_temp_N, as CREATE LOCAL TEMPORARY TABLE does. Oracle 23.26.4
// creates a PRIVATE TEMPORARY TABLE whose definition, as its rows, belongs to
// the session.
//
// Oracle's GLOBAL TEMPORARY TABLE differs: the catalog lists it among the
// schema's tables with TEMPORARY 'Y', and only its rows belong to a session.
// Ptah renders no such table and reads it as no table, so where the grammar
// says GLOBAL TEMPORARY keeps a table's definition
// ([descriptor.StatementGrammar.PersistentGlobalTemporaryTables]), the
// statement is refused by name as one Ptah does not model.
func (p *Parser) parseCreateScopedTemporary(scope string) (ast.Node, error) {
	p.advance()
	p.skipWhitespace()
	target := scope + " " + strings.ToUpper(p.current.Value)
	p.advance()
	p.skipWhitespace()
	if scope == "GLOBAL" && p.target.grammar.Statements.PersistentGlobalTemporaryTables && p.current.MatchIdentifierValue("TABLE") {
		return nil, ptaherr.At(p.current.Start, &ptaherr.CapabilityError{
			Dialect: platform.NormalizeDialect(p.dialect),
			Feature: "global temporary tables",
			Err:     ptaherr.ErrUnsupportedFeature,
			Message: fmt.Sprintf("CREATE %s TABLE is unsupported: %s keeps the definition of a global temporary table "+
				"in the schema and its rows in each session, and Ptah does not model such a table", target, p.dialect),
		})
	}
	return p.refuseTemporaryTarget(target)
}
