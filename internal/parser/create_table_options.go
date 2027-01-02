package parser

import (
	"fmt"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/collatedkey"
	"ptah.run/internal/lexer"
)

// skipOptionEquals consumes the optional separator before a table option value.
func (p *Parser) skipOptionEquals() {
	if p.current.MatchOperatorValue("=") {
		p.advance()
		p.skipWhitespace()
	}
}

// tableOptionEquals keeps the required separator on other dialects.
// In particular, ClickHouse expects ENGINE = before an engine name.
func (p *Parser) tableOptionEquals(option string) error {
	if p.target.schemaAttributes {
		p.skipOptionEquals()
		return nil
	}
	if err := p.expect(lexer.TokenOperator, "="); err != nil {
		return fmt.Errorf("expected '=' after %s: %w", option, err)
	}
	p.skipWhitespace()
	return nil
}

// tableOptionName reads the engine, character set or collation the same
// way CREATE DATABASE reads its names. Store the name without its quotes
// so it can be compared with the catalog entry.
func (p *Parser) tableOptionName() (string, error) {
	if !p.target.schemaAttributes {
		return p.expectIdentifier()
	}
	name, ok := collatedkey.CollationName(p.current)
	if !ok || name == "" {
		return "", ptaherr.At(p.current.Start, fmt.Errorf("expected a name, got %s", abbreviatedToken(p.current.Value)))
	}
	p.advance()
	return name, nil
}

// handleTableEngine reads `ENGINE = name`. On an engine whose grammar takes
// engine arguments, an argument list after the name is read with it, the
// arguments as written between the parentheses, as ClickHouse prints
// `ENGINE = ReplacingMergeTree(ver)`; an empty list is the name alone, which
// is how the server prints `ENGINE = MergeTree()` back. Anywhere else,
// including a document of no dialect and a dialect no descriptor names, the
// list is not read and the statement is refused at it: the descriptor states
// which grammar has the form, and read elsewhere, `ENGINE = InnoDB(x)` would
// parse for an engine that defines no engine arguments.
func (p *Parser) handleTableEngine(table *ast.CreateTableNode) error {
	p.advance()
	p.skipWhitespace()
	if err := p.tableOptionEquals("ENGINE"); err != nil {
		return err
	}
	value, err := p.tableOptionName()
	if err != nil {
		return fmt.Errorf("expected engine value: %w", err)
	}
	p.skipWhitespace()
	if p.current.MatchOperatorValue("(") && p.target.grammar.Statements.EngineArguments {
		open := p.current.Start
		p.advance()
		tokens, err := p.readGroup(open, "argument list of ENGINE "+value)
		if err != nil {
			return err
		}
		if arguments := lexer.SourceText(tokens); arguments != "" {
			value += "(" + arguments + ")"
		}
	}
	table.SetOption("ENGINE", value)
	return nil
}

func (p *Parser) handleTableCharset(table *ast.CreateTableNode, option string) error {
	// Handle CHARSET
	p.advance()
	p.skipWhitespace()
	if option == "CHARACTER" {
		if err := p.expect(lexer.TokenIdentifier, "SET"); err != nil {
			return fmt.Errorf("expected SET after CHARACTER: %w", err)
		}
		p.skipWhitespace()
	}
	p.skipOptionEquals()
	value, err := p.tableOptionName()
	if err != nil {
		return fmt.Errorf("expected charset value: %w", err)
	}
	table.SetOption("CHARSET", value)
	return nil
}

func (p *Parser) handleTableCollate(table *ast.CreateTableNode) error {
	// Handle COLLATE
	p.advance()
	p.skipWhitespace()
	p.skipOptionEquals()
	value, err := p.tableOptionName()
	if err != nil {
		return fmt.Errorf("expected collate value: %w", err)
	}
	table.SetOption("COLLATE", value)
	return nil
}

// handleTableComment reads a table's COMMENT option, `COMMENT = 'text'` or
// `COMMENT 'text'` as MySQL, MariaDB and ClickHouse all take it, as the text
// the server stores (stokaro/ptah#3874).
func (p *Parser) handleTableComment(table *ast.CreateTableNode) error {
	p.advance()
	p.skipWhitespace()
	if p.current.Type == lexer.TokenOperator && p.current.Value == "=" {
		p.advance()
	}
	text, err := p.stringConstant("table comment")
	if err != nil {
		return err
	}
	table.Comment = text
	table.CommentStated = true
	return nil
}

func (p *Parser) handleTableAutoIncrement(table *ast.CreateTableNode) error {
	// Handle AUTO_INCREMENT
	p.advance()
	p.skipWhitespace()
	if err := p.tableOptionEquals("AUTO_INCREMENT"); err != nil {
		return err
	}
	// Handle numeric values which might be tokenized as operators
	var value string
	switch {
	case p.current.Type == lexer.TokenIdentifier:
		value = p.current.Value
		p.advance()
	case p.current.Type == lexer.TokenOperator && isNumeric(p.current.Value):
		value = p.current.Value
		p.advance()
	default:
		return ptaherr.At(p.current.Start, fmt.Errorf("expected auto increment value: got %s", p.current.Type))
	}

	table.SetOption("AUTO_INCREMENT", value)
	return nil
}

func (p *Parser) handleTableDefault(table *ast.CreateTableNode) error {
	p.advance()
	p.skipWhitespace()
	switch option := strings.ToUpper(p.current.Value); option {
	case "CHARSET", "CHARACTER":
		return p.handleTableCharset(table, option)
	case "COLLATE":
		return p.handleTableCollate(table)
	default:
		return ptaherr.At(p.current.Start, fmt.Errorf("unsupported DEFAULT option: %s", p.current.Value))
	}
}

func (p *Parser) handleRowFormat(table *ast.CreateTableNode) error {
	// Handle ROW_FORMAT
	p.advance()
	p.skipWhitespace()
	if err := p.tableOptionEquals("ROW_FORMAT"); err != nil {
		return err
	}
	value, err := p.expectIdentifier()
	if err != nil {
		return fmt.Errorf("expected row format value: %w", err)
	}
	table.SetOption("ROW_FORMAT", value)
	return nil
}

func (p *Parser) handleTablespace(table *ast.CreateTableNode) error {
	// Handle TABLESPACE
	p.advance()
	p.skipWhitespace()
	value, err := p.expectIdentifier()
	if err != nil {
		return fmt.Errorf("expected tablespace name: %w", err)
	}
	table.SetOption("TABLESPACE", value)
	return nil
}

// parseTableOptions parses table options like ENGINE, CHARSET, etc.
func (p *Parser) parseTableOptions(table *ast.CreateTableNode) error {
	for {
		// Check for timeout to prevent infinite loops
		if err := p.checkTimeout(); err != nil {
			return err
		}

		p.skipWhitespace()
		if p.current.MatchOperatorValue(",") {
			p.advance()
			continue
		}

		if p.current.Type != lexer.TokenIdentifier {
			break
		}

		var err error
		option := strings.ToUpper(p.current.Value)
		if isCreateTableOptionBoundary(option) {
			return nil
		}
		if handled, clauseErr := p.handleTableClause(table, option); handled {
			if clauseErr != nil {
				return clauseErr
			}
			continue
		}

		switch option {
		case "ENGINE":
			err = p.handleTableEngine(table)
		case "CHARSET", "CHARACTER":
			err = p.handleTableCharset(table, option)
		case "COLLATE":
			err = p.handleTableCollate(table)
		case "COMMENT":
			err = p.handleTableComment(table)
		case "AUTO_INCREMENT":
			err = p.handleTableAutoIncrement(table)
		case "DEFAULT":
			err = p.handleTableDefault(table)
		case "WITH":
			// Handle PostgreSQL WITH clause
			err = p.parsePostgreSQLWithClause(table)
		case "ROW_FORMAT":
			err = p.handleRowFormat(table)
		case "TABLESPACE":
			// Handle PostgreSQL TABLESPACE
			err = p.handleTablespace(table)
		default:
			var handled bool
			if handled, err = p.handleWordTableOption(table, option); !handled {
				// Unknown option, stop parsing
				err = ptaherr.At(p.current.Start, fmt.Errorf("unsupported table option: %s", option))
			}
		}

		if err != nil {
			return err
		}
	}

	return nil
}

func isCreateTableOptionBoundary(option string) bool {
	switch option {
	case "AS", "SELECT", "GO", "PARTITION":
		return true
	default:
		return false
	}
}

// clickHouseTableClauses are the MergeTree clauses that follow the column list,
// keyed by the option name [ast.CreateTableNode] carries them under -- which is
// the name the ClickHouse renderer reads them back out of.
//
// They are accepted for every dialect rather than gated on ClickHouse, because
// the parser is reached with no dialect at all on paths that only classify a
// file, and gating would refuse a valid ClickHouse file for want of a flag. A
// dialect that spells one of them at this position -- after the column list,
// where table options live -- with another meaning claims it through its owner
// first: PostgreSQL reads PARTITION BY as its partition key, and MySQL and
// MariaDB refuse it, since Ptah does not model their partitioning.
var clickHouseTableClauses = map[string]string{
	"ORDER_BY":     "ORDER BY",
	"PARTITION_BY": "PARTITION BY",
	"PRIMARY_KEY":  "PRIMARY KEY",
	"SAMPLE_BY":    "SAMPLE BY",
	"SETTINGS":     "SETTINGS",
	"TTL":          "TTL",
}

// handleTableClause reads an owner's option at the cursor, or else one of the
// ClickHouse clauses, and reports whether it read one. An owner's option comes
// first, so an owner that claims a clause spelled like a ClickHouse one reads
// it in its own document.
func (p *Parser) handleTableClause(table *ast.CreateTableNode, option string) (bool, error) {
	if p.claimOwnerTableOption(table) {
		return true, nil
	}
	return p.handleClickHouseTableClause(table, option)
}

// handleClickHouseTableClause reads the MergeTree clauses that sit among the
// table options, and reports whether option named one. They are dispatched here
// rather than as five more arms of [Parser.parseTableOptions] because that
// function is already at the branch limit the linter enforces, and a clause
// family is a thing on its own.
func (p *Parser) handleClickHouseTableClause(table *ast.CreateTableNode, option string) (bool, error) {
	switch option {
	case "ORDER":
		return true, p.handleClickHouseByClause(table, "BY", "ORDER_BY")
	case "SAMPLE":
		return true, p.handleClickHouseByClause(table, "BY", "SAMPLE_BY")
	case "PRIMARY":
		return true, p.handleClickHouseByClause(table, "KEY", "PRIMARY_KEY")
	case "SETTINGS":
		return true, p.handleClickHouseRawClause(table, "SETTINGS")
	case "TTL":
		// ClickHouse's TTL takes a date expression -- `TTL created_at +
		// INTERVAL 1 MONTH`. An owner that spells another clause with this
		// keyword claims it in its own document before this is reached
		// (stokaro/ptah#2236), so here TTL is ClickHouse's.
		return true, p.handleClickHouseRawClause(table, "TTL")
	default:
		return false, nil
	}
}

// handleClickHouseByClause reads `<keyword> <connector> <expression>`, where
// connector is BY or KEY, and stores the expression under option.
func (p *Parser) handleClickHouseByClause(table *ast.CreateTableNode, connector, option string) error {
	p.advance()
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, connector); err != nil {
		return fmt.Errorf("expected %s after %s: %w", connector, strings.TrimSuffix(option, "_BY"), err)
	}
	return p.captureTableClause(table, option)
}

// handleClickHouseRawClause reads `<keyword> <expression>` for the clauses that
// take no connector.
func (p *Parser) handleClickHouseRawClause(table *ast.CreateTableNode, option string) error {
	p.advance()
	return p.captureTableClause(table, option)
}

// captureTableClause stores the source text of the clause expression, byte for
// byte, under option.
//
// The bytes are sliced out of the parser's own input rather than rebuilt from
// tokens, because the point of reading these clauses is that the renderer
// writes them back: `ORDER BY (a, b)` re-rendered as `ORDER BY a, b` is a
// different table to ClickHouse, and a rebuilt string is where that difference
// would come from.
func (p *Parser) captureTableClause(table *ast.CreateTableNode, option string) error {
	value, start, err := p.captureExpression(p.endsTableClause, clickHouseTableClauses[option]+" expression")
	if err != nil {
		return err
	}
	if value == "" {
		return ptaherr.At(start, fmt.Errorf("expected an expression after %s", clickHouseTableClauses[option]))
	}
	table.SetOption(option, value)
	return nil
}

// endsTableClause reports whether the current token starts something other than
// the clause being read: the next clause, the end of the statement, or the
// body of a CREATE ... AS SELECT.
func (p *Parser) endsTableClause() bool {
	if p.current.Type == lexer.TokenSemicolon {
		return true
	}
	if p.current.Type != lexer.TokenIdentifier {
		return false
	}
	upper := strings.ToUpper(p.current.Value)
	switch upper {
	case "ORDER", "PARTITION", "PRIMARY", "SAMPLE", "SETTINGS", "TTL", "ENGINE", "COMMENT":
		return true
	}
	return isCreateTableOptionBoundary(upper)
}

// parsePostgreSQLWithClause parses PostgreSQL WITH clause for table options.
func (p *Parser) parsePostgreSQLWithClause(table *ast.CreateTableNode) error {
	if err := p.expect(lexer.TokenIdentifier, "WITH"); err != nil {
		return err
	}

	p.skipWhitespace()

	// Expect opening parenthesis
	if err := p.expect(lexer.TokenOperator, "("); err != nil {
		return fmt.Errorf("expected '(' after WITH: %w", err)
	}

	// Parse key-value pairs
	for {
		p.skipWhitespace()

		// Check for closing parenthesis
		if p.current.Type == lexer.TokenOperator && p.current.Value == ")" {
			break
		}

		// Get option name
		if p.current.Type != lexer.TokenIdentifier {
			return ptaherr.At(p.current.Start, fmt.Errorf("expected option name in WITH clause, got %s", p.current.Type))
		}
		start := p.current.Start
		optionName, err := p.parseQualifiedIdentifier("option name in WITH clause")
		if err != nil {
			return err
		}
		if strings.HasPrefix(strings.ToLower(optionName), "toast.") {
			return ptaherr.At(start, fmt.Errorf("table option %s: the TOAST table has separate storage parameters that a schema file cannot represent", optionName))
		}
		p.skipWhitespace()
		optionValue := "true"
		if !endsRelationOption(&p.current) {
			if err := p.expect(lexer.TokenOperator, "="); err != nil {
				return fmt.Errorf("expected '=' after option name '%s': %w", optionName, err)
			}
			p.skipWhitespace()
			optionValue = sqlStringContent(p.collectRelationOptionPart(endsRelationOption))
			if optionValue == "" {
				return ptaherr.At(p.current.Start, fmt.Errorf("expected a value after '%s =' in WITH clause", optionName))
			}
		}
		table.SetOption(optionName, optionValue)

		p.skipWhitespace()

		// Check for comma (more options) or closing parenthesis
		if p.current.MatchOperatorValue(",") {
			p.advance()
			continue
		}

		if p.current.MatchOperatorValue(")") {
			break
		}

		return ptaherr.At(p.current.Start, fmt.Errorf("expected ',' or ')' in WITH clause"))
	}

	// Consume closing parenthesis
	if err := p.expect(lexer.TokenOperator, ")"); err != nil {
		return err
	}

	return nil
}
