package parser

import (
	"errors"
	"fmt"
	"strings"

	"ptah.run/core/ptaherr"
	"ptah.run/internal/lexer"
)

func (p *Parser) handleMultiWordType(typeName string) (string, error) {
	// Handle multi-word types like DOUBLE PRECISION, CHARACTER VARYING, etc.
	p.skipWhitespace()
	if p.current.Type != lexer.TokenIdentifier {
		return typeName, nil
	}

	firstWord := strings.ToUpper(typeName)
	secondWord := strings.ToUpper(p.current.Value)

	// Check for known multi-word type combinations
	switch firstWord {
	case "DOUBLE":
		if secondWord == "PRECISION" {
			typeName += " " + p.current.Value
			p.advance()
		}
	case "CHARACTER", "CHAR", "NCHAR", "BINARY", "BIT":
		if secondWord == "VARYING" {
			typeName += " " + p.current.Value
			p.advance()
		}
	case "NATIONAL":
		typeName = p.appendNationalType(typeName)
	case "TIME", "TIMESTAMP":
		if secondWord != "WITH" && secondWord != "WITHOUT" {
			break
		}
		typeName = p.appendTimeZoneQualifier(typeName)
	case "INTERVAL":
		return p.appendIntervalFields(typeName)
	}

	return typeName, nil
}

// appendNationalType consumes the words behind NATIONAL: `national character
// varying(20)`, `national char(5)` and `national text`, which SQL Server reads
// as nvarchar(20), nchar(5) and ntext. The MySQL family also accepts NATIONAL VARCHAR.
func (p *Parser) appendNationalType(typeName string) string {
	switch strings.ToUpper(p.current.Value) {
	case "CHARACTER", "CHAR":
		typeName += " " + p.current.Value
		p.advance()
		p.skipWhitespace()
		if p.current.Type == lexer.TokenIdentifier && p.current.MatchIdentifierValue("VARYING") {
			typeName += " " + p.current.Value
			p.advance()
		}
	case "TEXT", "VARCHAR":
		typeName += " " + p.current.Value
		p.advance()
	}
	return typeName
}

// intervalFields are the words an interval type names its fields with.
var intervalFields = map[string]bool{"YEAR": true, "MONTH": true, "DAY": true, "HOUR": true, "MINUTE": true, "SECOND": true}

// appendIntervalFields consumes the fields behind INTERVAL: `interval year to month`,
// `interval day to second(3)`, which is how pg_dump writes a column that keeps them, and
// Oracle's `INTERVAL DAY(2) TO SECOND(6)`. The fields are part of the type: a column of
// `interval year to month` clears days and time of day from every value written to it.
func (p *Parser) appendIntervalFields(typeName string) (string, error) {
	if !intervalFields[strings.ToUpper(p.current.Value)] {
		return typeName, nil
	}
	typeName += " " + p.current.Value
	p.advance()
	typeName, err := p.collectTypeParameters(typeName)
	if err != nil {
		return "", err
	}
	p.skipWhitespace()
	if !p.current.MatchIdentifierValue("TO") {
		return typeName, nil
	}
	typeName += " " + p.current.Value
	p.advance()
	p.skipWhitespace()
	if !intervalFields[strings.ToUpper(p.current.Value)] {
		return typeName, nil
	}
	typeName += " " + p.current.Value
	p.advance()
	return p.collectTypeParameters(typeName)
}

// handleTimeZoneBehindPrecision reads the zone qualifier where a precision puts it,
// behind the parentheses: `timestamp(3) with time zone`, which is how pg_dump writes
// every such column, and Oracle's `timestamp(3) with local time zone`.
func (p *Parser) handleTimeZoneBehindPrecision(typeName string) string {
	base, _, hasPrecision := strings.Cut(typeName, "(")
	if name := strings.ToUpper(base); !hasPrecision || (name != "TIME" && name != "TIMESTAMP") {
		return typeName
	}
	p.skipWhitespace()
	if !p.current.MatchIdentifierValue("WITH") && !p.current.MatchIdentifierValue("WITHOUT") {
		return typeName
	}
	return p.appendTimeZoneQualifier(typeName)
}

// appendTimeZoneQualifier consumes `WITH TIME ZONE` or `WITHOUT TIME ZONE` onto
// a TIME or TIMESTAMP. Oracle's TIMESTAMP also takes `WITH LOCAL TIME ZONE`.
//
// The words go on the END, which is where SQL puts them. This prepended them:
// `timestamp with time zone` parsed to `with timestamp time zone`, which is not
// a type any server accepts -- so the SQL `ptah schema inspect` renders for one
// of PostgreSQL's most common column types could not be applied back
// (`ERROR: syntax error at or near "with"`).
//
// TIME and TIMESTAMP share this rather than carrying a copy each. They had a
// copy each, both wrong the same way, which is how a fix reaches one of them.
func (p *Parser) appendTimeZoneQualifier(typeName string) string {
	base, _, _ := strings.Cut(typeName, "(")
	withLocal := p.current.MatchIdentifierValue("WITH") &&
		p.target.grammar.Columns.TimestampLocalTimeZone && strings.EqualFold(base, "TIMESTAMP")
	typeName += " " + p.current.Value
	p.advance()
	p.skipWhitespace()
	if withLocal && p.current.MatchIdentifierValue("LOCAL") {
		typeName += " " + p.current.Value
		p.advance()
		p.skipWhitespace()
	}

	if !p.current.MatchIdentifierValue("TIME") {
		return typeName
	}
	typeName += " " + p.current.Value
	p.advance()
	p.skipWhitespace()

	if !p.current.MatchIdentifierValue("ZONE") {
		return typeName
	}
	typeName += " " + p.current.Value
	p.advance()
	return typeName
}

func (p *Parser) handleMySQLLikeTypeModifiers(typeName string) string {
	p.skipWhitespace()
	for p.current.Type == lexer.TokenIdentifier {
		modifier := strings.ToUpper(p.current.Value)
		switch modifier {
		case "UNSIGNED", "SIGNED", "ZEROFILL":
			typeName += " " + p.current.Value
			p.advance()
			p.skipWhitespace()
		default:
			// Not a type modifier, stop processing
			return typeName
		}
	}
	return typeName
}

func (p *Parser) appendArrayDimensions(typeName string) (string, error) {
	p.skipWhitespace()
	if p.target.grammar.Columns.ArrayTypeKeyword && p.current.MatchIdentifierValue("ARRAY") {
		p.advance()
		p.skipWhitespace()
		if !p.current.MatchOperatorValue("[") {
			return typeName + "[]", nil
		}
	}
	for p.current.MatchOperatorValue("[") {
		p.advance()
		p.skipWhitespace()
		var size string
		if isBareNumberToken(p.current) {
			size = p.current.Value
			p.advance()
			p.skipWhitespace()
		}
		if !p.current.MatchOperatorValue("]") {
			return "", ptaherr.At(p.current.Start, errors.New("expected an array dimension of the form [] or [size]"))
		}
		typeName += "[" + size + "]"
		p.advance()
		p.skipWhitespace()
	}
	return typeName, nil
}

// parseColumnType parses a column data type (e.g., INTEGER, VARCHAR(255), DECIMAL(10,2), DOUBLE PRECISION).
func (p *Parser) parseColumnType() (string, error) {
	if p.current.Type != lexer.TokenIdentifier && !isDoubleQuotedIdentifierToken(p.current) {
		return "", ptaherr.At(p.current.Start, fmt.Errorf("expected column type, got %s", p.current.Type))
	}

	// A type may be schema-qualified and quoted, `app.mood` or
	// `"app"."Mood"`, which is how pg_dump writes every type outside the
	// search path. Read as one word, the name stopped at the dot and the
	// column list failed on what was left.
	typeName, err := p.parseQualifiedIdentifier("column type")
	if err != nil {
		return "", err
	}

	// Handle multi-word types like DOUBLE PRECISION, CHARACTER VARYING, etc.
	if typeName, err = p.handleMultiWordType(typeName); err != nil {
		return "", err
	}

	// Check for type parameters (e.g., VARCHAR(255), NUMERIC(10,2))
	if typeName, err = p.collectTypeParameters(typeName); err != nil {
		return "", err
	}

	typeName = p.handleTimeZoneBehindPrecision(typeName)

	// Check for MySQL/MariaDB type modifiers (UNSIGNED, ZEROFILL, etc.)
	typeName = p.handleMySQLLikeTypeModifiers(typeName)

	return p.appendArrayDimensions(typeName)
}

// collectTypeParameters appends a parenthesized type modifier list, such as
// the (255) of VARCHAR(255) or the (5,2) of NUMERIC(5,2), when one follows.
func (p *Parser) collectTypeParameters(typeName string) (string, error) {
	p.skipWhitespace()
	if !p.current.MatchOperatorValue("(") {
		return typeName, nil
	}
	open := p.current.Start
	p.advance()
	tokens, err := p.readGroup(open, "type parameter list")
	if err != nil {
		return "", err
	}

	typeName += "("
	for _, token := range tokens {
		// The catalog of a server that stores a type of its own holds no
		// comment, and a line comment would comment out what a rewrite of the
		// type puts behind it. An engine that stores the text as written, as
		// SQLite does, keeps the comment and reads the affinity from it.
		if token.Type == lexer.TokenComment && !p.target.typesAsWritten {
			typeName += " "
		} else {
			typeName += token.Value
		}
	}
	return typeName + ")", nil
}

// parsePostgresCasts reads every `::type` suffix that follows a value, such as
// the `::uuid[]` of `'{}'::uuid[]`, and returns them as written.
//
// The type after `::` is a whole type, not one word: it may be schema-qualified
// (`::app.mood[]`), take a modifier list (`::numeric(5,2)[]`), span words
// (`::timestamp with time zone`) and end in array brackets. Reading only the
// first word left `[]` behind, and the column list then failed on it. A `::`
// followed by something that is not a type is refused rather than dropped.
func (p *Parser) parsePostgresCasts() (string, error) {
	var casts strings.Builder
	for {
		p.skipWhitespace()
		if !p.current.MatchOperatorValue(":") {
			return casts.String(), nil
		}
		start := p.current.Start
		p.advance()
		if !p.current.MatchOperatorValue(":") {
			return "", ptaherr.At(start, fmt.Errorf("expected '::' for a type cast"))
		}
		p.advance()
		typeName, err := p.parseCastType()
		if err != nil {
			return "", err
		}
		casts.WriteString("::" + typeName)
	}
}

// parseCastType reads the type a `::` cast names.
func (p *Parser) parseCastType() (string, error) {
	p.skipWhitespace()
	typeName, err := p.parseQualifiedIdentifier("type after '::'")
	if err != nil {
		return "", err
	}
	// A multi-word name is a built-in type, which is never schema-qualified or
	// quoted, so only a bare word can start one.
	if isBareWord(typeName) {
		if typeName, err = p.handleMultiWordType(typeName); err != nil {
			return "", err
		}
	}
	if typeName, err = p.collectTypeParameters(typeName); err != nil {
		return "", err
	}
	return p.appendArrayDimensions(typeName)
}
