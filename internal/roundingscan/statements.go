package roundingscan

import (
	"fmt"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/parser"
	"ptah.run/internal/roundingrules"
	"ptah.run/internal/storedtype"
	"ptah.run/internal/tableref"
	"ptah.run/internal/typechange"
)

// CheckStatements refuses a rounding record unless an ALTER TABLE in statements
// changes its column to its declared type. Every ALTER of that column must agree,
// so a matching statement cannot hide another conversion. Names and types come
// from the dialect's parser; a mention in a default, comment or another operation
// establishes no conversion. Type keywords ignore case and whitespace, while
// quoted type arguments keep their bytes. A statement that may name the change
// but cannot be parsed is refused. An empty statement list is refused too.
//
// A statement's domain is read as the base type a CREATE DOMAIN earlier in
// statements declares ([StatementType]). A type that is none of the dialect's
// own and that no such statement declares is a domain the database holds,
// which a record names by its base type: no file says which that is, so the
// record is not held to it here, and the apply reads the statement against the
// catalog instead.
//
// On an engine the process registry does not describe, as an executable
// provider's engine is not, this build reads no statement of the plan
// ([StatementType]), so the record is not held to a statement there; an empty
// declared type is still refused.
func CheckStatements(dialect string, statements []string, change Change) error {
	target, err := StatementType(dialect, statements, change, typechange.Domains{})
	if err != nil {
		return err
	}
	if rules := roundingRules(dialect); !typechange.OwnType(rules.BuiltIns, target) {
		return nil
	}
	if typeTokens(dialect, target) != typeTokens(dialect, change.DeclaredType) {
		return fmt.Errorf("%s declared type %q differs from the statement's type %q; generate and review a new plan",
			column(change), change.DeclaredType, target)
	}
	return nil
}

// StatementType returns the type the ALTER TABLE statements apply to change's
// table and column, as [conversions] reads them in each statement the server
// runs from one ([statementsOf]). Multiple conversions must name the same type.
// Missing, conflicting or unparseable conversions return an error. Plan
// generation uses this spelling for its scan, since a comparison can resolve
// an alias such as INT to int8 while the rendered statement keeps INT. A
// domain is returned as its base type, the one a CREATE DOMAIN earlier in
// statements declares or else the one domains holds
// ([typechange.Domains.Resolve]).
//
// On an engine the process registry does not describe, as an executable
// provider's engine is not, it returns the type the comparison declares
// ([providerStatementType]): this build reads no statement grammar of such an
// engine.
func StatementType(dialect string, statements []string, change Change, domains typechange.Domains) (string, error) {
	if _, described := platform.Lookup(dialect); !described {
		return providerStatementType(change)
	}
	target := ""
	rules := roundingRules(dialect)
	for _, statement := range statements {
		if ref, base, created := createdDomain(dialect, statement); created {
			domains = domains.Declare(ref.Schema, ref.Name, storedtype.Read(dialect, rules, base))
			continue
		}
		if !Names(dialect, statement, change) {
			continue
		}
		changes, err := statementConversions(dialect, statement)
		if err != nil {
			return "", fmt.Errorf("cannot read the type applied to %s: %w", column(change), err)
		}
		for _, converted := range changes {
			name, ok := storedtype.TokenName(dialect, lexer.Token{Type: lexer.TokenIdentifier, Value: converted.Column})
			if !ok || name != change.Column || !sameTable(dialect, converted.Table, change.Table) {
				continue
			}
			if rules.CodePage != "" && !strings.EqualFold(change.Collation, converted.Collation) {
				return "", fmt.Errorf("%s declared collation %q differs from the statement's collation %q; generate and review a new plan",
					column(change), change.Collation, converted.Collation)
			}
			convertedType := domains.Resolve(rules.BuiltIns, converted.Type)
			if target != "" && typeTokens(dialect, convertedType) != typeTokens(dialect, target) {
				return "", fmt.Errorf("statements apply different types %q and %q to %s", target, convertedType, column(change))
			}
			target = convertedType
		}
	}
	if target == "" {
		return "", fmt.Errorf("no statement of the plan changes the type of column %q of table %q", change.Column, change.Table)
	}
	return target, nil
}

// providerStatementType is the type a plan converts change's column to on an
// engine the process registry does not describe. Its provider renders the
// conversion in a form of its own, an ALTER, a MODIFY or a rebuild of the
// table, and this build reads none of them, so the type is the one the
// comparison declares. Read through the statements instead, a form the generic
// parser does not know reports no conversion and refuses the plan, and a form
// it misreads holds the record to a type the statement does not apply.
func providerStatementType(change Change) (string, error) {
	if change.DeclaredType == "" {
		return "", fmt.Errorf("the comparison declares no type for column %q of table %q", change.Column, change.Table)
	}
	return change.DeclaredType, nil
}

// roundingRules are dialect's rounding rules: its descriptor's, the ones the
// provider of its engine declares, or none ([roundingrules.Of]).
func roundingRules(dialect string) descriptor.Rounding {
	rules, _ := roundingrules.Of(dialect)
	return rules
}

// sameTable compares parsed names without folding their case: a record names the
// catalog object, not another spelling that only some collations equate. A
// qualifier omitted on one side is resolved by the saved plan's target scope.
func sameTable(dialect, statement, recorded string) bool {
	left, leftOK := statementTable(dialect, statement)
	right, rightOK := tableref.Parse(recorded)
	return leftOK && rightOK && left.Name == right.Name &&
		(!left.Qualified || !right.Qualified || left.Schema == right.Schema)
}

// sameTableFolded is [sameTable] with names compared without regard to case,
// as a server that folds a name written without quotes may compare them, and
// with a three-part name read as its last two parts ([writtenTable]).
func sameTableFolded(dialect, statement, recorded string) bool {
	left, leftOK := writtenTable(dialect, statement)
	right, rightOK := tableref.Parse(recorded)
	return leftOK && rightOK && strings.EqualFold(left.Name, right.Name) &&
		(!left.Qualified || !right.Qualified || strings.EqualFold(left.Schema, right.Schema))
}

func statementTable(dialect, written string) (tableref.Ref, bool) {
	var parts []string
	lex := lexer.NewLexerWithOptions(written, dialectlexer.Options(dialect))
	for token := lex.NextToken(); token.Type != lexer.TokenEOF; token = lex.NextToken() {
		if name, ok := storedtype.TokenName(dialect, token); ok {
			parts = append(parts, name)
		}
	}
	switch len(parts) {
	case 1:
		return tableref.Ref{Name: parts[0]}, true
	case 2:
		return tableref.Ref{Schema: parts[0], Name: parts[1], Qualified: true}, true
	default:
		return tableref.Ref{}, false
	}
}

// typeTokens removes only formatting. In particular, it keeps precision, scale,
// signedness, zone qualifiers and the case of a quoted time-zone argument.
func typeTokens(dialect, typ string) string {
	var normalized strings.Builder
	lex := lexer.NewLexerWithOptions(typ, dialectlexer.Options(dialect))
	for token := lex.NextToken(); token.Type != lexer.TokenEOF; token = lex.NextToken() {
		if token.Type == lexer.TokenWhitespace || token.Type == lexer.TokenComment {
			continue
		}
		value := token.Value
		if token.Type == lexer.TokenIdentifier {
			value = strings.ToLower(value)
		}
		normalized.WriteString(value)
		normalized.WriteByte(0)
	}
	return normalized.String()
}

// statementConversions lists the conversions of each statement the server runs
// from statement ([statementsOf]), in order.
func statementConversions(dialect, statement string) ([]parser.ColumnTypeChange, error) {
	parts, err := statementsOf(dialect, statement)
	if err != nil {
		return nil, err
	}
	var all []parser.ColumnTypeChange
	for _, part := range parts {
		changes, err := conversions(dialect, part)
		if err != nil {
			return nil, err
		}
		all = append(all, changes...)
	}
	return all, nil
}
