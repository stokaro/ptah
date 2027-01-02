package mysql

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/dialect/mysql/mysqlsecondary"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// hidesSecondaryClauses reports a server that takes a table's secondary engine
// and a NOT SECONDARY column and shows neither in information_schema: MySQL
// 8.0.16. Measured: 8.0.15 refuses the column attribute, and 8.0.17 reports both
// in CREATE_OPTIONS and EXTRA.
func hidesSecondaryClauses(account sessionAccount) bool {
	release, _, _ := strings.Cut(account.version, "-")
	return !account.mariaDB && release == "8.0.16"
}

// recordSecondaryClauses records the clauses of a secondary engine the catalog
// hides, and that the read describes them; see [claimSecondaryEngine].
func (r *Reader) recordSecondaryClauses(ctx context.Context, account sessionAccount, defs tableDefinitions, schema *catalog.Database) error {
	if hidesSecondaryClauses(account) {
		if err := r.readSecondaryClauses(ctx, defs, schema); err != nil {
			return err
		}
	}
	return claimSecondaryEngine(account, schema)
}

// readSecondaryClauses records the secondary engine of each table and the
// columns kept out of it from SHOW CREATE TABLE, on a server whose catalog hides
// them. Without it a planned MODIFY COLUMN leaves NOT SECONDARY out, and the
// server then puts the column back in the secondary engine.
func (r *Reader) readSecondaryClauses(ctx context.Context, defs tableDefinitions, schema *catalog.Database) error {
	kept, err := r.tableDDL(ctx, defs, schema.Tables)
	if err != nil {
		return err
	}
	for _, read := range kept {
		engine, excluded, err := secondaryClauses(defs.ddl[read.Name])
		if err != nil {
			return fmt.Errorf("table %q: %w", read.Name, err)
		}
		table := &schema.Tables[tableNamed(schema.Tables, read.Name)]
		if engine != "" {
			if table.Facets, err = mysqlsecondary.WithObservedEngine(table.Facets, engine); err != nil {
				return fmt.Errorf("table %q: %w", read.Name, err)
			}
		}
		for i := range table.Columns {
			column := &table.Columns[i]
			if !excluded[column.Name] {
				continue
			}
			if column.Facets, err = mysqlsecondary.WithObservedExclusion(column.Facets); err != nil {
				return fmt.Errorf("column %q of table %q: %w", column.Name, read.Name, err)
			}
		}
	}
	return nil
}

// secondaryClauses reads the secondary engine of the table SHOW CREATE TABLE
// printed as ddl, "" for none, and the names of its NOT SECONDARY columns.
func secondaryClauses(ddl string) (engine string, excluded map[string]bool, err error) {
	options := dialectlexer.Options(platform.MySQL)
	options.DoubleQuotedNames = true
	scan := lexer.NewLexerWithOptions(ddl, options)
	var tokens []lexer.Token
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			tokens = append(tokens, token)
		}
	}
	excluded = make(map[string]bool)
	depth, start := 0, 0
	for i, token := range tokens {
		switch {
		case token.MatchOperatorValue("("):
			if depth++; depth == 1 {
				start = i + 1
			}
			continue
		case token.MatchOperatorValue(")"):
			depth--
		case !token.MatchOperatorValue(","):
			continue
		}
		if depth > 1 || depth == 1 && token.MatchOperatorValue(")") {
			continue
		}
		if element := tokens[start:i]; holdsWords(element, "NOT", "SECONDARY") {
			excluded[unquotedName(element[0].Value)] = true
		}
		if depth == 0 {
			return secondaryEngineIn(tokens[i+1:]), excluded, nil
		}
		start = i + 1
	}
	return "", nil, errors.New("SHOW CREATE TABLE has no complete table body")
}

// holdsWords reports whether the two words stand side by side in element outside
// its parentheses.
func holdsWords(element []lexer.Token, first, second string) bool {
	depth := 0
	for i, token := range element {
		switch {
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")"):
			depth--
		case depth == 0 && i+1 < len(element) && token.MatchIdentifierValue(first) && element[i+1].MatchIdentifierValue(second):
			return true
		}
	}
	return false
}

// secondaryEngineIn is the engine a table's options name.
func secondaryEngineIn(options []lexer.Token) string {
	for i, token := range options {
		if token.MatchIdentifierValue("SECONDARY_ENGINE") && i+2 < len(options) && options[i+1].MatchOperatorValue("=") {
			return unquotedName(options[i+2].Value)
		}
	}
	return ""
}

func unquotedName(name string) string {
	if len(name) < 2 || name[0] != '`' && name[0] != '"' || name[len(name)-1] != name[0] {
		return name
	}
	quote := name[:1]
	return strings.ReplaceAll(name[1:len(name)-1], quote+quote, quote)
}
