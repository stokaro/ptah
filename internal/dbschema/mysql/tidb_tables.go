package mysql

import (
	"context"
	"fmt"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/mysqlname"
)

const (
	// unmodeledTiDBOptionsKind is the kind a report names the TiDB options of a
	// table by, before the name of the table.
	unmodeledTiDBOptionsKind = "TiDB options of table"
	// tidbComment opens a clause that only TiDB reads, as in
	// `/*T![auto_rand] AUTO_RANDOM(5) */`.
	tidbComment = "/*T!"
	// clusteredKey is the one such clause that says what MySQL does as well:
	// the table is stored in the order of its primary key.
	clusteredKey = "CLUSTERED"
)

// tidbTable is what the SHOW CREATE TABLE of TiDB says beside what
// information_schema reports.
type tidbTable struct {
	checks []catalog.Constraint
	// options are the clauses only TiDB reads, such as AUTO_RANDOM(5).
	options []string
}

// readTiDBTables completes schema with what TiDB states in the definition of a
// table alone.
//
// TiDB leaves a CHECK out of TABLE_CONSTRAINTS. Its CHECK_CONSTRAINTS view
// names no table, two tables may hold a CHECK of one name, and the view that
// names the table exists from TiDB 8 on. So the constraints come from the
// definitions. There is none where tidb_enable_check_constraint was off when a
// table was created, since the server then drops the clause.
//
// AUTO_RANDOM, TTL, a placement policy and the other options of TiDB appear in
// no view and are not modeled, and neither is a sequence. Each is reported, so
// that a description does not read as covering them. On another server the
// method reads nothing.
func (r *Reader) readTiDBTables(ctx context.Context, account sessionAccount, definitions tableDefinitions, schema *catalog.Database) error {
	if !account.tidb {
		return nil
	}
	tables, err := r.tableDDL(ctx, definitions, schema.Tables)
	if err != nil {
		return fmt.Errorf("failed to read table definitions: %w", err)
	}
	for _, table := range tables {
		read := parseTiDBTable(definitions.ddl[table.Name])
		for _, check := range read.checks {
			check.TableName = table.Name
			schema.Constraints = append(schema.Constraints, check)
		}
		if len(read.options) > 0 {
			schema.UnmodeledObjects = append(schema.UnmodeledObjects, catalog.UnmodeledObject{
				Kind: unmodeledTiDBOptionsKind, Name: table.Name, Table: table.Name,
				Reason: "Ptah does not model them, so nothing compares or plans " + strings.Join(read.options, ", "),
			})
		}
	}
	sequences, err := r.tidbSequences(ctx, definitions.database)
	if err != nil {
		return fmt.Errorf("failed to list sequences: %w", err)
	}
	for _, name := range sequences {
		schema.UnmodeledObjects = append(schema.UnmodeledObjects, catalog.UnmodeledObject{
			Kind: "sequence", Name: name, Reason: "Ptah does not model a sequence of TiDB, so nothing compares or plans this one",
		})
	}
	return nil
}

func (r *Reader) tidbSequences(ctx context.Context, database string) ([]string, error) {
	rows, err := r.db.QueryContext(ctx,
		`SELECT TABLE_NAME FROM information_schema.TABLES WHERE `+mysqlname.SameDatabase("TABLE_SCHEMA", "?")+
			` AND TABLE_TYPE = 'SEQUENCE' ORDER BY TABLE_NAME`, mysqlname.BindList(database, 1)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		names = append(names, name)
	}
	return names, rows.Err()
}

// parseTiDBTable reads the CHECK constraints and TiDB's own clauses out of a
// SHOW CREATE TABLE answer.
func parseTiDBTable(definition string) tidbTable {
	var tokens []lexer.Token
	var read tidbTable
	scanner := lexer.NewLexerWithOptions(definition, dialectlexer.Options(platform.MySQL))
	for token := scanner.NextToken(); token.Type != lexer.TokenEOF; token = scanner.NextToken() {
		if clause, found := strings.CutPrefix(token.Value, tidbComment); found && token.Type != lexer.TokenString {
			if option := tidbOption(clause); option != clusteredKey {
				read.options = append(read.options, option)
			}
			continue
		}
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			tokens = append(tokens, token)
		}
	}
	for at := 0; at+3 < len(tokens); at++ {
		if !tokens[at].MatchIdentifierValue("CONSTRAINT") || !tokens[at+2].MatchIdentifierValue("CHECK") || !tokens[at+3].MatchOperatorValue("(") {
			continue
		}
		end := closingParenthesis(tokens, at+3)
		clause := strings.TrimSpace(definition[tokens[at+3].End:tokens[end].Start])
		read.checks = append(read.checks, catalog.Constraint{
			Name: unquotedIdent(tokens[at+1].Value), Type: checkConstraintType, CheckClause: &clause,
			NotEnforced: end+1 < len(tokens) && strings.Contains(tokens[end+1].Value, "NOT ENFORCED"),
		})
		at = end
	}
	return read
}

// tidbOption is the clause of a TiDB comment without the name of the feature
// that stands before it in brackets and the end of the comment.
func tidbOption(clause string) string {
	if strings.HasPrefix(clause, "[") {
		_, clause, _ = strings.Cut(clause, "]")
	}
	return strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(clause), "*/"))
}

// closingParenthesis is the index of the token that closes the parenthesis at
// open, or of the last token where none does.
func closingParenthesis(tokens []lexer.Token, open int) int {
	depth := 0
	for at, token := range tokens[open:] {
		switch {
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")"):
			depth--
		}
		if depth == 0 {
			return open + at
		}
	}
	return len(tokens) - 1
}

// unquotedIdent is the name SHOW CREATE TABLE quotes as quoted.
func unquotedIdent(quoted string) string {
	return strings.ReplaceAll(strings.Trim(quoted, "`"), "``", "`")
}
