package parser

import (
	"fmt"
	"regexp"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlserverexec"
	"ptah.run/internal/tableref"
)

// parseGuardedCreateSchema reads the statement Ptah writes for a schema on SQL
// Server, which has no CREATE SCHEMA IF NOT EXISTS and takes CREATE SCHEMA only as
// the first statement of a batch:
//
//	IF SCHEMA_ID('app') IS NULL
//	    EXEC('CREATE SCHEMA [app]');
//
// A description of a database writes it, so a schema file reads back what the
// description says, the guarded comment that may follow it included; see
// [Parser.parseNotExistsGuard]. Any other IF is not schema DDL, and stays
// refused.
func (p *Parser) parseGuardedCreateSchema() (ast.Node, error) {
	unsupported := ptaherr.At(p.current.Start, fmt.Errorf("unsupported SQL statement: IF"))
	if err := p.expectWords("IF"); err != nil {
		return nil, unsupported
	}
	p.skipWhitespace()
	if p.target.labels && p.current.MatchIdentifierValue("OBJECT_ID") {
		return p.guardedTable(unsupported)
	}
	if p.current.MatchIdentifierValue("NOT") {
		return p.parseNotExistsGuard(unsupported)
	}
	if err := p.expectWords("SCHEMA_ID"); err != nil {
		return nil, unsupported
	}
	name, ok := p.parenthesizedString()
	if !ok {
		return nil, unsupported
	}
	if err := p.expectWords("IS", "NULL", "EXEC"); err != nil {
		return nil, unsupported
	}
	created, ok := p.parenthesizedString()
	if !ok || !strings.EqualFold(strings.TrimSuffix(created, ";"), "CREATE SCHEMA ["+strings.ReplaceAll(name, "]", "]]")+"]") {
		return nil, unsupported
	}
	return &ast.CreateSchemaNode{Name: name, IfNotExists: true}, nil
}

// parenthesizedString consumes `('text')` or `(N'text')` and answers the text.
func (p *Parser) parenthesizedString() (string, bool) {
	if err := p.expect(lexer.TokenOperator, "("); err != nil {
		return "", false
	}
	p.skipWhitespace()
	if p.current.MatchIdentifierValue("N") {
		p.advance()
	}
	if p.current.Type != lexer.TokenString || !strings.HasPrefix(p.current.Value, "'") {
		return "", false
	}
	text := strings.ReplaceAll(strings.Trim(p.current.Value, "'"), "''", "'")
	p.advance()
	if err := p.expect(lexer.TokenOperator, ")"); err != nil {
		return "", false
	}
	return text, true
}

// parseNotExistsGuard reads the two statements a description guards with IF
// NOT EXISTS. One is the comment of a schema it may find holding one:
//
//	IF NOT EXISTS (SELECT 1 FROM sys.extended_properties WHERE class = 3 AND
//	    major_id = SCHEMA_ID('app') AND minor_id = 0 AND name = N'MS_Description')
//	    EXEC sp_addextendedproperty @name = N'MS_Description', ...;
//
// The other is an index, which SQL Server cannot create with IF NOT EXISTS;
// see [Parser.parseGuardedIndex].
//
// Any other condition stays refused, because the statement would then depend
// on something the model does not hold.
func (p *Parser) parseNotExistsGuard(unsupported error) (ast.Node, error) {
	if err := p.expectWords("NOT", "EXISTS"); err != nil {
		return nil, unsupported
	}
	if err := p.expect(lexer.TokenOperator, "("); err != nil {
		return nil, unsupported
	}
	start := p.current.Start
	for depth := 1; depth > 0; p.advance() {
		switch {
		case p.isAtEnd():
			return nil, unsupported
		case p.current.MatchOperatorValue("("):
			depth++
		case p.current.MatchOperatorValue(")"):
			depth--
		}
	}
	raw := p.rawStatementFragment(start, p.previous.Start)
	p.skipWhitespace()
	if p.current.MatchIdentifierValue("CREATE") {
		return p.parseGuardedIndex(raw, unsupported)
	}
	condition := strings.Join(strings.Fields(raw), " ")
	schema, comment, ok := p.schemaCommentCall()
	if !ok || condition != schemaCommentAbsent(schema, "N") && condition != schemaCommentAbsent(schema, "") {
		return nil, unsupported
	}
	return schemaCommentNode(schema, comment)
}

// parseCommentCall reads the statement that sets a comment on SQL Server, on a
// schema, a table or a column. Any other EXEC runs something the model does not
// hold, and stays refused.
func (p *Parser) parseCommentCall() (ast.Node, error) {
	unsupported := ptaherr.At(p.current.Start, fmt.Errorf("unsupported SQL statement: %s", strings.ToUpper(p.current.Value)))
	if next := p.peekSignificantToken(); next.MatchIdentifierValue("sp_executesql") {
		return p.parseResolvedSchemaComment(unsupported)
	}
	arguments, ok := p.extendedPropertyCall()
	if !ok {
		return nil, unsupported
	}
	if arguments["level1type"] != "" {
		return tableCommentNode(arguments, unsupported)
	}
	schema, comment, ok := schemaCommentOf(arguments)
	if !ok {
		return nil, unsupported
	}
	return schemaCommentNode(schema, comment)
}

// parseResolvedSchemaComment reads the batch the SQL Server renderer writes for
// the comment on a table written without a schema
// ([sqlserverexec.ResolvedTableComment]). The batch reads the schema from the
// table the name resolves to when it runs, so the comment belongs to the
// table as the statements beside it write it, without a schema. Any other
// batch runs something the model does not hold, and stays refused.
func (p *Parser) parseResolvedSchemaComment(unsupported error) (ast.Node, error) {
	if err := p.expectWords("EXEC", "sp_executesql"); err != nil {
		return nil, unsupported
	}
	p.skipWhitespace()
	if !p.current.MatchIdentifierValue("N") {
		return nil, unsupported
	}
	literalStart := p.current.End
	p.advance()
	if p.current.Start != literalStart || !strings.HasPrefix(p.current.Value, "'") {
		return nil, unsupported
	}
	batch, err := p.stringConstant("the batch sp_executesql runs")
	if err != nil {
		return nil, unsupported
	}
	p.skipWhitespace()
	if p.current.MatchOperatorValue(",") {
		return nil, unsupported
	}
	call, ok := sqlserverexec.ReadResolvedSchemaBatch(batch)
	if !ok {
		return nil, unsupported
	}
	comment, ok := sqlserverexec.ReadResolvedTableComment(call)
	if !ok || comment.Replace || comment.Value == "" {
		return nil, unsupported
	}
	target := "TABLE " + bracketed(comment.Table)
	if comment.Column != "" {
		target = "COLUMN " + bracketed(comment.Table) + "." + bracketed(comment.Column)
	}
	return constraintCommentNode(target, comment.Value, quotedStringConstant(comment.Value))
}

// tableCommentNode is the COMMENT ON the call means for a table or one of its
// columns, which the model reads the way it reads the PostgreSQL family's. A
// property on anything else, or under another name, stays refused.
func tableCommentNode(arguments map[string]string, unsupported error) (ast.Node, error) {
	want, kind := 6, "TABLE"
	target := bracketed(arguments["level0name"]) + "." + bracketed(arguments["level1name"])
	if arguments["level2type"] != "" {
		want, kind = 8, "COLUMN"
		target += "." + bracketed(arguments["level2name"])
	}
	switch {
	case len(arguments) != want, arguments["name"] != "MS_Description", arguments["value"] == "",
		arguments["level0type"] != "SCHEMA", arguments["level1type"] != "TABLE",
		kind == "COLUMN" && arguments["level2type"] != "COLUMN":
		return nil, unsupported
	}
	return constraintCommentNode(kind+" "+target, arguments["value"], quotedStringConstant(arguments["value"]))
}

// schemaCommentCall consumes `EXEC sp_addextendedproperty` addressing a schema's
// MS_Description property, and answers the schema and the comment.
func (p *Parser) schemaCommentCall() (schema, comment string, ok bool) {
	arguments, ok := p.extendedPropertyCall()
	if !ok {
		return "", "", false
	}
	return schemaCommentOf(arguments)
}

// schemaCommentOf answers the schema and the comment of a call addressing a schema's
// MS_Description property.
func schemaCommentOf(arguments map[string]string) (schema, comment string, ok bool) {
	if len(arguments) != 4 || arguments["name"] != "MS_Description" || arguments["level0type"] != "SCHEMA" {
		return "", "", false
	}
	return arguments["level0name"], arguments["value"], arguments["level0name"] != "" && arguments["value"] != ""
}

// extendedPropertyCall consumes `EXEC sp_addextendedproperty` and answers its
// arguments by lowercase name.
func (p *Parser) extendedPropertyCall() (map[string]string, bool) {
	if !p.current.MatchIdentifierValue("EXEC") && !p.current.MatchIdentifierValue("EXECUTE") {
		return nil, false
	}
	p.advance()
	p.skipWhitespace()
	if p.current.MatchIdentifierValue("sys") {
		p.advance()
		p.skipWhitespace()
		if err := p.expect(lexer.TokenOperator, "."); err != nil {
			return nil, false
		}
		p.skipWhitespace()
	}
	if err := p.expectWords("sp_addextendedproperty"); err != nil {
		return nil, false
	}
	arguments := make(map[string]string, 8)
	for {
		p.skipWhitespace()
		if err := p.expect(lexer.TokenOperator, "@"); err != nil {
			return nil, false
		}
		name := strings.ToLower(p.current.Value)
		p.advance()
		if err := p.expect(lexer.TokenOperator, "="); err != nil {
			return nil, false
		}
		p.skipWhitespace()
		if p.current.MatchIdentifierValue("N") {
			p.advance()
		}
		value, err := p.stringConstant("the extended property's value")
		if err != nil {
			return nil, false
		}
		arguments[name] = value
		p.skipWhitespace()
		if !p.current.MatchOperatorValue(",") {
			return arguments, true
		}
		p.advance()
	}
}

// bracketed quotes an identifier the way T-SQL does.
func bracketed(name string) string {
	return "[" + strings.ReplaceAll(name, "]", "]]") + "]"
}

// schemaCommentAbsent is the condition a description guards a schema's comment
// with.
func schemaCommentAbsent(schema, prefix string) string {
	return "SELECT 1 FROM sys.extended_properties WHERE class = 3 AND major_id = SCHEMA_ID(" + prefix + "'" +
		strings.ReplaceAll(schema, "'", "''") + "') AND minor_id = 0 AND name = N'MS_Description'"
}

// schemaCommentNode is the COMMENT ON SCHEMA the statement means, which the model
// reads the way it reads the PostgreSQL family's.
func schemaCommentNode(schema, comment string) (ast.Node, error) {
	return constraintCommentNode("SCHEMA "+bracketed(schema), comment, quotedStringConstant(comment))
}

// indexAbsent is the condition a description guards an index with, as the
// SQL Server renderer writes it: the index's name and its table's name as
// string constants, either one optionally with the N prefix.
var indexAbsent = regexp.MustCompile(`(?is)^SELECT\s+1\s+FROM\s+sys\s*\.\s*indexes\s+WHERE\s+name\s*=\s*N?'((?:[^']|'')*)'` +
	`\s+AND\s+object_id\s*=\s*OBJECT_ID\s*\(\s*N?'((?:[^']|'')*)'\s*\)$`)

// parseGuardedIndex reads what a description writes for an index:
//
//	IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'child_note' AND object_id = OBJECT_ID('app.child'))
//	CREATE INDEX [child_note] ON [app].[child] ([note]);
//
// SQL Server has no CREATE INDEX IF NOT EXISTS, and keeps an index name
// unique per table, so the renderer writes the index of a guarded declaration
// this way, and `schema inspect --format sql` writes every index so. Measured on
// SQL Server 2025, the statement creates the index, and run again it creates
// nothing and answers no error. It reads as the index with IF NOT EXISTS.
//
// The guard has to ask about the index the statement creates: its name, and
// its table written with the same parts. A condition about any other index or
// table stays refused, because the index would then depend on something the
// model does not hold. So does the statement on a dialect whose scripts are not
// T-SQL (the descriptor's Scripts.Bodies), where IF opens no statement.
func (p *Parser) parseGuardedIndex(condition string, unsupported error) (ast.Node, error) {
	match := indexAbsent.FindStringSubmatch(condition)
	if match == nil || !p.target.labels {
		return nil, unsupported
	}
	statement, err := p.parseCreateStatement()
	if err != nil {
		return nil, err
	}
	index, ok := statement.(*ast.IndexNode)
	if !ok || unquotedNamePart(index.Name) != unescapedStringConstant(match[1]) ||
		!sameTableReference(index.Table, unescapedStringConstant(match[2])) {
		return nil, unsupported
	}
	index.IfNotExists = true
	return index, nil
}

// unescapedStringConstant is the text of a single-quoted constant's body.
func unescapedStringConstant(body string) string {
	return strings.ReplaceAll(body, "''", "'")
}

// sameTableReference reports whether two table names are written with the
// same parts, quoted or not: [app].[child] and app.child are, and child and
// dbo.child are not.
func sameTableReference(a, b string) bool {
	left, ok := tableref.Parse(a)
	if !ok {
		return false
	}
	right, ok := tableref.Parse(b)
	return ok && left == right
}

// guardedTable accepts only the user table test for the table being created.
func (p *Parser) guardedTable(unsupported error) (ast.Node, error) {
	p.advance()
	p.skipWhitespace()
	if !p.current.MatchOperatorValue("(") {
		return nil, unsupported
	}
	p.advance()
	name, ok := p.guardString()
	if !ok || !p.current.MatchOperatorValue(",") {
		return nil, unsupported
	}
	p.advance()
	kind, ok := p.guardString()
	if !ok || kind != "U" || !p.current.MatchOperatorValue(")") {
		return nil, unsupported
	}
	p.advance()
	p.skipWhitespace()
	if p.expectWords("IS", "NULL") != nil {
		return nil, unsupported
	}
	p.skipWhitespace()
	if !p.current.MatchIdentifierValue("CREATE") {
		return nil, unsupported
	}
	statement, err := p.parseCreateStatement()
	if err != nil {
		return nil, err
	}
	table, ok := statement.(*ast.CreateTableNode)
	if !ok || !sameTableReference(table.Name, name) {
		return nil, unsupported
	}
	table.IfNotExists = true
	return table, nil
}

func (p *Parser) guardString() (string, bool) {
	p.skipWhitespace()
	if p.current.MatchIdentifierValue("N") {
		p.advance()
	}
	token := p.current
	if token.Type != lexer.TokenString || len(token.Value) < 2 || !strings.HasPrefix(token.Value, "'") {
		return "", false
	}
	p.advance()
	p.skipWhitespace()
	return strings.ReplaceAll(token.Value[1:len(token.Value)-1], "''", "'"), true
}

// tryDDL reads a transaction of DDL followed by a handler that rolls
// back and rethrows. A handler with a separate effect is not a guard.
func (p *Parser) tryDDL() (ast.Node, error) {
	unsupported := ptaherr.At(p.current.Start, fmt.Errorf("expected a DDL transaction with rollback and THROW in BEGIN CATCH"))
	if p.expectWords("BEGIN", "TRY", "BEGIN") != nil || !p.transactionWord() {
		return nil, unsupported
	}
	p.endGuardClause()
	body := &ast.StatementList{}
	for p.current.MatchIdentifierValue("CREATE") || p.current.MatchIdentifierValue("DROP") || p.current.MatchIdentifierValue("ALTER") {
		if err := p.checkTimeout(); err != nil {
			return nil, err
		}
		stmt, err := p.readStatement()
		if err != nil {
			return nil, err
		}
		if stmt == nil {
			return nil, unsupported
		}
		body.Statements = append(body.Statements, stmt)
		p.endGuardClause()
	}
	if len(body.Statements) == 0 || p.expectWords("COMMIT") != nil {
		return nil, unsupported
	}
	p.transactionWord()
	p.endGuardClause()
	if p.expectWords("END", "TRY", "BEGIN", "CATCH") != nil || !p.rollbackAndThrow() {
		return nil, unsupported
	}
	return body, nil
}
func (p *Parser) transactionWord() bool {
	p.skipWhitespace()
	if !p.current.MatchIdentifierValue("TRAN") && !p.current.MatchIdentifierValue("TRANSACTION") {
		return false
	}
	p.advance()
	return true
}

func (p *Parser) endGuardClause() {
	p.skipWhitespace()
	if p.current.Type == lexer.TokenSemicolon {
		p.advance()
		p.skipWhitespace()
	}
}

func (p *Parser) rollbackAndThrow() bool {
	p.skipWhitespace()
	block := false
	if p.current.MatchIdentifierValue("IF") {
		p.advance()
		var condition strings.Builder
		for !p.isAtEnd() && !p.current.MatchIdentifierValue("ROLLBACK") && !p.current.MatchIdentifierValue("BEGIN") {
			if p.current.Type != lexer.TokenWhitespace && p.current.Type != lexer.TokenComment {
				condition.WriteString(p.current.Value)
			}
			if condition.Len() > 24 {
				return false
			}
			p.advance()
		}
		if !strings.EqualFold(condition.String(), "@@TRANCOUNT>0") {
			return false
		}
		if p.current.MatchIdentifierValue("BEGIN") {
			block = true
			p.advance()
			p.skipWhitespace()
		}
	}
	if p.expectWords("ROLLBACK") != nil {
		return false
	}
	p.transactionWord()
	p.endGuardClause()
	if block {
		if p.expectWords("END") != nil {
			return false
		}
		p.endGuardClause()
	}
	if p.expectWords("THROW") != nil {
		return false
	}
	p.endGuardClause()
	return p.expectWords("END", "CATCH") == nil
}
