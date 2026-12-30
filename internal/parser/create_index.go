package parser

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/lexer"
	"ptah.run/internal/mssqlindex"
	"ptah.run/internal/nullsdistinct"
	"ptah.run/internal/tableref"
)

// parseCreateUniqueIndexStatement reads the INDEX keyword the dispatch left,
// then the index itself.
func (p *Parser) parseCreateUniqueIndexStatement() (ast.Node, error) {
	p.advance()
	p.skipWhitespace()
	p.skipNonclustered()
	clustered := p.skipClustered()
	if word := strings.ToUpper(p.current.Value); p.current.Type == lexer.TokenIdentifier && word != "INDEX" {
		return nil, p.refuseHead(p.current.Start, "CREATE UNIQUE", word, "unsupported CREATE UNIQUE target: %s")
	}
	if err := p.expect(lexer.TokenIdentifier, "INDEX"); err != nil {
		return nil, err
	}
	if clustered {
		index, err := p.parseCreateIndexAfterKeyword(clusteredIndexType)
		if err != nil {
			return nil, err
		}
		index.SetUnique()
		return index, nil
	}
	return p.parseCreateUniqueIndex()
}

// clusteredIndexType is the index type T-SQL's CLUSTERED reads as: the index
// that orders the rows of its table or view, which the SQL Server renderer
// writes back as CLUSTERED.
const clusteredIndexType = "CLUSTERED"

// skipClustered steps over T-SQL's CLUSTERED before INDEX, where the target's
// grammar has it ([descriptor.IndexGrammar.Clustered]) or no target is known,
// and reports whether it did.
func (p *Parser) skipClustered() bool {
	if !p.current.MatchIdentifierValue("CLUSTERED") || p.target.known && !p.target.grammar.Indexes.Clustered {
		return false
	}
	p.advance()
	p.skipWhitespace()
	return true
}

// skipNonclustered steps over T-SQL's word for the kind of index a plain CREATE INDEX
// makes, so the index it stands before is read as that index.
func (p *Parser) skipNonclustered() {
	if p.current.MatchIdentifierValue("NONCLUSTERED") && (!p.target.known || p.target.grammar.Indexes.Nonclustered) {
		p.advance()
		p.skipWhitespace()
	}
}

// createTargetList names the CREATE targets the grammar recognizes.
const createTargetList = "TABLE, VIEW, MATERIALIZED VIEW, FUNCTION, PROCEDURE, PROC, " +
	"TRIGGER, INDEX, TYPE, DOMAIN, SCHEMA, DATABASE, EXTENSION, SEQUENCE, ROLE"

// readIndexOnly reads PostgreSQL's ONLY after CREATE INDEX ... ON, which creates
// a partitioned table's index without the copies its partitions would get;
// pg_dump attaches each copy after it. A table named only is read as the table.
func (p *Parser) readIndexOnly() bool {
	if !p.current.MatchIdentifierValue("ONLY") {
		return false
	}
	if next := p.peekSignificantToken(); next.Type != lexer.TokenIdentifier || next.MatchIdentifierValue("USING") {
		return false
	}
	p.advance()
	p.skipWhitespace()
	return true
}

// parseCreateIndex parses CREATE INDEX statements.
func (p *Parser) parseCreateIndex() (*ast.IndexNode, error) {
	if err := p.expect(lexer.TokenIdentifier, "INDEX"); err != nil {
		return nil, err
	}

	return p.parseCreateIndexAfterKeyword(regularIndexType)
}

// regularIndexType is the zero value for IndexNode.Type: a plain CREATE INDEX
// without a MySQL-family FULLTEXT or SPATIAL prefix.
const regularIndexType = ""

// indexExpressionsOnPath reads each key expression of an index, in place, and
// its condition along the search path; see [Parser.expressionOnPath].
func (p *Parser) indexExpressionsOnPath(columns []string, condition string) (string, error) {
	for i := range columns {
		column, err := p.expressionOnPath(columns[i])
		if err != nil {
			return "", ptaherr.At(p.current.Start, err)
		}
		columns[i] = column
	}
	condition, err := p.expressionOnPath(condition)
	if err != nil {
		return "", ptaherr.At(p.current.Start, err)
	}
	return condition, nil
}

func (p *Parser) clusteredColumnstore(indexType string) bool {
	return indexType == mssqlindex.Columnstore && p.target.grammar.Routines.Body == descriptor.RoutineTransactSQL
}

func (p *Parser) parseCreateIndexAfterKeyword(indexType string) (*ast.IndexNode, error) {
	p.skipWhitespace()
	concurrently := false
	if p.current.MatchIdentifierValue("CONCURRENTLY") {
		concurrently = true
		p.advance()
		p.skipWhitespace()
	}
	ifNotExists, err := p.readIndexIfNotExists()
	if err != nil {
		return nil, err
	}
	nameParts, err := p.parseCreateIndexName()
	if err != nil {
		return nil, err
	}

	p.skipWhitespace()

	if err := p.expect(lexer.TokenIdentifier, "ON"); err != nil {
		return nil, fmt.Errorf("expected ON after index name: %w", err)
	}

	p.skipWhitespace()

	only := p.readIndexOnly()

	// Get table name
	tableName, err := p.parseFoundName("table name", pathRelation)
	if err != nil {
		return nil, err
	}
	indexName, tableName, err := p.indexSchema(nameParts, tableName)
	if err != nil {
		return nil, err
	}
	p.declareIndex(tableName, indexName)
	p.skipWhitespace()
	if p.clusteredColumnstore(indexType) {
		index := ast.NewIndex(indexName, tableName)
		index.Type = indexType
		index.IfNotExists = ifNotExists
		p.definitions++
		return index, nil
	}

	p.skipWhitespace()
	if p.current.MatchIdentifierValue("USING") {
		p.advance()
		p.skipWhitespace()
		usingType, err := p.expectIdentifier()
		if err != nil {
			return nil, fmt.Errorf("expected index method after USING: %w", err)
		}
		indexType = usingType
		p.skipWhitespace()
	}

	columns, parts, err := p.parseIndexKeys()
	if err != nil {
		return nil, err
	}
	// The MySQL family's options after the parts: a USING clause, a COMMENT
	// and the visibility, which `CREATE INDEX` takes as a table element does.
	p.keyOptions, p.indexAccessMethod = keyOptions{createIndex: true}, ""
	p.definitions++
	if err := p.readKeyOptions(indexElement, indexName, createIndexPrefix(indexType)); err != nil {
		return nil, err
	}
	indexType = cmp.Or(p.indexAccessMethod, indexType)
	if err := p.onlineIndexOptions(); err != nil {
		return nil, err
	}
	p.skipWhitespace()
	includeColumns, err := p.parseCreateIndexIncludeColumns()
	if err != nil {
		return nil, err
	}
	p.skipWhitespace()
	nullsDistinct, err := p.parseNullsDistinctClause()
	if err != nil {
		return nil, err
	}
	p.skipWhitespace()
	storageParams, err := p.parseCreateIndexStorageParams()
	if err != nil {
		return nil, err
	}
	p.skipWhitespace()
	condition, err := p.parseCreateIndexCondition()
	if err != nil {
		return nil, err
	}
	if p.target.grammar.Indexes.TrailingVisibility {
		if _, err := p.cockroachVisibilityAt(); err != nil {
			return nil, err
		}
	}

	if condition, err = p.indexExpressionsOnPath(columns, condition); err != nil {
		return nil, err
	}
	index := ast.NewIndex(indexName, tableName, columns...)
	index.Parts = parts
	index.Type = indexType
	index.IncludeColumns = includeColumns
	index.NullsDistinct = nullsDistinct
	index.StorageParams = storageParams
	index.Condition = condition
	index.Concurrently = concurrently
	index.IfNotExists = ifNotExists
	index.Only = only
	index.Comment = p.keyOptions.comment
	index.Invisible = p.keyOptions.invisible
	p.keyOptions.hold(&index.Facets, "index "+index.Name)
	return index, nil
}

func (p *Parser) readIndexIfNotExists() (bool, error) {
	if !p.current.MatchIdentifierValue("IF") {
		return false, nil
	}

	p.advance()
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "NOT"); err != nil {
		return false, fmt.Errorf("expected NOT after index IF: %w", err)
	}
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "EXISTS"); err != nil {
		return false, fmt.Errorf("expected EXISTS after index IF NOT: %w", err)
	}
	p.skipWhitespace()
	return true, nil
}

// indexSchema is the name of an index whose name was written as nameParts,
// and the table it is on, written as table, once the schema on the name is
// read. An index has no schema of its own in the schema model: it is in its
// table's.
//
// Where the dialect's index name may carry a schema
// ([descriptor.IndexGrammar.NameSchema]), the schema is the table's: a table
// named without one is read in it, so `CREATE INDEX temp.i ON t` is an index
// on temp.t, which the schema read refuses as temporary. A schema the
// dialect's rule for table names takes for its default
// ([identifier.Semantics.TableIdentityKey]) leaves the table as written:
// SQLite 3.54 creates `CREATE INDEX "Main".i ON t` on main.t. A table that
// names a schema too is refused, as SQLite 3.54 refuses `CREATE INDEX main.i
// ON main.t` with a syntax error. Elsewhere a schema on an index's name is
// refused, as PostgreSQL 18.7 and MySQL 26.10 refuse it with a syntax error.
// A parser with no dialect keeps the name as written.
func (p *Parser) indexSchema(nameParts []string, table string) (name, onTable string, err error) {
	written := strings.Join(nameParts, ".")
	if len(nameParts) == 1 || p.dialect == "" {
		return written, table, nil
	}
	if !p.target.grammar.Indexes.NameSchema || len(nameParts) > 2 {
		return "", "", fmt.Errorf("index name %s names a schema, and an index here is in its table's schema; "+
			"write the index's name alone and qualify its table", written)
	}
	key := identifier.ForDialect(p.dialect).TableIdentityKey
	ref, ok := tableref.Parse(table)
	switch {
	case ok && ref.Qualified:
		return "", "", fmt.Errorf("index %s names a schema, and so does its table %s; "+
			"the index is in its table's schema, so name the schema once, on the index", written, table)
	case ok && key(unquotedNamePart(nameParts[0])) != key(p.target.defaultSchema):
		table = nameParts[0] + "." + table
	}
	return nameParts[1], table, nil
}

// createIndexPrefix is the FULLTEXT or SPATIAL prefix of a CREATE INDEX, which
// takes no access method, and empty for any other kind.
func createIndexPrefix(indexType string) string {
	switch strings.ToUpper(indexType) {
	case "FULLTEXT", "SPATIAL":
		return strings.ToUpper(indexType)
	default:
		return ""
	}
}

func (p *Parser) parseCreateIndexCondition() (string, error) {
	if !p.current.MatchIdentifierValue("WHERE") {
		return "", nil
	}
	p.advance()
	p.skipWhitespace()
	start := p.current.Start
	var tokens []lexer.Token
	var groups openGroups
	for !p.atStatementEnd() {
		groups.see(p.current)
		if p.current.Type != lexer.TokenWhitespace && p.current.Type != lexer.TokenComment {
			tokens = append(tokens, p.current)
		}
		p.advance()
	}
	if err := groups.unclosed("WHERE condition"); err != nil {
		return "", err
	}
	kept := len(tokens)
	if p.target.grammar.Indexes.TrailingVisibility {
		var err error
		if kept, err = p.splitCockroachConditionVisibility(tokens); err != nil {
			return "", err
		}
	}
	if kept == 0 {
		return "", nil
	}
	return strings.TrimSpace(p.input[start:tokens[kept-1].End]), nil
}

func (p *Parser) parseCreateIndexIncludeColumns() ([]string, error) {
	storing := p.current.MatchIdentifierValue("STORING") && (!p.target.known || p.target.grammar.Indexes.Storing)
	if !storing && !p.current.MatchIdentifierValue("INCLUDE") {
		return nil, nil
	}
	p.advance()
	p.skipWhitespace()
	if err := p.expect(lexer.TokenOperator, "("); err != nil {
		return nil, fmt.Errorf("expected '(' after index INCLUDE: %w", err)
	}
	p.skipWhitespace()
	var columns []string
	for {
		column, err := p.expectIdentifier()
		if err != nil {
			return nil, fmt.Errorf("expected index INCLUDE column name: %w", err)
		}
		columns = append(columns, column)
		p.skipWhitespace()
		if p.current.MatchOperatorValue(",") {
			p.advance()
			p.skipWhitespace()
			continue
		}
		if p.current.MatchOperatorValue(")") {
			break
		}
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected ',' or ')' in index INCLUDE list"))
	}
	return columns, p.expect(lexer.TokenOperator, ")")
}

func (p *Parser) parseNullsDistinctClause() (*bool, error) {
	if !p.current.MatchIdentifierValue("NULLS") {
		return nil, nil
	}
	p.advance()
	p.skipWhitespace()
	nullsDistinct := true
	if p.current.MatchIdentifierValue("NOT") {
		nullsDistinct = false
		p.advance()
		p.skipWhitespace()
	}
	if err := p.expect(lexer.TokenIdentifier, "DISTINCT"); err != nil {
		return nil, fmt.Errorf("expected DISTINCT after NULLS clause: %w", err)
	}
	// Refused after the clause is fully recognized rather than on the NULLS
	// keyword alone: MySQL and MariaDB both accept NULLS as an index name, so
	// `CONSTRAINT uq UNIQUE NULLS (a)` is a table they create. Firing here
	// leaves that spelling to whatever the name grammar makes of it.
	if p.target.grammar.Keys.RefusesNullsDistinct {
		return nil, nullsdistinct.Refuse(p.dialect, nullsdistinct.Clause(nullsDistinct))
	}
	return &nullsDistinct, nil
}

func (p *Parser) parseCreateIndexStorageParams() (map[string]string, error) {
	if !p.current.MatchIdentifierValue("WITH") {
		return nil, nil
	}
	p.advance()
	p.skipWhitespace()
	if err := p.expect(lexer.TokenOperator, "("); err != nil {
		return nil, fmt.Errorf("expected '(' after index WITH: %w", err)
	}
	p.skipWhitespace()

	params := make(map[string]string)
	for {
		key, err := p.expectIdentifier()
		if err != nil {
			return nil, fmt.Errorf("expected index storage parameter name: %w", err)
		}
		p.skipWhitespace()
		value := "true"
		if !endsRelationOption(&p.current) {
			if err := p.expect(lexer.TokenOperator, "="); err != nil {
				return nil, fmt.Errorf("expected '=' after index storage parameter %q: %w", key, err)
			}
			p.skipWhitespace()
			value, err = p.parseCreateIndexStorageParamValue()
			if err != nil {
				return nil, err
			}
		}
		params[key] = value
		p.skipWhitespace()

		if p.current.MatchOperatorValue(",") {
			p.advance()
			p.skipWhitespace()
			continue
		}
		if p.current.MatchOperatorValue(")") {
			break
		}
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected ',' or ')' in index WITH parameter list"))
	}
	if err := p.expect(lexer.TokenOperator, ")"); err != nil {
		return nil, err
	}
	return params, nil
}

func (p *Parser) parseCreateIndexStorageParamValue() (string, error) {
	if p.current.Type == lexer.TokenEOF || p.current.MatchOperatorValue(",") || p.current.MatchOperatorValue(")") {
		return "", ptaherr.At(p.current.Start, fmt.Errorf("expected index storage parameter value"))
	}
	value := p.current.Value
	p.advance()
	if unquoted, err := strconv.Unquote(value); err == nil {
		return unquoted, nil
	}
	if len(value) >= 2 && strings.HasPrefix(value, "'") && strings.HasSuffix(value, "'") {
		value = strings.TrimSuffix(strings.TrimPrefix(value, "'"), "'")
		return strings.ReplaceAll(value, "''", "'"), nil
	}
	return value, nil
}

// parseIndexKeys uses the same key-part grammar for standalone and table
// indexes where the engine gives both forms the same index options.
func (p *Parser) parseIndexKeys() ([]string, []ast.IndexPart, error) {
	if p.target.grammar.Keys.Options {
		key := &ast.ConstraintNode{}
		if err := p.parseTableColumnList(key, p.parseStandaloneIndexColumn); err != nil {
			return nil, nil, err
		}
		return key.Columns, indexPartsFromConstraintColumns(key.ColumnParts), nil
	}
	columns, err := p.parseCreateIndexColumns()
	return columns, nil, err
}

// parseStandaloneIndexColumn retains standalone COLLATE key text while
// reading supported key parts in the same list with the table grammar.
func (p *Parser) parseStandaloneIndexColumn(position int) (ast.ConstraintColumn, error) {
	start := p.current.Start
	column, err := p.parseConstraintColumn(position)
	if err != nil || !p.current.MatchIdentifierValue("COLLATE") {
		return column, err
	}
	if _, _, err := p.captureTokens(p.endsBareCheck, "collated index key"); err != nil {
		return ast.ConstraintColumn{}, err
	}
	return ast.ConstraintColumn{Expr: strings.TrimSpace(p.input[start:p.current.Start])}, nil
}

func (p *Parser) parseCreateIndexColumns() ([]string, error) {
	p.skipWhitespace()
	open := p.current.Start
	if err := p.expect(lexer.TokenOperator, "("); err != nil {
		return nil, fmt.Errorf("expected '(' for index columns: %w", err)
	}

	var columns []string
	var column strings.Builder
	parenDepth := 0
	lastWasSpace := false

columnList:
	for !p.endsGroups() {
		if p.current.Type == lexer.TokenOperator {
			switch p.current.Value {
			case "(":
				parenDepth++
			case ")":
				if parenDepth == 0 {
					break columnList
				}
				parenDepth--
			case ",":
				if parenDepth == 0 {
					columnText := strings.TrimSpace(column.String())
					if columnText == "" {
						return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected column or expression before ',' in index column list"))
					}
					columns = append(columns, columnText)
					column.Reset()
					lastWasSpace = false
					p.advance()
					p.skipWhitespace()
					continue
				}
			}
		}

		appendTokenValue(&column, p.current, &lastWasSpace)
		p.advance()
	}

	if p.endsGroups() {
		return nil, unterminatedGroup(open, "index column list")
	}

	columns = append(columns, strings.TrimSpace(column.String()))
	if slices.Contains(columns, "") {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected column or expression in index column list"))
	}

	if err := p.expect(lexer.TokenOperator, ")"); err != nil {
		return nil, err
	}
	return columns, nil
}

// parseCreateUniqueIndex parses CREATE UNIQUE INDEX statements.
// Note: The INDEX token has already been consumed by parseCreateStatement
func (p *Parser) parseCreateUniqueIndex() (*ast.IndexNode, error) {
	index, err := p.parseCreateIndexAfterKeyword(regularIndexType)
	if err != nil {
		return nil, err
	}
	index.SetUnique()
	return index, nil
}

func (p *Parser) parseCreateIndexName() ([]string, error) {
	if p.current.MatchIdentifierValue("ON") {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("%w: write an index name before ON in CREATE INDEX", ptaherr.ErrUnsupportedFeature))
	}
	return p.parseIdentifierParts("index name")
}
