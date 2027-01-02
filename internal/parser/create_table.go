package parser

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/lexer"
)

// parseCreateTable parses CREATE TABLE statements.
func (p *Parser) parseCreateTable() (*ast.CreateTableNode, error) {
	table, err := p.parseCreateTableHeader()
	if err != nil {
		return nil, err
	}

	done, err := p.parseCreateTableBeforeColumnList(table)
	if err != nil || done {
		return table, err
	}

	if err := p.expect(lexer.TokenOperator, "("); err != nil {
		return nil, fmt.Errorf("expected '(' after table name: %w", err)
	}

	if err := p.parseCreateTableElements(table); err != nil {
		return nil, err
	}

	if err := p.expect(lexer.TokenOperator, ")"); err != nil {
		return nil, err
	}

	if err := p.parseCreateTableSuffix(table); err != nil {
		return nil, err
	}

	return table, nil
}

func (p *Parser) parseCreateTableHeader() (*ast.CreateTableNode, error) {
	if err := p.expect(lexer.TokenIdentifier, "TABLE"); err != nil {
		return nil, err
	}

	p.skipWhitespace()

	ifNotExists, err := p.parseOptionalIfNotExists()
	if err != nil {
		return nil, err
	}
	p.skipWhitespace()

	// Get table name (could be schema.table)
	tableName, err := p.parseCreatedName("table name", pathRelation)
	if err != nil {
		return nil, err
	}

	table := ast.NewCreateTable(tableName)
	if ifNotExists {
		table.SetIfNotExists()
	}

	return table, nil
}

func (p *Parser) parseCreateTableBeforeColumnList(table *ast.CreateTableNode) (bool, error) {
	p.skipWhitespace()
	if p.atPartitionOf() {
		return true, p.parsePartitionOf(table)
	}
	if err := p.refuseLikeAsColumnName(); err != nil {
		return false, err
	}
	if done, err := p.parseTableSource(table); err != nil || done {
		return done, err
	}
	if p.current.MatchOperatorValue("(") || p.current.Type != lexer.TokenIdentifier {
		return false, nil
	}
	if err := p.parseTableOptions(table); err != nil {
		return false, err
	}
	p.skipWhitespace()
	if done, err := p.parseTableSource(table); err != nil || done {
		return done, err
	}
	if p.target.grammar.Statements.TableStructureCopy && p.endsStatement() {
		return false, p.refuseNoColumns(table)
	}
	return false, nil
}

// parseTableSource reads what gives a table its columns in place of a column
// list: another table, on a target that copies one, or a query. It reports
// false where neither follows.
func (p *Parser) parseTableSource(table *ast.CreateTableNode) (bool, error) {
	if p.target.grammar.Statements.TableStructureCopy {
		if done, err := p.parseTableStructureCopy(table); err != nil || done {
			return done, err
		}
	}
	if !p.atTableQuery() {
		return false, nil
	}
	err := p.parseCreateTableSelectBody(table)
	return err == nil, err
}

// atPartitionOf reports whether a table's name is followed by PARTITION OF, which
// takes the place of its column list.
func (p *Parser) atPartitionOf() bool {
	words := p.upcomingWords(2)
	return len(words) == 2 && strings.EqualFold(words[0], "PARTITION") && strings.EqualFold(words[1], "OF")
}

// parsePartitionOf hands PARTITION OF to the owner that reads it, and reads what
// follows the owner's span as any table's suffix. The grammar shared by every
// target has no such form, so a target without that owner refuses it by name
// rather than as a missing column list.
func (p *Parser) parsePartitionOf(table *ast.CreateTableNode) error {
	position := p.current.Start
	if !p.claimOwnerTableOption(table) {
		on := "without a target"
		if p.dialect != "" {
			on = "on " + p.dialect
		}
		return ptaherr.At(position, fmt.Errorf("CREATE TABLE %s PARTITION OF declares a PostgreSQL partition, which Ptah does not read %s", table.Name, on))
	}
	return p.parseCreateTableSuffix(table)
}

func (p *Parser) parseCreateTableElements(table *ast.CreateTableNode) error {
	p.columnChecks = nil
	p.tableNotNull = nil
	// Parse column definitions and constraints
	for {
		// Check for timeout to prevent infinite loops
		if err := p.checkTimeout(); err != nil {
			return err
		}

		p.skipWhitespace()

		// Check for closing parenthesis
		if p.current.Type == lexer.TokenOperator && p.current.Value == ")" {
			break
		}

		// Parse column or constraint
		if err := p.parseTableElement(table); err != nil {
			return err
		}

		p.skipWhitespace()

		// Check for comma or closing parenthesis
		if p.current.MatchOperatorValue(",") {
			p.advance()
			p.skipWhitespace()
			if p.current.MatchOperatorValue(")") && p.target.known && !p.target.grammar.TrailingTableComma {
				return ptaherr.At(p.current.Start, fmt.Errorf("unexpected ')' after a comma in CREATE TABLE: expected another column or constraint"))
			}
			continue
		}
		if p.current.MatchOperatorValue(")") {
			break
		}

		// An element ends at a comma or at the closing parenthesis. A word
		// here is a clause the element did not read, and starting a new
		// element with it turns `UNIQUE (a) DEFERRABLE` into a column named
		// deferrable with no type and drops the clause (stokaro/ptah#3818).
		if p.current.Type == lexer.TokenIdentifier {
			return ptaherr.At(p.current.Start, fmt.Errorf("unexpected %s after a table element: expected ',' or ')'",
				p.current.Value))
		}
		return ptaherr.At(p.current.Start, fmt.Errorf("expected ',' or ')' after table element"))
	}

	// Once, after the whole body. Not for correctness -- a per-element call
	// answers the same, because the last of them sees every column and an index
	// naming a column the body declares later (`KEYY k (b), b INT`) is caught by
	// that one. Measured: moving the call inside the loop changes no test.
	// It is one pass over the columns rather than one per element.
	if err := p.applyTableNotNull(table); err != nil {
		return err
	}
	if err := refuseTableElementTypo(table, p.target, p.current.Start); err != nil {
		return err
	}
	return refuseMySQLColumnCheckReferences(table, p.columnChecks, p.target)
}

// suffixGuards answers the comments and version guards from the cursor to the
// end of the statement, outside parentheses, and leaves the parser where it
// is. They are collected ahead of the table options rather than met among
// them, because each option's reader steps over the whitespace after its
// value, and a guard with it.
func (p *Parser) suffixGuards() []lexer.Token {
	// Only executable comments can contribute table options. A document
	// without a target still checks guards for ambiguous partition clauses.
	if !p.scanSuffixGuards {
		return nil
	}
	var guards []lexer.Token
	scan := *p.lexer
	depth := 0
	for token := p.current; token.Type != lexer.TokenEOF && token.Type != lexer.TokenSemicolon; token = scan.NextToken() {
		switch {
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")"):
			depth--
		case depth == 0 && (token.Type == lexer.TokenComment || token.Type == lexer.TokenUnknown):
			guards = append(guards, token)
		}
	}
	return guards
}

// readGuardedTableOption reads guard, a comment or version guard after a
// table's column list.
// mysqldump and SHOW CREATE TABLE write a table's partitioning in a guard
// after its options, `) ENGINE=InnoDB /*!50100 PARTITION BY RANGE (id) (...)
// */`, and the server runs it, so a guard whose body opens with an owner's
// table option is read as that option, at its own position in the document,
// as [Parser.readGuardedKeyOptions] reads a key's. Such a guard holds that
// option alone. A guard of a document that names no target is an ordinary
// comment here, so one that holds PARTITION BY is refused rather than lost.
// Any other comment or guard is left to be stepped over, as one is anywhere
// else.
func (p *Parser) readGuardedTableOption(table *ast.CreateTableNode, guard lexer.Token) error {
	start, end, ok := executableCommentBody(guard.Value)
	if !ok {
		return nil
	}
	outer, current, previous := p.lexer, p.current, p.previous
	p.lexer = outer.Range(guard.Start+start, guard.Start+end)
	p.advance()
	p.skipWhitespace()
	var err error
	switch {
	case p.dialect == "" && guard.Type == lexer.TokenComment && p.atPartitionBy():
		err = ptaherr.At(p.current.Start, fmt.Errorf("%w: table %s: PARTITION BY in a version guard of a SQL document that names "+
			"no target; name mysql or mariadb as the document's target so the partitioning is read", ptaherr.ErrUnsupportedFeature, table.Name))
	case guard.Type == lexer.TokenUnknown && p.claimOwnerTableOption(table):
		p.skipWhitespace()
		if !p.isAtEnd() {
			err = ptaherr.At(p.current.Start, fmt.Errorf("table %s: %s: a version guard holding a table option holds only that option",
				table.Name, p.current.Value))
		}
	}
	p.lexer, p.current, p.previous = outer, current, previous
	return err
}

// atPartitionBy reports whether the cursor sits on PARTITION BY.
func (p *Parser) atPartitionBy() bool {
	words := p.upcomingWords(2)
	return len(words) == 2 && strings.EqualFold(words[0], "PARTITION") && strings.EqualFold(words[1], "BY")
}

// parseCreateTableSuffix reads everything after the column list: table options
// and PARTITION BY, in whatever order they were written, followed by an
// optional AS SELECT body.
//
// The two are interleaved rather than read once each. PARTITION BY is not a
// table option -- it has its own parser, because PostgreSQL's form carries a
// strategy and a key -- yet a ClickHouse table writes it in the middle of the
// clause list: `ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY a`.
// Reading options once, then one PARTITION BY, left ORDER BY unparsed and the
// statement refused (stokaro/ptah#1571).
func (p *Parser) parseCreateTableSuffix(table *ast.CreateTableNode) error {
	if err := settleRowBoundaries(table); err != nil {
		return err
	}
	for _, guard := range p.suffixGuards() {
		if err := p.readGuardedTableOption(table, guard); err != nil {
			return err
		}
	}
	for {
		p.skipWhitespace()
		position := p.current.Start
		if p.target.grammar.Routines.Body == descriptor.RoutineTransactSQL {
			handled, err := p.readTableMode(table)
			if err != nil {
				return err
			}
			if handled {
				continue
			}
		}
		if p.claimOwnerTableOption(table) {
			continue
		}
		if p.atTableQuery() {
			break
		}
		if p.current.MatchIdentifierValue("PARTITION") {
			if err := p.parseTablePartitionExpression(table); err != nil {
				return err
			}
			continue
		}
		// Parse optional table options (ENGINE, WITH, TABLESPACE, etc.)
		if err := p.parseTableOptions(table); err != nil {
			return err
		}
		p.skipWhitespace()
		// Nothing was consumed, so nothing after this point is a clause and
		// looping again would not end.
		if p.current.Start == position {
			break
		}
	}
	p.skipWhitespace()
	if p.atTableQuery() {
		if err := p.parseCreateTableSelectBody(table); err != nil {
			return err
		}
	}
	return nil
}

// parseTablePartitionExpression reads an unclaimed expression clause. Selected
// owners claim their table syntax before this generic option path runs.
func (p *Parser) parseTablePartitionExpression(table *ast.CreateTableNode) error {
	if _, taken := table.Options["PARTITION_BY"]; taken {
		return ptaherr.At(p.current.Start, fmt.Errorf("duplicate PARTITION BY clause"))
	}
	if err := p.expect(lexer.TokenIdentifier, "PARTITION"); err != nil {
		return err
	}
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "BY"); err != nil {
		return err
	}
	p.skipWhitespace()
	return p.captureTableClause(table, "PARTITION_BY")
}

func (p *Parser) parseCreateTableSelectBody(table *ast.CreateTableNode) error {
	p.skipWhitespace()
	if p.target.grammar.Statements.TableStructureCopy {
		if name := p.copiedTable(); name != "" {
			return ptaherr.At(p.current.Start, fmt.Errorf("%w: CREATE TABLE %s states its columns, or the query or table it takes them from, before AS %s; "+
				"ClickHouse takes the structure of another table in place of a column list", ptaherr.ErrUnsupportedFeature, table.Name, name))
		}
	}
	start := p.current.Start
	// MySQL's IGNORE or REPLACE says what a duplicate row of the query does,
	// and stays part of the text kept.
	duplicates := p.current.MatchIdentifierValue("IGNORE") || p.current.MatchIdentifierValue("REPLACE")
	if duplicates {
		p.advance()
		p.skipWhitespace()
	}
	if p.current.MatchIdentifierValue("AS") {
		p.advance()
		p.skipWhitespace()
	}
	if !p.atQuery() {
		return ptaherr.At(p.current.Start, fmt.Errorf("expected SELECT in CREATE TABLE SELECT body, got %s", p.current.Type))
	}
	body := p.collectStatementBody()
	if duplicates {
		body = p.rawStatementFragment(start, p.previous.End)
	}
	table.SetSelectBody(body)
	return nil
}

// parseTableElement parses a column definition or table constraint.
func (p *Parser) parseTableElement(table *ast.CreateTableNode) error {
	p.skipWhitespace()
	if p.target.grammar.Routines.Body == descriptor.RoutineTransactSQL && p.current.MatchIdentifierValue("PERIOD") && p.nextTableWord("FOR") {
		return p.readSystemPeriod(table)
	}
	if p.claimOwnerTableElement(table) {
		return nil
	}

	// Check if this is a constraint (starts with CONSTRAINT, PRIMARY, UNIQUE, FOREIGN, CHECK, EXCLUDE, SPATIAL, INDEX, KEY)
	if p.current.Type == lexer.TokenIdentifier {
		keyword := strings.ToUpper(p.current.Value)
		switch keyword {
		case "INDEX":
			// ClickHouse's data-skipping index stands here too, and the
			// ClickHouse owner claims it before this point, from a document
			// that names ClickHouse (stokaro/ptah#1574).
			if !p.tableBodyReadsKeywordAsIndex(keyword) {
				break
			}
			start := p.current.Start
			constraint, index, err := p.parseTableConstraint()
			if err != nil {
				return p.describeIndexKeywordElement(keyword, start, err)
			}
			addTableConstraintOrIndex(table, constraint, index)
			return nil
		case "CONSTRAINT", "PRIMARY", "UNIQUE", "FOREIGN", "CHECK", "EXCLUDE", "NOT",
			"SPATIAL", "FULLTEXT", "KEY":
			if !p.tableBodyReadsKeywordAsIndex(keyword) {
				break
			}
			start := p.current.Start
			constraint, index, err := p.parseTableConstraint()
			if err != nil {
				return p.describeIndexKeywordElement(keyword, start, err)
			}
			addTableConstraintOrIndex(table, constraint, index)
			return nil
		}
	}

	// Otherwise, parse as column definition. The column adds itself to the
	// table before its constraints are read; see parseColumnDefinitionAfterName.
	start := p.current.Start
	column, err := p.parseColumnDefinition(table)
	if err == nil {
		if p.columnStarts == nil {
			p.columnStarts = make(map[*ast.ColumnNode]int)
		}
		p.columnStarts[column] = start
	}
	return err
}

// errConstraintColumnListMissing marks the one failure that means a table
// element opening with an index keyword never became an index: its column list
// did not open. It carries the wording the message always had, so the text a
// caller sees is unchanged and only the branching is new.
var errConstraintColumnListMissing = errors.New("expected '(' for constraint columns")

// errConstraintColumnNotAName marks a column list whose part is a bare number.
//
// The lexer has no number token -- `32` arrives as an identifier, the same
// class as `name` -- so a column list accepted anything. That is how
// `key varchar(32)` parsed on the engines that read KEY as an index: as an
// index named `varchar` over a column named `32`, with the column the author
// wrote gone from the model and nothing reported. MySQL and MariaDB answer the
// same DDL with `Error 1064`, so this refusal is the engine's own answer rather
// than a policy of Ptah's (stokaro/ptah#3329).
//
// A quoted part is untouched: the lexer keeps the quotes in the token, so
// “ `32` “ is not this, and neither is a prefix length, which is read after
// the name.
var errConstraintColumnNotAName = errors.New("a column list names columns")

// describeIndexKeywordElement says what a token class and a byte offset cannot:
// the element began with a word this dialect reads as a table-level index, so a
// document that meant it as a column name is refused at the type rather than at
// the name.
//
// The refusal itself is right where it fires. MySQL and MariaDB reserve KEY,
// SPATIAL, FULLTEXT and INDEX, so `key TEXT NOT NULL` is DDL those engines
// refuse too. What was missing is the reason: the reader was left with
// `expected Operator, got Identifier at position 45` (stokaro/ptah#3089).
func (p *Parser) describeIndexKeywordElement(keyword string, start int, err error) error {
	switch keyword {
	case "KEY", "SPATIAL", "FULLTEXT", "INDEX":
	default:
		return err
	}
	// Only the element that never opened a column list is a candidate for
	// having meant a column name. Every other failure here -- a WITH PARSER on
	// an ordinary index, an access method the dialect does not have -- comes
	// from a document that did declare an index, and saying otherwise would
	// describe the author's intent wrongly.
	if !errors.Is(err, errConstraintColumnListMissing) && !errors.Is(err, errConstraintColumnNotAName) {
		return err
	}
	return ptaherr.At(start, fmt.Errorf(
		"a table element opening with %s declares a table-level index on %s "+
			"rather than a column named after the word: %w",
		keyword, describeFunctionalKeyDialect(p.dialect), err))
}

// tableBodyReadsKeywordAsIndex reports whether a table element beginning with
// one of MySQL's index keywords declares an index rather than a column carrying
// the word as its name.
//
// The question only arises for KEY, SPATIAL, FULLTEXT and INDEX. CONSTRAINT,
// PRIMARY, UNIQUE, FOREIGN, CHECK and EXCLUDE are reserved wherever Ptah
// renders, so no column can be named after them and no dialect has to be asked.
//
// Each dialect answers from its own grammar, which its descriptor states as
// Keys.IndexKeywords. An engine with no table element opening with the word
// can only mean a column, and reading an index
// there fails in one of two ways. `key text` is refused at the type. Worse,
// `spatial nvarchar(32)` has the shape of `SPATIAL name (cols)`, so it parses
// without an error as an index named after the type over a column named `32`,
// and the column is gone (stokaro/ptah#3089, stokaro/ptah#3299).
//
// Measured on each engine with `CREATE TABLE t (id ..., <word> <type>)` and with
// an inline index element:
//
//   - MySQL 8 and MariaDB refuse all four words as column names and read
//     `KEY idx_ab (a, b)` as an index, so the family keeps every keyword.
//   - PostgreSQL accepts all four as columns and declares no index inside
//     CREATE TABLE. YugabyteDB takes PostgreSQL's grammar and is read as
//     PostgreSQL; it is the one engine here that was not measured.
//   - ClickHouse accepts key, spatial and fulltext as columns. Its INDEX is the
//     data-skipping index, which parseTableElement reads before asking this.
//   - SQLite and Oracle accept key, spatial and fulltext as columns and reserve
//     index (Oracle answers ORA-03050), so both keep that one.
//   - SQL Server accepts spatial and fulltext as columns and reserves key. It has
//     an inline `INDEX idx_b (b)`, and it reads `index nvarchar(32)` as an index
//     too, refusing it with error 16216. Both words keep the index reading.
//   - CockroachDB accepts key, spatial and fulltext as columns and refuses
//     `KEY idx_b (b)`. INDEX is both: `INDEX idx_b (b)` and `INDEX (b)` are
//     indexes and `index text` is a column, so the tokens after the keyword
//     decide (see indexKeywordOpensColumnList).
//
// A word the engine reserves keeps the index reading, because no document the
// engine accepts carries it as a column.
//
// A dialect no descriptor describes is an engine a provider serves: the host
// reads its documents with this grammar, and the provider states no word that
// opens an index inside CREATE TABLE, so each of the four names a column. Both
// such engines whose documents this grammar reads answer so, measured with the
// statements above: the Spanner emulator behind PGAdapter 0.56.2 and DuckDB
// 2.0.0 take all four as column names, and refuse `KEY idx_b (b)` at the type,
// with `Type <idx_b> does not exist` and `Expected a constant as type modifier`.
// Read as a column, that element names a column of the table in its type, which
// refuseTableElementTypo refuses. isAlterAddConstraintStart gives ALTER TABLE
// ADD the same answer, since such a dialect states no AlterTable.AddIndex
// either.
//
// A document read with no dialect keeps the index reading. There is no target
// to ask, and turning a MySQL document's KEY into a column would drop the index
// without a word.
func (p *Parser) tableBodyReadsKeywordAsIndex(keyword string) bool {
	switch keyword {
	case "KEY", "SPATIAL", "FULLTEXT", "INDEX":
	default:
		return true
	}
	keys := p.target.grammar.Keys
	switch {
	case p.dialect == "":
		return true
	case !slices.Contains(keys.IndexKeywords, keyword):
		return false
	case keys.IndexKeywordsNeedColumns:
		return p.indexKeywordOpensColumnList()
	default:
		return true
	}
}

// indexKeywordOpensColumnList reports whether the INDEX keyword at the current
// token is followed by an index's column list, either directly or after a
// name: `INDEX (b)` and `INDEX idx_b (b)` open one, and `index text` does not.
//
// It scans a copy of the lexer, so the parser stays on the keyword whichever
// way the element is then read. A type carrying parentheses opens the same way
// as a named index, and CockroachDB reads it as one too: `index varchar(32)` is
// refused at `32`.
func (p *Parser) indexKeywordOpensColumnList() bool {
	scan := *p.lexer
	next := func() lexer.Token {
		for {
			token := scan.NextToken()
			switch token.Type {
			case lexer.TokenWhitespace, lexer.TokenComment, lexer.TokenUnknown:
			default:
				return token
			}
		}
	}
	token := next()
	if token.MatchOperatorValue("(") {
		return true
	}
	if token.Type != lexer.TokenIdentifier && !isDoubleQuotedIdentifierToken(token) {
		return false
	}
	afterName := next()
	return afterName.MatchOperatorValue("(")
}
