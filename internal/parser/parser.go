// Package parser provides token-to-AST parsing logic.
package parser

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlext"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/chdictionary"
	"ptah.run/internal/chlambda"
	"ptah.run/internal/chtype"
	"ptah.run/internal/clientdelimiter"
	"ptah.run/internal/collatedkey"
	"ptah.run/internal/defaultlit"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/dumprestriction"
	"ptah.run/internal/lexer"
	"ptah.run/internal/mssqlindex"
	"ptah.run/internal/mysqlindex"
	"ptah.run/internal/mysqlname"
	"ptah.run/internal/nullsdistinct"
	"ptah.run/internal/pgcollation"
	"ptah.run/internal/precedence"
	routinebuiltin "ptah.run/internal/routineext/builtin"
	"ptah.run/internal/routineext/compound"
	"ptah.run/internal/sourcepos"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/sqlqualifier"
	"ptah.run/internal/tableref"
	"ptah.run/internal/viewcheck"
	"ptah.run/internal/viewcolumns"
)

// Parser converts SQL tokens into AST nodes.
//
// The parser takes a stream of tokens from the lexer and builds an Abstract Syntax Tree
// representation of SQL DDL statements. It supports CREATE TABLE, ALTER TABLE, CREATE INDEX,
// and other DDL operations.
type Parser struct {
	// foreignKeyIndexes are the indexes a MySQL `FOREIGN KEY name (columns)`
	// clause names: what this parse found about the AST it returns that no
	// common node carries, since it is how a MySQL-family server builds the
	// index rather than anything a renderer writes. See
	// [Parser.ForeignKeyIndex].
	foreignKeyIndexes map[*ast.IndexNode]bool
	// session is the sql_mode the document's SET statements leave the session
	// in, and savedModes the modes its user variables hold, by lower-case
	// name; see [Parser.carrySessionMode].
	session    sessionMode
	savedModes map[string]sessionMode
	// selectedInto are the tables a SELECT ... INTO creates; see
	// [Parser.SelectedInto].
	selectedInto []SelectInto
	// statementStarts is where the statement each top-level node came from
	// begins in the text; see [Parser.StatementStart].
	statementStarts map[ast.Node]int
	sourceDefiners  map[ast.Node]string
	// columnStarts records where a CREATE TABLE column declaration begins.
	columnStarts map[*ast.ColumnNode]int
	// columnTypeStarts is where the type of each column definition begins in
	// the text; see [Parser.ColumnTypeStart].
	columnTypeStarts map[*ast.ColumnNode]int
	// temporaryTriggers are the triggers a CREATE TEMP TRIGGER or CREATE
	// TEMPORARY TRIGGER created, with the word as written; see
	// [Parser.TemporaryTrigger].
	temporaryTriggers map[*ast.CreateTriggerNode]string
	// foreignKeyIndexName is the optional identifier the MySQL family allows
	// between FOREIGN KEY and the column list. It lives on the parser because
	// the keyword handler reads it, and the node it belongs to is not built
	// until the column list has been read too.
	foreignKeyIndexName string
	// localPeriod records that the foreign key being read wrote PERIOD before
	// its last referencing column, until the reference it pairs with is read.
	localPeriod bool
	// keyOptions are the COMMENT and visibility after the parts of the key
	// being read; see [Parser.readKeyOptions].
	keyOptions keyOptions
	// indexAccessMethod is the USING clause the element being read asked for,
	// and it lives here for the same reason.
	indexAccessMethod string
	// addingConstraint is set while ALTER TABLE ... ADD reads a constraint,
	// where `NOT VALID` leaves the rows already in the table unchecked; in a
	// CREATE TABLE there are none, and the clause changes nothing.
	addingConstraint bool
	// addedNotValid is set when the constraint ALTER TABLE ... ADD reads ends
	// in `NOT VALID`, and the ADD operation carries it onto the constraint.
	addedNotValid bool
	// addedNotNull is what ALTER TABLE ... ADD read for a NOT NULL, which is an
	// action on a column rather than a table element; see
	// [Parser.readAddedNotNull].
	addedNotNull *ast.AlterColumnOperation
	// tableNotNull holds table-level NOT NULL clauses until every column of
	// CREATE TABLE is known. A clause may precede its column.
	tableNotNull []tableNotNullClause
	// columnChecks are the CHECKs the table body being read wrote on its
	// columns, the ones read at table level included. MySQL's rule for them
	// needs every column of the table, so they are checked once the body is
	// read; see [refuseMySQLColumnCheckReferences].
	columnChecks     []columnCheck
	lexer            *lexer.Lexer
	scanSuffixGuards bool
	input            string
	// source is the text as written, and origins maps an offset in input back
	// to it, since input has its client delimiter directives rewritten.
	source  string
	origins clientdelimiter.Origins
	// script is the script's client delimiter directives as read: where a
	// statement a declared delimiter ends stops ([Parser.atDeclaredDelimiter]).
	script    clientdelimiter.Script
	current   lexer.Token
	previous  lexer.Token
	startTime time.Time
	timeout   time.Duration

	dialect      string
	capabilities capability.Capabilities
	// target is what the dialect's descriptor says about its DDL grammar;
	// see [grammarOf].
	target targetGrammar
	// nameFolding is how the target compares database and table names, as a
	// connection read it; see [WithNameFolding].
	nameFolding catalog.NameFolding

	// identityColumn and nullColumn are the last column read with an IDENTITY
	// property and the last read with an explicit NULL. SQL Server refuses the
	// two together in either order, and whichever comes second asks about the
	// first; see [Parser.handleIdentityProperty].
	identityColumn *ast.ColumnNode
	nullColumn     *ast.ColumnNode
	notNullColumn  *ast.ColumnNode

	// modifyColumn is set while the column definition of an ALTER TABLE ...
	// MODIFY is read. The MySQL family takes a narrower column grammar there
	// than in CREATE TABLE and ADD COLUMN, and the two rules that know it,
	// refuseModifyReferences and refuseMySQLColumnConstraint, read it here
	// because the column parser is shared by all three statements.
	modifyColumn bool
	// columnTypesOnly limits the result to explicit type conversions, without
	// interpreting omitted properties as a full column replacement. Only
	// ReadColumnTypeChanges sets it; it exposes no AST to schema readers.
	columnTypesOnly bool

	// midStatement reports that the statement before the cursor ended with no
	// semicolon, so the word at the cursor is not known to open a statement.
	midStatement bool
	// usedDatabase is the schema a name of one part is qualified with: the
	// database the last USE selected on a dialect whose USE selects one, or
	// the schema the last SET search_path selected; see [Parser.parseUse],
	// [Parser.parseSet] and [Parser.inUsedDatabase].
	usedDatabase string
	// searchPath reports that a SET search_path made the selection, which the
	// server follows for every name of one part, the table a REFERENCES
	// clause names included, and never for the new name ALTER TABLE ...
	// RENAME TO gives a table.
	searchPath bool
	// unfollowed refuses a name of one part after a selection the parser
	// cannot follow, naming the statement that made it; see
	// [Parser.inUsedDatabase].
	unfollowed error
	// pathObjects holds the relations, the enums and the routines the
	// document declared, each in its schema, which a name of one part after a
	// SET search_path may name; see [Parser.expressionOnPath] and
	// [Parser.foundOnPath].
	pathObjects map[pathObject]string
	// path is the search path of several schemas the last SET search_path
	// set, in order, and nil after any other selection; pathStatement is that
	// statement as written. See [Parser.createdOnPath] and
	// [Parser.foundOnPath].
	path          []pathElement
	pathStatement string
	// schemas holds the schemas the document shows to exist, by the name the
	// server stores: each it creates, and each it declares an object in.
	schemas map[string]bool
	// switchedDatabase is the database a USE selected before the document
	// declared anything, on a dialect whose USE switches the database the
	// schema is in; declaredObject reports that the document declared an
	// object, and switchedAway is the refusal of a later USE of another
	// database, which the next declaration meets. See
	// [Parser.parseSwitchingUse].
	switchedDatabase string
	declaredObject   bool
	switchedAway     error
	// oneDatabase is set by [WithOneDatabase]; see [Parser.databaseQualified].
	oneDatabase   bool
	routineOwners bool
	// singleBatch is set by [WithSingleBatch].
	singleBatch bool

	// owners are the owners whose syntax the parse reads; see [WithSQL].
	owners sqlext.Set
	// ownerClaims are the spans the owners' patterns claimed, read once the
	// document is parsed; see [Parser.ParseContext].
	ownerClaims []ownerClaim
	// cutSpan refuses the first owner span that a semicolon or a batch
	// separator ended inside a group, since an owner claims its span without a
	// way to return an error.
	cutSpan error
	// openSpan refuses an owner span that ended inside a group and whose owner
	// reads it first, after the document, in case the owner takes the text.
	openSpan error
	// droppedTables are shared table lifetime boundaries for the owners.
	droppedTables []sqlext.DroppedTable
	// declaredIndexes are the indexes owners' ALTER TABLE operations declare;
	// see [Parser.DeclaredIndex].
	declaredIndexes map[*ast.ExtensionAlterOperation]sqlext.Index
	// declaredObjects captures the child objects an owned ALTER operation adds.
	declaredObjects map[*ast.ExtensionAlterOperation]schemaext.Objects
	// declaredConstraints captures index constraints whose names the reader settles.
	declaredConstraints map[*ast.ExtensionAlterOperation]*ast.OwnedIndexConstraint
	// declared are the objects the documents read before this one declared;
	// see [WithDeclared].
	declared schemaext.Objects
	// ownerStatements are the notes of the owners' statements; see
	// [Parser.OwnerStatement].
	ownerStatements map[*ast.ExtensionStatement]*OwnerStatement
	// ownerTables are the tables owners' statements declare, each standing
	// where its statement stood once the owners have read the document.
	ownerTables map[*ast.ExtensionStatement]*ast.CreateTableNode
	// declinedStatements are the owners' statements their owners declined,
	// each read again by the shared grammar where it stood; see
	// [Parser.placeDeclinedStatements].
	declinedStatements map[*ast.ExtensionStatement]OwnerStatement
	// definitions counts the column definitions, keys and routine headers
	// read so far, which numbers the claims of owners' column, index and
	// routine options; see
	// [sqlext.Claim.Definition].
	definitions int
}

// NewParser creates a new parser with the given SQL input.
//
// The parser initializes with a lexer and advances to the first token.
//
// Example:
//
//	parser := NewParser("CREATE TABLE users (id INTEGER PRIMARY KEY);")
func NewParser(input string, opts ...Option) *Parser {
	p := &Parser{
		source:    input,
		startTime: time.Now(),
		timeout:   30 * time.Second, // 30 second timeout to prevent infinite loops
	}
	for _, opt := range opts {
		opt(p)
	}
	options := lexerOptions(p.dialect)
	p.scanSuffixGuards = p.dialect == "" || options.ExecutableComments != lexer.ExecutableCommentsNone
	p.script = readClientDelimiters(input, p.dialect)
	p.input, p.origins = p.script.Text, p.script.Origins
	p.input = unwrapDumpStatements(p.input, p.dialect)
	normalized := p.input
	p.target = grammarOf(p.dialect)
	p.lexer = lexer.NewLexerWithOptions(normalized, options)
	p.advance() // Load the first token
	return p
}

// lexerOptions is how this parser tokenizes for a dialect.
//
// A named dialect gets internal/dialectlexer's answer, which is the one place
// that says what a dialect's lexer does -- backslash escapes, standard
// strings, `--` comment rules, bracket identifiers, and MySQL's and MariaDB's
// executable comments. A two-field literal of this parser's own tokenizes a
// document read with `--dialect mysql` as though no dialect had been named at
// all (stokaro/ptah#2752).
//
// No dialect keeps the permissive tokenizer, and that is a decision rather than
// an oversight. A classifying read has no dialect by construction, and
// TestParser_ParseCreateTable_EscapedDefaultStrings puts MySQL's `'\”`,
// PostgreSQL's literal `'\'` and its `E'\\A\\'` in one document: the three
// escaping rules contradict each other, so any single dialect's answer refuses
// one of them. Permissive is the only setting that reads a document nobody has
// classified yet.
func lexerOptions(dialect string) lexer.Options {
	if dialect == "" {
		return lexer.Options{}
	}
	return dialectlexer.Options(dialect)
}

// readClientDelimiters honors the script's client delimiter directives as
// the statement splitter of `migrations up` and the lint scanner do
// ([dialectlexer.ClientDelimiters]): a dialect whose scripts carry none reads
// none, and the rest read the literals by the dialect's rules, so a line
// inside one is not taken for a directive. Reading them where the splitter
// does not would end a statement where the migrator sends it on.
func readClientDelimiters(input, dialect string) clientdelimiter.Script {
	return dialectlexer.ClientDelimiters(input, dialect, capability.Capabilities{})
}

// atDeclaredDelimiter reports whether the current token stands at or past the
// delimiter a script declared that ends the statement start stands in. Under
// `DELIMITER //` the statement ends there whatever a body the block tracker
// reads in it holds open, as the statement splitter of `migrations up` ends it
// ([clientdelimiter.Script.Statement]); the reader and the executor of one
// script agree on where each statement ends.
func (p *Parser) atDeclaredDelimiter(start int) bool {
	piece, ok := p.script.Statement(start)
	return ok && p.current.Start >= piece.End
}

// Parse parses the input SQL and returns a list of AST statements.
//
// This method parses multiple SQL statements separated by semicolons and returns
// them as a StatementList. Each statement is parsed according to its type
// (CREATE TABLE, ALTER TABLE, etc.).
//
// Returns an error if the SQL syntax is invalid or unsupported. The owners
// selected with [WithSQL] read their syntax in process, so Parse runs them
// without a deadline; [Parser.ParseContext] takes one.
func (p *Parser) Parse() (*ast.StatementList, error) {
	return p.ParseContext(context.Background())
}

// CheckGrammar reads the document's statements and returns the refusal of the
// first one the grammar does not take. It does not hand the spans the owners'
// patterns claim to the owners, which may need what other documents declare to
// read them, so a nil error does not promise that [Parser.ParseContext]
// succeeds. An error means that it does not. A parser reads its document once,
// with this method or that one.
func (p *Parser) CheckGrammar() error {
	_, err := p.parseStatements()
	return cmp.Or(err, p.openSpan)
}

// parseStatements reads the document's statements, recording the spans the
// owners' patterns claim.
//
// A dialect whose documents a lexer of its own reads is not written in the
// shared grammar, as YQL is not for YDB, and is refused: its owner reads them
// with a grammar of its own, and a syntax consumer reads them through
// internal/sqlsyntax.
func (p *Parser) parseStatements() (*ast.StatementList, error) {
	if lexerOptions(p.dialect).Scanner != nil {
		return nil, fmt.Errorf("%w: the shared SQL grammar does not read %s documents; the owner of the target reads them",
			ptaherr.ErrUnsupportedFeature, p.dialect)
	}
	// A document that ends inside a block comment it cannot close, as a glob
	// in a ClickHouse or PostgreSQL comment leaves one, holds its statements
	// after the comment's opening as comment text. Read anyway, it reads as a
	// schema without them.
	if err := sqlutil.VerifyCommentsTerminated(p.source, p.dialect); err != nil {
		return nil, err
	}

	statements := &ast.StatementList{
		Statements: make([]ast.Node, 0),
	}

	for !p.isAtEnd() {
		// Check for timeout to prevent infinite loops
		if err := p.checkTimeout(); err != nil {
			return nil, err
		}

		// Skip whitespace and comments
		if p.current.Type == lexer.TokenWhitespace || p.current.Type == lexer.TokenComment {
			p.advance()
			continue
		}

		// A version-guarded statement is skipped whole, the way it was when the
		// lexer handed it back as an ordinary comment. Naming a dialect turns
		// `/*!40101 SET ... */` into one TokenUnknown, and a dump opens with
		// several of them -- mariadb-dump's very first line is
		// `/*M!999999\- enable the sandbox mode */`, a guard no server executes
		// because no server is version 999999. Reading their contents is a
		// separate question with its own answer; what matters here is that
		// naming the dialect must not make a dump unreadable.
		if p.current.Type == lexer.TokenUnknown {
			if err := p.refuseGatedDumpStatement(p.current); err != nil {
				return nil, err
			}
			p.readGatedSet(p.current)
			p.advance()
			continue
		}

		// Skip empty statements (just semicolons)
		if p.current.Type == lexer.TokenSemicolon {
			p.midStatement = false
			p.advance()
			continue
		}

		if p.atDumpRestriction() || p.atPLSQLUnitTerminator(statements.Statements) {
			p.skipLine()
			continue
		}

		start := p.current.Start
		stmt, err := p.readStatement()
		if err != nil {
			return nil, err
		}

		p.recordTableDrops(stmt, start)
		if err := p.declareAfterUse(stmt); err != nil {
			return nil, err
		}
		p.declareSchema(stmt)
		read := len(statements.Statements)
		if list, ok := stmt.(*ast.StatementList); ok {
			statements.Statements = append(statements.Statements, list.Statements...)
		} else if stmt != nil {
			statements.Statements = append(statements.Statements, stmt)
		}
		p.followPathRelations(statements.Statements[read:])
		p.recordStatementStarts(statements.Statements[read:], start)
		p.recordSourceDefiner(statements.Statements[read:], start)
		if err := p.carrySessionMode(statements.Statements[read:], start); err != nil {
			return nil, err
		}

		// A word after a statement with no semicolon in between is not known to
		// open anything: it may be a clause this parser's reading stopped short of.
		p.midStatement = p.current.Type != lexer.TokenSemicolon && p.previous.Type != lexer.TokenSemicolon

		// Consume optional semicolon
		if p.current.Type == lexer.TokenSemicolon {
			p.advance()
		}
	}

	return statements, nil
}

// readStatement reads the statement at the cursor. An owner span cut at the end
// of its statement is refused here, before anything read after it.
func (p *Parser) readStatement() (ast.Node, error) {
	statement, err := p.parseStatement()
	if p.cutSpan != nil {
		return nil, p.cutSpan
	}
	return statement, err
}

// parseStatement parses a single SQL statement based on the current token.
func (p *Parser) parseStatement() (ast.Node, error) {
	if p.current.Type != lexer.TokenIdentifier {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected SQL keyword, got %s", p.current.Type))
	}

	if statement, claimed := p.claimOwnerStatement(); claimed {
		return statement, nil
	}
	keyword := strings.ToUpper(p.current.Value)
	switch keyword {
	case "CREATE":
		return p.parseCreateStatement()
	case "ALTER":
		return p.parseAlterStatement()
	case "COMMENT":
		return p.parseCommentStatement()
	case "DROP":
		return p.parseDropStatement()
	case "GRANT":
		return p.parseGrantStatement()
	case "REVOKE":
		return p.parseRevokeStatement()
	case "DENY":
		if !p.target.grammar.Forms.Deny {
			return nil, p.refuseHead(p.current.Start, "", keyword, "unsupported SQL statement: %s")
		}
		return p.parseDenyStatement()
	case "DO":
		return p.parseDoStatement()
	case "GO":
		// SQL Server tooling uses GO as a batch separator, not as schema DDL.
		if p.isCurrentSQLServerGoBatchSeparator() {
			p.skipGoBatchSeparator()
			return nil, nil
		}
		return nil, p.refuseHead(p.current.Start, "", keyword, "unsupported SQL statement: %s")
	case "IF":
		return p.parseGuardedCreateSchema()
	}
	return p.parseOtherStatement(keyword)
}

// parseOtherStatement reads session state, guarded batches and operations
// recognized by the document's dialect.
func (p *Parser) parseOtherStatement(keyword string) (ast.Node, error) {
	switch keyword {
	case "BEGIN":
		if p.target.labels && p.nextIsWord("TRY") {
			return p.tryDDL()
		}
	case "EXEC", "EXECUTE":
		return p.parseCommentCall()
	case "USE":
		return nil, p.parseUse()
	case "SET", "RESET", "SELECT":
		if read, err := p.parseSessionStatement(keyword); read || err != nil {
			return nil, err
		}
	}
	if terms, ok := p.operationForm(keyword); ok {
		return nil, p.parseOperation(keyword, terms)
	}
	if SkipsUnread(keyword, p.dialect) {
		p.skipSchemaNeutralStatement()
		return nil, nil
	}
	if keyword == "RENAME" && (!p.target.known || p.target.grammar.Forms.RenameTable) {
		return p.parseRenameTable()
	}
	return nil, p.refuseHead(p.current.Start, "", keyword, "unsupported SQL statement: %s")
}

func (p *Parser) parseDoStatement() (ast.Node, error) {
	start := p.current.Start
	p.advance()
	sql, err := p.collectDoStatement(start)
	if err != nil {
		return nil, err
	}
	read := p.routineServices().ReadDo
	if read == nil {
		return ast.NewRawSQL(sql), nil
	}
	body, language, err := read(sql, dialectlexer.Options(p.target.family), p.target.grammar.Routines.DefaultDoBlockLanguage)
	if err != nil {
		return nil, err
	}
	block := ast.NewDoBlock(sql)
	block.Body = body
	block.Language = language
	return block, nil
}

// collectDoStatement returns the text of the DO statement that begins at start,
// up to its semicolon or the end of the input. A statement whose last literal
// is missing its closing quote does not end there.
func (p *Parser) collectDoStatement(start int) (string, error) {
	for !p.isAtEnd() {
		if err := p.checkTimeout(); err != nil {
			return "", err
		}
		if p.current.Type == lexer.TokenSemicolon {
			sql := p.rawStatement(start)
			p.advance()
			return sql, nil
		}
		p.advance()
	}
	if p.previous.Type == lexer.TokenString {
		if _, closed := lexer.StringValue(p.previous.Value, lexerOptions(p.dialect)); !closed {
			return "", ptaherr.At(p.current.Start, fmt.Errorf("unterminated DO statement"))
		}
	}
	return p.rawStatement(start), nil
}

func (p *Parser) parseDictionary(start int) (ast.Node, error) {
	if !p.target.grammar.Forms.Dictionaries {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("unsupported CREATE target: DICTIONARY"))
	}
	for !p.atStatementEnd() {
		p.advance()
	}
	d, err := chdictionary.Parse(p.rawStatementFragment(start, p.previous.End))
	if err != nil {
		return nil, err
	}
	if d.Schema == "" {
		d.Schema = p.usedDatabase
	}
	sql, err := chdictionary.Statement(d, false)
	if err != nil {
		return nil, err
	}
	p.definitions++
	return ast.NewRawSQL(sql), nil
}

// parseCreateStatement parses CREATE statements.
func (p *Parser) parseCreateStatement() (ast.Node, error) {
	statementStart := p.current.Start
	if err := p.expect(lexer.TokenIdentifier, "CREATE"); err != nil {
		return nil, err
	}

	p.skipWhitespace()

	if err := p.readRoutineEdition(); err != nil {
		return nil, err
	}
	if table, claimed, err := p.parseOwnedTablePrefix(); claimed || err != nil {
		return table, err
	}

	if p.current.Type != lexer.TokenIdentifier {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected CREATE target (%s), got %s",
			createTargetList, p.current.Type))
	}

	target := strings.ToUpper(p.current.Value)
	switch target {
	case "DICTIONARY":
		return p.parseDictionary(statementStart)
	case "SCHEMA":
		return p.parseCreateSchema()
	case "DATABASE":
		return p.parseCreateDatabase()
	case "EXTENSION":
		return p.refuseCreateExtension()
	case "TABLE":
		return p.parseCreateTable()
	case "VIEW":
		return p.parseCreateView()
	case "FUNCTION", "PROC", "PROCEDURE":
		return p.parseCreateRoutine(target, statementStart)
	case "DEFINER":
		return p.parseCreateDefinerObject(statementStart)
	case "TRIGGER":
		return p.parseCreateTrigger(statementStart)
	case "INDEX":
		return p.parseCreateIndex()
	case "TYPE":
		return p.parseCreateType()
	case "DOMAIN":
		return p.refuseCreateDomain()
	default:
		return p.parseCreateModifier(target, statementStart)
	}
}

// parseCreateModifier handles the words that qualify the object rather than
// name it: the object's own keyword comes after them.
//
// The split is by grammar rather than by size. Every case above reads a target
// and dispatches on it; every case here reads a word, keeps it, and then looks
// for the target -- so each of these owns the "and what follows it" step, which
// is what the cases above never have to do.
func (p *Parser) parseCreateModifier(target string, statementStart int) (ast.Node, error) {
	if p.target.grammar.Routines.Body == descriptor.RoutineTransactSQL {
		if node, handled, err := p.readSpecialIndex(target, statementStart); handled {
			return node, err
		}
	}
	switch target {
	case "FULLTEXT", "SPATIAL":
		p.advance()
		p.skipWhitespace()
		if err := p.expect(lexer.TokenIdentifier, "INDEX"); err != nil {
			return nil, fmt.Errorf("expected INDEX after %s: %w", target, err)
		}
		return p.parseCreateIndexAfterKeyword(target)
	case "OR":
		return p.parseCreateOrReplaceStatement(statementStart)
	case "SQL":
		return p.parseCreateSQLSecurityView()
	case "ALGORITHM":
		return p.parseCreateAlgorithmView(statementStart)
	case "TEMP", "TEMPORARY":
		return p.parseCreateTemporary(target, statementStart)
	case "GLOBAL", "LOCAL", "PRIVATE":
		if !p.nextIsWord("TEMP") && !p.nextIsWord("TEMPORARY") {
			return p.parseCreateSchemaObject(target)
		}
		return p.parseCreateScopedTemporary(target)
	case "UNIQUE":
		return p.parseCreateUniqueIndexStatement()
	case "NONCLUSTERED":
		if p.target.known && !p.target.grammar.Indexes.Nonclustered {
			return nil, ptaherr.At(p.current.Start, fmt.Errorf("unsupported CREATE target: %s", target))
		}
		p.skipNonclustered()
		return p.parseCreateIndex()
	case "CLUSTERED":
		if p.target.known && !p.target.grammar.Indexes.Clustered {
			return nil, ptaherr.At(p.current.Start, fmt.Errorf("unsupported CREATE target: %s", target))
		}
		p.advance()
		p.skipWhitespace()
		if err := p.expect(lexer.TokenIdentifier, "INDEX"); err != nil {
			return nil, err
		}
		return p.parseCreateIndexAfterKeyword(clusteredIndexType)
	default:
		return p.parseCreateSchemaObject(target)
	}
}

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

// parseCreateSchemaObject parses the CREATE targets for standalone PostgreSQL
// schema objects, which Ptah renders and, since issue #932, reads back.
func (p *Parser) parseCreateSchemaObject(target string) (ast.Node, error) {
	switch target {
	case "SEQUENCE":
		return p.parseCreateSequence()
	case "USER":
		if p.target.grammar.Forms.DatabaseUsers {
			return p.parseCreateDatabaseUser()
		}
		return nil, p.refuseHead(p.current.Start, "CREATE", target, "unsupported CREATE target: %s")
	case "ROLE":
		return p.parseCreateRole()
	case "MATERIALIZED":
		return p.parseCreateMaterializedView()
	default:
		return nil, p.refuseHead(p.current.Start, "CREATE", target, "unsupported CREATE target: %s")
	}
}

func (p *Parser) parseCreateRoutine(target string, statementStart int) (ast.Node, error) {
	if syntax := p.routineServices().Syntax; syntax != nil {
		return p.declareFunction(p.routineInUsedDatabase(syntax.Create(routineCursor{p}, target, statementStart)))
	}
	return p.parseRoutineBestEffort(target, statementStart)
}

func (p *Parser) parseCreateDefinerRoutine(statementStart int) (ast.Node, error) {
	if syntax := p.routineServices().Syntax; syntax != nil {
		return p.declareFunction(p.routineInUsedDatabase(syntax.Definer(routineCursor{p}, statementStart)))
	}
	return p.parseCreateDefinerRoutineBestEffort(statementStart)
}

func (p *Parser) parseCreateDefinerRoutineBestEffort(statementStart int) (ast.Node, error) {
	for !p.isAtEnd() && p.current.Type != lexer.TokenSemicolon {
		if err := p.checkTimeout(); err != nil {
			return nil, err
		}
		if p.current.MatchIdentifierValue("FUNCTION") || p.current.MatchIdentifierValue("PROCEDURE") {
			return p.parseCreateRawRoutineStatement(statementStart)
		}
		p.advance()
	}
	return nil, ptaherr.At(p.current.Start, fmt.Errorf("unsupported CREATE DEFINER target"))
}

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

func (p *Parser) parseCreateSchema() (*ast.CreateSchemaNode, error) {
	if err := p.expect(lexer.TokenIdentifier, "SCHEMA"); err != nil {
		return nil, err
	}
	name, ifNotExists, err := p.parseCreateNamespaceName("schema name")
	if err != nil {
		return nil, err
	}
	attributes, err := p.parseSchemaAttributes("CREATE SCHEMA")
	if err != nil {
		return nil, err
	}
	return &ast.CreateSchemaNode{Name: name, IfNotExists: ifNotExists, Charset: attributes.charset, Collate: attributes.collate}, nil
}

func (p *Parser) parseCreateDatabase() (*ast.CreateDatabaseNode, error) {
	if err := p.expect(lexer.TokenIdentifier, "DATABASE"); err != nil {
		return nil, err
	}
	name, ifNotExists, err := p.parseCreateNamespaceName("database name")
	if err != nil {
		return nil, err
	}
	attributes, err := p.parseSchemaAttributes("CREATE DATABASE")
	if err != nil {
		return nil, err
	}
	return &ast.CreateDatabaseNode{Name: name, IfNotExists: ifNotExists, Charset: attributes.charset, Collate: attributes.collate}, nil
}

// refuseCreateExtension refuses CREATE EXTENSION. The statement reaches the
// shared grammar only when no owner claimed it, and an extension is its
// owner's object: the shared grammar has no node for one. On a named target
// whose descriptor has no extensions, every target outside the PostgreSQL
// family, the extension owner does not read the statement, and the target's
// own server refuses it as well, so a read that skipped it would be looser
// than both. Anywhere else the read selected no extension owner.
//
// The returned error satisfies errors.Is(err, [ptaherr.ErrUnsupportedFeature]).
func (p *Parser) refuseCreateExtension() (ast.Node, error) {
	if err := p.expect(lexer.TokenIdentifier, "EXTENSION"); err != nil {
		return nil, err
	}
	p.skipWhitespace()
	if _, err := p.parseOptionalIfNotExists(); err != nil {
		return nil, err
	}
	p.skipWhitespace()
	name, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected extension name: %w", err)
	}
	target := platform.NormalizeDialect(p.dialect)
	message := fmt.Sprintf("CREATE EXTENSION %s needs the PostgreSQL extension owner, which this read did not select", name)
	if p.target.known && !p.target.grammar.Statements.Extensions {
		message = fmt.Sprintf("CREATE EXTENSION %s: an extension is a PostgreSQL object, and %s refuses the statement", name, target)
	}
	return nil, &ptaherr.CapabilityError{Dialect: target, Feature: "PostgreSQL extensions", Err: ptaherr.ErrUnsupportedFeature, Message: message}
}

func (p *Parser) parseCreateNamespaceName(label string) (string, bool, error) {
	p.skipWhitespace()
	ifNotExists, err := p.parseOptionalIfNotExists()
	if err != nil {
		return "", false, err
	}
	p.skipWhitespace()
	name, err := p.expectIdentifier()
	if err != nil {
		return "", false, fmt.Errorf("expected %s: %w", label, err)
	}
	return name, ifNotExists, nil
}

func (p *Parser) parseOptionalIfNotExists() (bool, error) {
	if !p.current.MatchIdentifierValue("IF") {
		return false, nil
	}
	p.advance()
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "NOT"); err != nil {
		return false, fmt.Errorf("expected NOT after IF: %w", err)
	}
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "EXISTS"); err != nil {
		return false, fmt.Errorf("expected EXISTS after IF NOT: %w", err)
	}
	return true, nil
}

// parseCreateViewIfNotExists reads the IF NOT EXISTS after CREATE VIEW where
// the dialect's server takes it ([descriptor.StatementGrammar.ViewIfNotExists])
// and refuses it by name where the server refuses it: PostgreSQL 18.7 and
// YugabyteDB 2026.1 answer a syntax error at NOT, SQL Server 2025 Msg 156. A
// view named if is read as a name. [replacingView] refuses the guard after OR
// REPLACE.
func (p *Parser) parseCreateViewIfNotExists() (bool, error) {
	if !p.current.MatchIdentifierValue("IF") || !p.nextIsWord("NOT") {
		return false, nil
	}
	if p.dialect != "" && !p.target.grammar.Statements.ViewIfNotExists {
		return false, ptaherr.At(p.current.Start, fmt.Errorf("CREATE VIEW IF NOT EXISTS: %s takes no IF NOT EXISTS on CREATE VIEW", p.dialect))
	}
	if _, err := p.parseOptionalIfNotExists(); err != nil {
		return false, err
	}
	p.skipWhitespace()
	return true, nil
}

func (p *Parser) parseCreateOrReplaceStatement(statementStart int) (ast.Node, error) {
	if err := p.expect(lexer.TokenIdentifier, "OR"); err != nil {
		return nil, err
	}
	p.skipWhitespace()
	orMode := strings.ToUpper(p.current.Value)
	switch orMode {
	case "REPLACE", "ALTER":
		p.advance()
	default:
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected REPLACE or ALTER after CREATE OR, got %s", p.current.Value))
	}
	p.skipWhitespace()
	if orMode == "ALTER" && !p.routineServices().ReplacesWithAlter {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("unsupported CREATE OR ALTER outside SQL Server dialect"))
	}
	if orMode == "ALTER" {
		switch {
		case p.current.MatchIdentifierValue("FUNCTION"):
			return replacingRoutine(p.parseCreateRoutine("FUNCTION", statementStart))
		case p.current.MatchIdentifierValue("PROC"):
			return replacingRoutine(p.parseCreateRoutine("PROC", statementStart))
		case p.current.MatchIdentifierValue("PROCEDURE"):
			return replacingRoutine(p.parseCreateRoutine("PROCEDURE", statementStart))
		case p.current.MatchIdentifierValue("TRIGGER") && p.readsTransactSQLTriggers():
			return replacingTrigger(p.parseCreateTrigger(statementStart))
		default:
			return nil, ptaherr.At(p.current.Start, fmt.Errorf("unsupported CREATE OR ALTER target: %s", p.current.Value))
		}
	}
	if err := p.readRoutineEdition(); err != nil {
		return nil, err
	}
	if p.current.MatchIdentifierValue("DICTIONARY") {
		return p.parseDictionary(statementStart)
	}
	if p.current.MatchIdentifierValue("VIEW") {
		view, err := p.parseCreateView()
		return replacingView(view, err, statementStart)
	}
	if p.current.MatchIdentifierValue("SQL") {
		view, err := p.parseCreateSQLSecurityView()
		return replacingView(view, err, statementStart)
	}
	if p.current.MatchIdentifierValue("FUNCTION") {
		return replacingRoutine(p.parseCreateRoutine("FUNCTION", statementStart))
	}
	if p.current.MatchIdentifierValue("PROCEDURE") {
		return replacingRoutine(p.parseCreateRoutine("PROCEDURE", statementStart))
	}
	if p.current.MatchIdentifierValue("DEFINER") {
		return replacingRoutine(p.parseCreateDefinerRoutine(statementStart))
	}
	// SQL Server replaces a trigger with OR ALTER and answers Msg 102 to OR
	// REPLACE, so a T-SQL trigger is refused here as any other target is.
	if p.current.MatchIdentifierValue("TRIGGER") && !p.readsTransactSQLTriggers() {
		return replacingTrigger(p.parseCreateTrigger(statementStart))
	}
	return nil, ptaherr.At(p.current.Start, fmt.Errorf("unsupported CREATE OR REPLACE target: %s", p.current.Value))
}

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

// replacingRoutine keeps OR REPLACE, or SQL Server's OR ALTER, on a routine
// parsed into a CreateFunctionNode or a RoutineNode. Without it the first node
// renders as a plain CREATE, which fails on a routine that exists instead of
// replacing it, and the reader keeps the first of two definitions where the
// server keeps the second. A routine kept as raw SQL carries its own text and
// is returned unchanged.
func replacingRoutine(node ast.Node, err error) (ast.Node, error) {
	if err != nil {
		return node, err
	}
	switch routine := node.(type) {
	case *ast.CreateFunctionNode:
		return routine.SetReplace(), nil
	case *ast.RoutineNode:
		routine.Replace = true
	}
	return node, nil
}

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

// atDumpRestriction reports a `\restrict key` or `\unrestrict key` line at the
// start of a statement, which declares nothing ([dumprestriction.Opens]). Any
// other meta-command reaches the statement grammar and is refused.
func (p *Parser) atDumpRestriction() bool {
	return !p.midStatement && dumprestriction.Opens(p.current, *p.lexer)
}

// skipLine moves past the rest of the current line.
func (p *Parser) skipLine() {
	for !p.isAtEnd() {
		p.advance()
		if p.current.Type == lexer.TokenWhitespace && strings.ContainsAny(p.current.Value, "\r\n") {
			return
		}
	}
}

// advance moves to the next token.
func (p *Parser) advance() {
	p.previous = p.current
	p.current = p.lexer.NextToken()
}

// isAtEnd checks if we've reached the end of the input.
func (p *Parser) isAtEnd() bool {
	return p.current.Type == lexer.TokenEOF
}

// checkTimeout checks if parsing has exceeded the timeout limit.
func (p *Parser) checkTimeout() error {
	if time.Since(p.startTime) > p.timeout {
		return ptaherr.At(p.current.Start, fmt.Errorf("parsing timeout exceeded (%v) - possible infinite loop", p.timeout))
	}
	return nil
}

// expect consumes a token of the expected type and value, returning an error if it doesn't match.
func (p *Parser) expect(tokenType lexer.TokenType, value string) error {
	p.skipWhitespace()
	if p.current.Type != tokenType {
		return ptaherr.At(p.current.Start, fmt.Errorf("expected %s, got %s", tokenType, p.current.Type))
	}
	if value != "" && !strings.EqualFold(p.current.Value, value) {
		return ptaherr.At(p.current.Start, fmt.Errorf("expected '%s', got '%s'", value, p.current.Value))
	}
	p.advance()
	return nil
}

// expectIdentifier consumes an identifier token and returns its value.
func (p *Parser) expectIdentifier() (string, error) {
	if p.current.MatchOperatorValue("[") {
		return p.expectBracketedIdentifier()
	}
	if p.current.Type != lexer.TokenIdentifier && !isDoubleQuotedIdentifierToken(p.current) {
		return "", ptaherr.At(p.current.Start, fmt.Errorf("expected identifier, got %s", p.current.Type))
	}
	value := p.current.Value
	p.advance()
	return value, nil
}

func (p *Parser) expectBracketedIdentifier() (string, error) {
	start := p.current.Start
	var value strings.Builder
	value.WriteString(p.current.Value)
	p.advance()
	for {
		if p.current.Type == lexer.TokenEOF {
			return "", ptaherr.At(start, fmt.Errorf("unterminated bracketed identifier"))
		}
		value.WriteString(p.current.Value)
		if !p.current.MatchOperatorValue("]") {
			p.advance()
			continue
		}
		p.advance()
		if !p.current.MatchOperatorValue("]") {
			return value.String(), nil
		}
		value.WriteString(p.current.Value)
		p.advance()
	}
}

func isDoubleQuotedIdentifierToken(tok lexer.Token) bool {
	return tok.Type == lexer.TokenString && strings.HasPrefix(tok.Value, `"`)
}

// parseUse reads a USE statement. On a dialect whose USE selects a database,
// as the MySQL family's does, it selects the database the objects that follow
// are in, so a later unqualified name reads as qualified by it; see
// [Parser.inUsedDatabase]. Every other dialect's USE, and a dialect-neutral document's,
// changes nothing the schema holds.
//
// Measured on MySQL 8.4.11 with the pinned community binary v1.3.0, a schema
// file `CREATE DATABASE app; USE app; CREATE TABLE t (...)` compared with a
// whole server beside a dev server plans the table as app.t, and a second USE
// moves the tables after it into its database. Without this, t names no
// database, and the whole-server comparison refuses the file
// (stokaro/ptah#3926).
//
// ClickHouse's USE selects a database the same way: measured on ClickHouse
// 26.11, `USE other; CREATE VIEW t AS SELECT 1 AS x` creates other.t. A
// dialect whose USE switches to a database the schema does not hold, as SQL
// Server's does, is read by [Parser.parseSwitchingUse].
func (p *Parser) parseUse() error {
	if p.target.grammar.Statements.UseSwitchesDatabase {
		return p.parseSwitchingUse()
	}
	if !p.target.grammar.Statements.UseSelectsDatabase {
		p.skipSchemaNeutralStatement()
		return nil
	}
	p.advance()
	p.skipWhitespace()
	name, err := p.expectIdentifier()
	if err != nil {
		return fmt.Errorf("expected database name after USE: %w", err)
	}
	p.selectSchema(name, false)
	p.skipSchemaNeutralStatement()
	return nil
}

// parseTableName reads the name of a table or a view, qualified or not, and
// qualifies an unqualified one with the database a MySQL-family USE selected.
//
// It is not used for the table a REFERENCES clause names. Measured on MySQL
// 8.4.11 and MariaDB 11.8.9, after `USE rb`, `CREATE TABLE ra.y (...
// REFERENCES t (id))` references ra.t: the server resolves an unqualified
// referenced table in the database of the table that holds the key, not in
// the one USE selected, and the SQL reader resolves it the same way.
func (p *Parser) parseTableName(label string) (string, error) {
	start := p.current.Start
	parts, err := p.parseIdentifierParts(label)
	if err != nil {
		return "", err
	}
	return p.inUsedDatabase(start, parts)
}

// inUsedDatabase joins the parts of a name, and puts the database a
// MySQL-family USE selected in front of a name of one part. Every object a
// statement after USE creates without a database is in that database: a
// table, a view, a sequence, a routine and a trigger's table. Measured on
// MySQL 26.10 and MariaDB 12.3 with the mysql client, `USE app; CREATE VIEW v
// AS SELECT id FROM t` creates app.v; read without it, the view named no
// database, and a whole-server plan created it where the session selected
// none, which the server refuses with Error 1046.
//
// After a selection the parser cannot follow, a name of one part is refused,
// and the refusal names the statement that made it; start is where the name
// begins.
func (p *Parser) inUsedDatabase(start int, parts []string) (string, error) {
	parts, err := p.onPath(start, parts)
	if err != nil {
		return "", err
	}
	return strings.Join(parts, "."), nil
}

// onPath is the one resolver of a name of an object in a schema: the parts
// of the name, with the database a MySQL-family USE selected or the schema a
// SET search_path selected in front of a name of one part. After a selection
// the parser cannot follow, a name of one part is refused; start is where the
// name begins. Every statement that names such an object reads the name
// through it, so no statement kind resolves a name in a way of its own. A
// database part in front of the schema is read first; see
// [Parser.databaseQualified].
func (p *Parser) onPath(start int, parts []string) ([]string, error) {
	parts, err := p.databaseQualified(start, parts)
	if err != nil || len(parts) != 1 {
		return parts, err
	}
	if p.unfollowed != nil {
		return nil, ptaherr.At(start, p.unfollowed)
	}
	if p.usedDatabase != "" {
		return []string{p.usedDatabase, parts[0]}, nil
	}
	return parts, nil
}

// parseColumnOwner reads the column OWNED BY names, table.column, and puts
// the schema the path selected in front of a table of one name part. NONE
// stays as written.
func (p *Parser) parseColumnOwner() (string, error) {
	start := p.current.Start
	parts, err := p.parseIdentifierParts("OWNED BY target")
	if err != nil {
		return "", err
	}
	if len(parts) == 2 {
		table, err := p.foundOnPath(start, parts[:1], pathRelation)
		if err != nil {
			return "", err
		}
		table = append(table, parts[1])
		parts = table
	}
	return strings.Join(parts, "."), nil
}

// routineInUsedDatabase puts the database a MySQL-family USE selected in
// front of the name of a routine node written without one; see
// [Parser.inUsedDatabase]. A routine grammar keeps the name as written, so the
// name is split as a table reference is.
//
// A function of PostgreSQL's grammar is a CreateFunctionNode, and takes the
// schema a SET search_path selected the same way. Its body is qualified as a
// view's query is on an engine whose routines bind their bodies, and checked
// by [Parser.sqlBodyOnPath] on any other.
func (p *Parser) routineInUsedDatabase(node ast.Node, err error) (ast.Node, error) {
	if err != nil || (p.usedDatabase == "" && p.unfollowed == nil) {
		return node, err
	}
	var name, body *string
	var language string
	switch routine := node.(type) {
	case *ast.RoutineNode:
		name, body, language = &routine.Name, &routine.Body.SQL, routine.Language
	case *ast.CreateFunctionNode:
		name, body, language = &routine.Name, &routine.Body, routine.Language
	default:
		return node, nil
	}
	if ref, ok := tableref.Parse(*name); ok && !ref.Qualified {
		kind := pathFunction
		if function, ok := node.(*ast.CreateFunctionNode); ok && function.IsProcedure() {
			kind = pathProcedure
		}
		qualified, err := p.createdOnPath(p.current.Start, []string{strings.TrimSpace(*name)}, kind)
		if err != nil {
			return nil, err
		}
		*name = strings.Join(qualified, ".")
	}
	if p.target.grammar.Routines.BindsBody {
		qualified, err := p.routineBodyOnPath(p.current.Start, *body)
		*body = qualified
		return node, err
	}
	return node, p.sqlBodyOnPath(*name, language, *body)
}

// sqlBodyOnPath refuses a LANGUAGE sql routine whose body reads or writes a
// relation of one name part after a SET search_path that selected a schema;
// name and language are the routine's.
//
// PostgreSQL checks such a body along the session's path when it creates the
// routine, and keeps the text: each call reads the relation along the
// caller's path. A plan creates the routine in a session that set no path,
// so the check fails, or passes against a relation of the default schema. The
// text cannot be qualified either, since that changes what each call reads.
// Measured on PostgreSQL 19 with psql: `SET search_path TO app; CREATE
// FUNCTION g() RETURNS bigint LANGUAGE sql AS $$ SELECT count(*) FROM t2 $$`
// creates app.g, and the same statement in a session with the default path
// fails with 42P01 when public.t2 does not exist. So does `CREATE PROCEDURE
// pr() LANGUAGE sql AS $$ INSERT INTO t2 VALUES (3) $$`.
//
// A PL/pgSQL body reads no relation when the routine is created, and the
// path pg_dump empties selects no schema, so neither is refused.
func (p *Parser) sqlBodyOnPath(name, language, body string) error {
	if !p.target.grammar.Statements.SearchPath || !p.searchPath || (p.usedDatabase == "" && p.path == nil) ||
		!strings.EqualFold(strings.Trim(language, `'"`), "sql") {
		return nil
	}
	selected := "the search path selected " + p.usedDatabase
	if p.path != nil {
		selected = p.pathStatement
	}
	for _, relation := range sqlqualifier.BareRoutineRelations(body, p.dialect) {
		if !strings.HasPrefix(strings.ToLower(relation), "pg_") {
			return ptaherr.At(p.current.Start, fmt.Errorf("%w: the LANGUAGE sql body of %s names %s by a name of one part "+
				"after %s; the server checks the body along that path, a plan creates the "+
				"routine in a session that set none, and each call reads the name along the caller's path; "+
				"qualify the name", ptaherr.ErrUnsupportedFeature, name, relation, selected))
		}
	}
	return nil
}

func (p *Parser) parseQualifiedIdentifier(label string) (string, error) {
	parts, err := p.parseIdentifierParts(label)
	if err != nil {
		return "", err
	}
	return strings.Join(parts, "."), nil
}

// parseIdentifierParts reads a name and the parts a dot qualifies it with,
// each as written, quotes and brackets included. Where a name may carry its
// database ([descriptor.StatementGrammar.DatabaseNames]), an empty part
// between two dots is the default schema; [Parser.onPath] reads the database
// part of the name of an object in a schema.
func (p *Parser) parseIdentifierParts(label string) ([]string, error) {
	first, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected %s: %w", label, err)
	}

	parts := []string{first}
	for p.current.Type == lexer.TokenOperator && p.current.Value == "." {
		p.advance()
		p.skipWhitespace()
		if p.target.grammar.Statements.DatabaseNames && p.current.MatchOperatorValue(".") {
			parts = append(parts, "")
			continue
		}
		part, err := p.expectIdentifier()
		if err != nil {
			return nil, fmt.Errorf("expected identifier after '.' in %s: %w", label, err)
		}
		parts = append(parts, part)
	}
	return parts, nil
}

// databaseQualified reads the database part of parts, a name of three parts
// or more on a dialect whose names carry their database
// ([descriptor.StatementGrammar.DatabaseNames]), and returns the name the
// schema reads. Any other name is returned as written.
//
// A schema holds the objects of one database, the one the file is applied
// to. So a database part that names the database a USE selected before the
// document declared anything is dropped, with an empty schema part after it
// ([Parser.parseSwitchingUse]). One that names the descriptor's
// TemporaryDatabase is kept, and the schema read refuses the object as
// temporary. Under [WithOneDatabase], any other database, and a fourth part
// that names a linked server, is refused; without it, such a name is returned
// as written, as a migration statement may write it. SQL Server compares
// database names without case under its default collation.
//
// Measured on SQL Server 2025: `CREATE TABLE tempdb.dbo.t4 (a int)` and
// `CREATE TABLE tempdb..t3 (a int)`, run from database master, create the
// table in tempdb, and master.sys.objects has no such table. Without this,
// tempdb.dbo.t4 is read as a table in a schema named tempdb.dbo of the
// file's database, and tempdb..t3 does not parse.
func (p *Parser) databaseQualified(start int, parts []string) ([]string, error) {
	if !p.target.grammar.Statements.DatabaseNames || len(parts) < 3 {
		return parts, nil
	}
	written := strings.Join(parts, ".")
	if len(parts) > 3 && !p.oneDatabase {
		return parts, nil
	}
	if len(parts) > 3 {
		return nil, ptaherr.At(start, fmt.Errorf("%w: %s names an object on the linked server %s, and a schema file "+
			"declares the objects of one database; write the name without the server and the database",
			ptaherr.ErrUnsupportedFeature, written, unquotedDatabaseName(parts[0])))
	}
	database := unquotedDatabaseName(parts[0])
	switch {
	case p.target.temporaryDatabase != "" && strings.EqualFold(database, p.target.temporaryDatabase):
		return parts, nil
	case p.switchedDatabase != "" && strings.EqualFold(database, p.switchedDatabase):
		if parts[1] == "" {
			return parts[2:], nil
		}
		return parts[1:], nil
	case !p.oneDatabase:
		return parts, nil
	default:
		return nil, ptaherr.At(start, fmt.Errorf("%w: %s names database %s, and a schema file declares the objects of "+
			"the one database it is applied to; write the name without the database", ptaherr.ErrUnsupportedFeature,
			written, database))
	}
}

// skipWhitespace skips whitespace and comment tokens.
// skipWhitespace steps over whitespace, comments, and the version-guarded
// spans a dump is full of.
//
// Naming a dialect turns `/*!50100 ... */` into one TokenUnknown where an
// unnamed read saw an ordinary comment, and those spans sit anywhere a dump
// needs one: on a column (`point NOT NULL /*!80003 SRID 4326 */`), after an
// index (`FULLTEXT KEY ft (bio) /*!50100 WITH PARSER \`ngram\` */`), and as
// whole statements. Stepping over them here keeps every one of those documents
// readable, which is what the unnamed read already did (stokaro/ptah#2752).
//
// Among a key's options a guard holds options the schema needs, so
// [Parser.readKeyOptions] reads those with [Parser.skipSpaceBeforeGuard]
// instead.
func (p *Parser) skipWhitespace() {
	for {
		switch p.current.Type {
		case lexer.TokenWhitespace, lexer.TokenComment, lexer.TokenUnknown:
			p.advance()
		default:
			return
		}
	}
}

// skipSpaceBeforeGuard steps over whitespace and comments, and stops at a
// version-guarded span.
func (p *Parser) skipSpaceBeforeGuard() {
	for p.current.Type == lexer.TokenWhitespace || p.current.Type == lexer.TokenComment {
		p.advance()
	}
}

func (p *Parser) skipSchemaNeutralStatement() {
	var into intoFinder
	for !p.atStatementEnd() {
		p.observeInto(&into)
		p.advance()
	}
	if p.current.Type == lexer.TokenSemicolon {
		p.advance()
	}
}

// atStatementEnd reports whether the current token ends the statement being
// read: the end of the input, a semicolon, the GO line that ends a batch, or,
// on a dialect with batches, the word that opens the next statement. Every
// reader that takes text up to the end of a statement asks it, so none of them
// takes what follows as part of its own statement.
func (p *Parser) atStatementEnd() bool {
	return p.isAtEnd() || p.current.Type == lexer.TokenSemicolon || p.atBatchEnd() || p.atNextStatement()
}

// atNextStatement reports whether the current word opens another statement on a
// dialect with batches, whose statements need no semicolon between them. Only
// the words the reader acts on are listed: CREATE, ALTER, DROP, GRANT, REVOKE
// and DENY are reserved in T-SQL, so none of them stands unquoted inside the
// statement before. The name of a variable may be one of them, as in
// SET @drop = 1, so a word after @ opens nothing. EXEC counts only where it
// calls sp_addextendedproperty, since INSERT ... EXEC is one statement.
func (p *Parser) atNextStatement() bool {
	if !p.target.batches || p.current.Type != lexer.TokenIdentifier ||
		p.previous.MatchOperatorValue(".") || p.previous.MatchOperatorValue("@") {
		return false
	}
	switch strings.ToUpper(p.current.Value) {
	case "CREATE", "ALTER", "DROP", "GRANT", "REVOKE", "DENY":
		return true
	case "EXEC", "EXECUTE":
		words := p.upcomingWords(4)
		return slices.ContainsFunc(words, func(word string) bool { return strings.EqualFold(word, "sp_addextendedproperty") })
	default:
		return false
	}
}

// atBatchEnd reports whether the current token is the GO line that ends a
// batch on a dialect whose client splits a script into batches. A T-SQL
// statement needs no semicolon, and the client sends each batch without its
// GO line, so a statement read to the next semicolon stops here instead:
// read past it, `SET ANSI_NULLS ON` and `GO`, the opening of every script SQL
// Server Management Studio writes, took every batch after it along.
func (p *Parser) atBatchEnd() bool {
	return p.target.batches && p.isCurrentSQLServerGoBatchSeparator()
}

func (p *Parser) skipGoBatchSeparator() {
	p.advance()
	p.skipWhitespace()
	if p.current.Type == lexer.TokenIdentifier && isNumeric(p.current.Value) {
		p.advance()
	}
}

func (p *Parser) isCurrentSQLServerGoBatchSeparator() bool {
	if !p.current.MatchIdentifierValue("GO") {
		return false
	}
	return isSQLServerGoBatchSeparatorAt(p.input, p.current.Start, p.current.End)
}

// isNumeric checks if a string represents a numeric value.
func isNumeric(s string) bool {
	if strings.ContainsAny(s, "eE") {
		_, err := strconv.ParseFloat(s, 64)
		return err == nil
	}
	if s == "" {
		return false
	}

	for i, r := range s {
		if i == 0 && (r == '-' || r == '+') {
			continue
		}
		if r < '0' || r > '9' {
			if r == '.' {
				continue // Allow decimal points
			}
			return false
		}
	}
	return true
}

func (p *Parser) parseCreateView() (*ast.CreateViewNode, error) {
	return p.parseCreateViewNode()
}

// replacingView marks a view read after CREATE OR REPLACE as a replacement.
// One that also asks for IF NOT EXISTS is refused, as every server measured
// refuses it: MariaDB 12.3.4 answers ERROR 1221, Oracle Free 23.26 ORA-11541,
// and MySQL 26.10, ClickHouse 26.11 and CockroachDB 26.4 a syntax error.
func replacingView(view *ast.CreateViewNode, err error, statementStart int) (ast.Node, error) {
	if err != nil {
		return nil, err
	}
	if view.IfNotExists {
		return nil, ptaherr.At(statementStart, fmt.Errorf(
			"CREATE OR REPLACE VIEW IF NOT EXISTS: the server refuses OR REPLACE with IF NOT EXISTS"))
	}
	return view.SetReplace(), nil
}

// parseCreateSQLSecurityView reads the MySQL-family modifier before VIEW and
// keeps it on the node so a schema file can round-trip inspected view SQL.
func (p *Parser) parseCreateSQLSecurityView() (*ast.CreateViewNode, error) {
	if p.target.known && !p.target.viewSQLSecurity {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("unsupported CREATE VIEW SQL SECURITY for %s", p.dialect))
	}
	if err := p.expect(lexer.TokenIdentifier, "SQL"); err != nil {
		return nil, err
	}
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "SECURITY"); err != nil {
		return nil, err
	}
	p.skipWhitespace()
	security := strings.ToUpper(p.current.Value)
	if p.current.Type != lexer.TokenIdentifier || (security != "DEFINER" && security != "INVOKER") {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected DEFINER or INVOKER after SQL SECURITY, got %s", p.current.Value))
	}
	p.advance()
	p.skipWhitespace()
	view, err := p.parseCreateViewNode()
	if err != nil {
		return nil, err
	}
	view.Security = security
	return view, nil
}

func (p *Parser) parseCreateFunction(statementStart int) (ast.Node, error) {
	if err := p.expect(lexer.TokenIdentifier, "FUNCTION"); err != nil {
		return nil, err
	}
	p.skipWhitespace()

	if p.isBracketedRoutineNameStart() {
		return p.parseCreateRawBatchRoutine(statementStart)
	}

	functionName, err := p.parseQualifiedIdentifier("function name")
	if err != nil {
		return nil, fmt.Errorf("unsupported CREATE FUNCTION syntax: %w", err)
	}

	p.skipWhitespace()
	// Keep the typed routine grammar available for diagnostics. A lambda
	// starts with AS directly after the name.
	if p.target.grammar.Routines.Lambda && p.current.Value != "(" {
		if err := p.expect(lexer.TokenIdentifier, "AS"); err != nil {
			return nil, fmt.Errorf("ClickHouse SQL function %q requires AS (x) -> expression: %w", functionName, err)
		}
		p.skipWhitespace()
		start := p.current.Start
		for !p.atStatementEnd() {
			p.advance()
		}
		body := p.rawStatementFragment(start, p.previous.End)
		if err := chlambda.Validate(functionName, body); err != nil {
			return nil, err
		}
		p.definitions++
		return ast.NewCreateFunction(functionName).SetBody(body), nil
	}
	parameters, err := p.collectParenthesizedBody("function parameters")
	if err != nil {
		return nil, err
	}

	p.definitions++
	function := ast.NewCreateFunction(functionName).SetParameters(parameters)
	raw, err := p.parseFunctionClauses(function)
	if err != nil {
		return nil, err
	}
	if raw {
		return ast.NewRawSQL(p.rawStatement(statementStart)), nil
	}
	if attach := p.routineServices().FunctionBody; attach != nil {
		attach(function)
	}
	return function, nil
}

func (p *Parser) isBracketedRoutineNameStart() bool {
	// Bracketed function names enter T-SQL's routine-body sub-language. The
	// compatibility parser preserves them as raw SQL without dialect metadata.
	return p.current.MatchOperatorValue("[")
}

func (p *Parser) parseCreateRawBatchRoutine(start int) (ast.Node, error) {
	return routinebuiltin.Raw(routineCursor{p}, start, "PROC")
}

func (p *Parser) parseCreateRawRoutineStatement(start int) (ast.Node, error) {
	return routinebuiltin.Raw(routineCursor{p}, start, "PROCEDURE")
}

func (p *Parser) collectParenthesizedBody(label string) (string, error) {
	p.skipWhitespace()
	open := p.current.Start
	if err := p.expect(lexer.TokenOperator, "("); err != nil {
		return "", fmt.Errorf("expected '(' for %s: %w", label, err)
	}
	tokens, err := p.readGroup(open, label)
	if err != nil {
		return "", err
	}
	return lexer.SourceText(tokens), nil
}

func (p *Parser) parseFunctionClauses(function *ast.CreateFunctionNode) (bool, error) {
	for !p.isAtEnd() && p.current.Type != lexer.TokenSemicolon {
		if err := p.checkTimeout(); err != nil {
			return false, err
		}

		p.skipWhitespace()
		if p.isAtEnd() || p.current.Type == lexer.TokenSemicolon {
			return false, nil
		}
		if p.current.Type != lexer.TokenIdentifier {
			return false, ptaherr.At(p.current.Start, fmt.Errorf("unsupported CREATE FUNCTION syntax: expected function clause, got %s", p.current.Type))
		}

		raw, err := p.parseFunctionClause(function)
		if err != nil {
			return false, err
		}
		if raw {
			return true, nil
		}
	}
	return false, nil
}

func (p *Parser) parseFunctionClause(function *ast.CreateFunctionNode) (bool, error) {
	if p.claimOwnerSyntax(sqlext.RoutineOption, function.Name, func(value sqlext.Value) error {
		merged, err := function.Facets.Merge(value.Facets)
		if err == nil {
			function.Facets = merged
		}
		return err
	}) {
		p.ownerClaims[len(p.ownerClaims)-1].match.Claim.Definition = p.definitions
		return false, nil
	}
	keyword := strings.ToUpper(p.current.Value)
	switch keyword {
	case "RETURNS":
		return false, p.parseFunctionReturns(function)
	case "RETURN":
		return false, p.parseFunctionReturnBody(function)
	case "BEGIN":
		return p.parseFunctionBeginBody(function)
	case "AS":
		return false, p.parseFunctionBody(function)
	case "LANGUAGE":
		return false, p.parseFunctionLanguage(function)
	case "SECURITY":
		return false, p.parseFunctionSecurity(function)
	case "EXTERNAL":
		// EXTERNAL SECURITY is the SQL standard's spelling of SECURITY, which
		// PostgreSQL accepts with the same meaning.
		p.advance()
		p.skipWhitespace()
		return false, p.parseFunctionSecurity(function)
	case "IMMUTABLE", "STABLE", "VOLATILE":
		function.SetVolatility(keyword)
		p.advance()
		return false, nil
	case "SET":
		return false, p.parseFunctionSetting(function)
	case "NOT":
		return false, p.parseFunctionNotClause()
	default:
		if p.skipMySQLFunctionAttribute(keyword) {
			return false, nil
		}
		return false, ptaherr.At(p.current.Start, fmt.Errorf("unsupported CREATE FUNCTION clause: %s", p.current.Value))
	}
}

func (p *Parser) skipMySQLFunctionAttribute(keyword string) bool {
	switch keyword {
	case "DETERMINISTIC":
		p.advance()
		return true
	case "NOT":
		return p.skipOptionalFollowingKeyword("DETERMINISTIC")
	case "NO", "CONTAINS":
		return p.skipOptionalFollowingKeyword("SQL")
	case "READS", "MODIFIES":
		p.advance()
		p.skipWhitespace()
		if p.current.MatchIdentifierValue("SQL") {
			p.advance()
			p.skipWhitespace()
		}
		if p.current.MatchIdentifierValue("DATA") {
			p.advance()
		}
		return true
	case "SQL":
		p.advance()
		return true
	default:
		return false
	}
}

func (p *Parser) skipOptionalFollowingKeyword(keyword string) bool {
	p.advance()
	p.skipWhitespace()
	if p.current.MatchIdentifierValue(keyword) {
		p.advance()
	}
	return true
}

func (p *Parser) parseFunctionReturns(function *ast.CreateFunctionNode) error {
	if err := p.expect(lexer.TokenIdentifier, "RETURNS"); err != nil {
		return err
	}
	p.skipWhitespace()

	// The type ends at the first clause keyword outside parentheses. Reading a
	// keyword inside them as the end would cut RETURNS TABLE (rows int) short,
	// and a clause keyword missing from the list was read as part of the type:
	// RETURNS int COST 100 recorded a return type of "intCOST100".
	var returns []lexer.Token
	var groups openGroups
	for !p.isAtEnd() && p.current.Type != lexer.TokenSemicolon {
		groups.see(p.current)
		if groups.depth == 0 && len(returns) > 0 && p.current.Type == lexer.TokenIdentifier &&
			p.functionClauseStart() {
			function.SetReturns(lexer.SourceText(returns))
			return nil
		}
		returns = append(returns, p.current)
		p.advance()
	}
	if err := groups.unclosed("return type"); err != nil {
		return err
	}

	function.SetReturns(lexer.SourceText(returns))
	return nil
}

// isFunctionClauseKeyword reports the words that begin a CREATE FUNCTION
// clause, and so end the return type that precedes them. The MySQL family's
// characteristics are here as well as PostgreSQL's clauses.
func isFunctionClauseKeyword(word string) bool {
	switch strings.ToUpper(word) {
	case "AS", "BEGIN", "CONTAINS", "DETERMINISTIC", "LANGUAGE", "MODIFIES", "NO", "NOT", "READS", "RETURN",
		"SECURITY", "SQL", "IMMUTABLE", "STABLE", "VOLATILE",
		"RETURNS", "SET", "COST", "ROWS", "WINDOW", "SUPPORT",
		"TRANSFORM", "EXTERNAL":
		return true
	default:
		return false
	}
}

// functionClauseStart recognizes shared clauses and selected owner syntax.
func (p *Parser) functionClauseStart() bool {
	if isFunctionClauseKeyword(p.current.Value) {
		return true
	}
	_, found := p.ownerCandidate(sqlext.RoutineOption)
	return found
}

// parseFunctionNotClause reads the MySQL family's NOT DETERMINISTIC.
func (p *Parser) parseFunctionNotClause() error {
	start := p.current.Start
	p.advance()
	p.skipWhitespace()
	switch {
	case p.current.MatchIdentifierValue("DETERMINISTIC"):
	default:
		return ptaherr.At(start, fmt.Errorf("unsupported CREATE FUNCTION clause: NOT %s", p.current.Value))
	}
	p.advance()
	return nil
}

// expectWords consumes a fixed sequence of keywords.
func (p *Parser) expectWords(words ...string) error {
	for _, word := range words {
		p.skipWhitespace()
		if err := p.expect(lexer.TokenIdentifier, word); err != nil {
			return err
		}
	}
	return nil
}

func (p *Parser) parseFunctionBody(function *ast.CreateFunctionNode) error {
	if err := p.expect(lexer.TokenIdentifier, "AS"); err != nil {
		return err
	}
	p.skipWhitespace()

	if p.current.Type != lexer.TokenString {
		return ptaherr.At(p.current.Start, fmt.Errorf("unsupported CREATE FUNCTION body: expected string literal after AS, got %s", p.current.Type))
	}

	body := p.current.Value
	text, ok := lexer.StringValue(body, p.stringLiteralOptions())
	if !ok {
		return ptaherr.At(p.current.Start, fmt.Errorf("unsupported CREATE FUNCTION body: %s is not a complete string literal",
			abbreviatedToken(body)))
	}
	function.SetBody(text)
	if delimiter := p.routineServices().Delimiter; delimiter != nil {
		function.RoutineBody = &ast.RoutineBody{Delimiter: delimiter(body)}
	}
	p.advance()
	return nil
}

// stringLiteralOptions are the rules this parser's lexer read its string
// literals by, for undoing them. With no dialect the lexer is the permissive
// one, which takes a backslash in a string as an escape.
func (p *Parser) stringLiteralOptions() lexer.Options {
	options := lexerOptions(p.dialect)
	if p.dialect == "" {
		options.BackslashEscapes = true
	}
	return options
}

func (p *Parser) parseFunctionReturnBody(function *ast.CreateFunctionNode) error {
	if err := p.expect(lexer.TokenIdentifier, "RETURN"); err != nil {
		return err
	}
	p.skipWhitespace()

	var body []lexer.Token
	for !p.isAtEnd() && p.current.Type != lexer.TokenSemicolon {
		if err := p.checkTimeout(); err != nil {
			return err
		}

		body = append(body, p.current)
		p.advance()
	}

	function.SetReturnBody(lexer.SourceText(body))
	return nil
}

func (p *Parser) parseFunctionBeginBody(function *ast.CreateFunctionNode) (bool, error) {
	body, atomic, err := p.collectFunctionBeginBody()
	if err != nil {
		return false, err
	}
	if atomic {
		function.SetAtomicBody(body)
		return false, nil
	}
	return true, nil
}

func (p *Parser) collectFunctionBeginBody() (string, bool, error) {
	if err := p.expect(lexer.TokenIdentifier, "BEGIN"); err != nil {
		return "", false, err
	}

	var body strings.Builder
	body.WriteString("BEGIN")

	p.skipWhitespace()
	atomic := false
	if p.current.MatchIdentifierValue("ATOMIC") {
		atomic = true
		body.WriteString(" ATOMIC")
		p.advance()
	}

	blocks := compound.NewBlocks()
	blocks.Word("BEGIN")
	if atomic {
		blocks.Word("ATOMIC")
	}
	for !p.isAtEnd() {
		if err := p.checkTimeout(); err != nil {
			return "", false, err
		}

		blocks.Token(p.current)
		body.WriteString(p.current.Value)
		p.advance()
		if blocks.Depth() == 0 {
			return strings.TrimSpace(body.String()), atomic, nil
		}
	}

	return "", false, ptaherr.At(p.current.Start, fmt.Errorf("unterminated SQL function body"))
}

func (p *Parser) rawStatement(start int) string {
	end := p.previous.End
	if p.current.Type == lexer.TokenSemicolon {
		end = p.current.End
	}
	return p.rawStatementFragment(start, end)
}

func (p *Parser) rawStatementFragment(start, end int) string {
	if start < 0 || start > end || end > len(p.input) {
		return ""
	}
	return strings.TrimSpace(p.input[start:end])
}

func (p *Parser) parseFunctionLanguage(function *ast.CreateFunctionNode) error {
	if err := p.expect(lexer.TokenIdentifier, "LANGUAGE"); err != nil {
		return err
	}
	p.skipWhitespace()

	if parse := p.routineServices().QuotedLanguage; parse != nil {
		if name, ok := parse(p.current, p.stringLiteralOptions()); ok {
			function.SetLanguage(name)
			p.advance()
			return nil
		}
	}
	language, err := p.expectIdentifier()
	if err != nil {
		return fmt.Errorf("expected function language: %w", err)
	}
	function.SetLanguage(language)
	return nil
}

func (p *Parser) parseFunctionSecurity(function *ast.CreateFunctionNode) error {
	if err := p.expect(lexer.TokenIdentifier, "SECURITY"); err != nil {
		return err
	}
	p.skipWhitespace()

	security, err := p.expectIdentifier()
	if err != nil {
		return fmt.Errorf("expected function security mode: %w", err)
	}
	function.SetSecurity(strings.ToUpper(security))
	return nil
}

// parseFunctionSetting reads one `SET` clause of a routine header.
//
// Three spellings mean two different things. `SET name = value` and `SET name TO value`
// both set the value, and a catalog reports one spelling for both, so both are
// recorded as `name=value`. `SET name FROM CURRENT` keeps its own words,
// because the server resolves it at definition time and no declared form can
// equal what the catalog reports back (stokaro/ptah#2356).
//
// A value runs to the end of the clause rather than to the first token: a
// search_path is a comma-separated list, and `pg_catalog, pg_temp` is one
// value.
func (p *Parser) parseFunctionSetting(function *ast.CreateFunctionNode) error {
	if err := p.expect(lexer.TokenIdentifier, "SET"); err != nil {
		return err
	}
	p.skipWhitespace()

	parts, err := p.parseIdentifierParts("a routine setting name")
	if err != nil {
		return err
	}
	for i, part := range parts {
		if strings.HasPrefix(part, `"`) {
			parts[i] = sqlident.UnquoteDoubleQuoted(part)
		}
	}
	name := strings.Join(parts, ".")
	p.skipWhitespace()

	if p.current.Type == lexer.TokenIdentifier && strings.EqualFold(p.current.Value, "FROM") {
		p.advance()
		p.skipWhitespace()
		if err := p.expect(lexer.TokenIdentifier, "CURRENT"); err != nil {
			return fmt.Errorf("expected CURRENT after FROM in a routine setting: %w", err)
		}
		function.AddSetting(name + " FROM CURRENT")
		return nil
	}

	switch {
	case p.current.Type == lexer.TokenOperator && p.current.Value == "=":
		p.advance()
	case p.current.Type == lexer.TokenIdentifier && strings.EqualFold(p.current.Value, "TO"):
		p.advance()
	default:
		return ptaherr.At(p.current.Start, fmt.Errorf("expected =, TO or FROM CURRENT in the %s routine setting",
			name))
	}
	p.skipWhitespace()

	value := p.readRoutineSettingValue()
	if value == "" {
		return fmt.Errorf("expected a value for the %s routine setting", name)
	}
	function.AddSetting(name + "=" + value)
	return nil
}

// readRoutineSettingValue consumes a setting's value, which ends where the next
// header clause begins.
func (p *Parser) readRoutineSettingValue() string {
	var parts []string
	for p.current.Type != lexer.TokenEOF {
		if p.current.Type == lexer.TokenSemicolon {
			break
		}
		if p.current.Type == lexer.TokenIdentifier && routinebuiltin.EndsSetting(p.current.Value) {
			break
		}
		if p.current.Type != lexer.TokenWhitespace && !p.current.IsLineComment() {
			parts = append(parts, p.current.Value)
		}
		p.advance()
	}
	return strings.Join(parts, "")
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

func (p *Parser) parseCreateViewNode() (*ast.CreateViewNode, error) {
	if err := p.expect(lexer.TokenIdentifier, "VIEW"); err != nil {
		return nil, err
	}
	p.skipWhitespace()

	ifNotExists, err := p.parseCreateViewIfNotExists()
	if err != nil {
		return nil, err
	}
	viewName, err := p.parseCreatedName("view name", pathRelation)
	if err != nil {
		return nil, err
	}
	p.skipWhitespace()

	view := ast.NewCreateView(viewName)
	p.claimTypedViewColumns(view)
	columns, err := p.parseViewColumnAliases()
	if err != nil {
		return nil, err
	}
	options, err := p.parseRelationOptions("view")
	if err != nil {
		return nil, err
	}
	attributes, err := p.parseViewAttributes()
	if err != nil {
		return nil, err
	}
	p.claimOwnerViewClauses(sqlext.PlainViewClause, "view", viewName, &view.Facets)
	security := ""
	if p.current.MatchIdentifierValue("SQL") && p.nextIsWord("SECURITY") {
		if p.target.known {
			return nil, ptaherr.At(p.current.Start, fmt.Errorf("unsupported CREATE VIEW clause: SQL SECURITY"))
		}
		p.advance()
		p.skipWhitespace()
		if err := p.expect(lexer.TokenIdentifier, "SECURITY"); err != nil {
			return nil, err
		}
		p.skipWhitespace()
		security = strings.ToUpper(p.current.Value)
		if p.current.Type != lexer.TokenIdentifier || (security != "DEFINER" && security != "INVOKER") {
			return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected DEFINER or INVOKER after SQL SECURITY, got %s", p.current.Value))
		}
		p.advance()
		p.skipWhitespace()
	}

	if err := p.expect(lexer.TokenIdentifier, "AS"); err != nil {
		return nil, fmt.Errorf("expected AS after view name: %w", err)
	}

	bodyStart := p.current.Start
	body, withCheck, local := p.collectViewBody()
	if body == "" {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected view body after AS"))
	}
	if body, err = p.bodyOnPath(bodyStart, body); err != nil {
		return nil, err
	}

	// A catalog keeps `CREATE VIEW v (a, b) AS SELECT x, y` as `SELECT x AS a,
	// y AS b`, so the names are folded into the body here
	// (stokaro/ptah#3172).
	body, err = viewcolumns.WithAliases(body, p.dialect, columns)
	if err != nil {
		return nil, fmt.Errorf("view %s: %w", viewName, err)
	}

	view.SetBody(body).SetWithCheck(withCheck)
	view.IfNotExists = ifNotExists
	view.LocalCheck = local
	view.Options = options
	view.Attributes = attributes
	view.Security = security
	return view, nil
}

// viewAttributeWords are the words a WITH clause before a view's AS may hold
// where no target is known: SQL Server's, which no other engine writes there.
var viewAttributeWords = []string{"SCHEMABINDING", "VIEW_METADATA"}

// parseViewAttributes reads the WITH clause T-SQL writes before a view's AS,
// `WITH SCHEMABINDING, VIEW_METADATA`, into the words it holds, upper case
// and in the order written, and returns nil where no such clause stands. A
// WITH followed by a parenthesis is the PostgreSQL family's option list,
// which [Parser.parseRelationOptions] reads. A word the target's grammar does
// not list ([descriptor.StatementGrammar.ViewAttributes]) is refused, as is
// the clause on a target that lists none.
func (p *Parser) parseViewAttributes() ([]string, error) {
	if !p.current.MatchIdentifierValue("WITH") {
		return nil, nil
	}
	if next := p.peekSignificantToken(); next.MatchOperatorValue("(") {
		return nil, nil
	}
	allowed := viewAttributeWords
	if p.target.known {
		allowed = p.target.grammar.Statements.ViewAttributes
	}
	start := p.current.Start
	p.advance()
	var attributes []string
	for {
		p.skipWhitespace()
		word := strings.ToUpper(p.current.Value)
		if p.current.Type != lexer.TokenIdentifier || !slices.Contains(allowed, word) {
			return nil, ptaherr.At(start, fmt.Errorf("unsupported CREATE VIEW clause: WITH %s", p.current.Value))
		}
		attributes = append(attributes, word)
		p.advance()
		p.skipWhitespace()
		if !p.current.MatchOperatorValue(",") {
			return attributes, nil
		}
		p.advance()
	}
}

// collectViewBody reads a view's query to the end of the statement and splits
// off the WITH [CASCADED | LOCAL] CHECK OPTION clause that may end it, which
// it reports with its level. The clause is not part of the query: the server
// stores it apart from the body (information_schema.views.check_option), so a
// body that kept it would never match the body the server reports.
//
// On a dialect with batches the statement also ends at the batch separator
// line, as a T-SQL client ends it: SQL Server's tools write `CREATE VIEW v AS
// SELECT id FROM t` and `GO` with no semicolon between them, and the server
// receives the view without the GO. A body that kept the separator never
// matches the body the server reports, so every plan creates the view again.
func (p *Parser) collectViewBody() (body string, withCheck, local bool) {
	var tokens []lexer.Token
	for !p.atStatementEnd() {
		tokens = append(tokens, p.current)
		p.advance()
	}
	end, withCheck, local := viewcheck.Trailing(tokens)
	var text strings.Builder
	for _, token := range tokens[:end] {
		text.WriteString(token.Value)
	}
	return strings.TrimSpace(text.String()), withCheck, local
}

// parseRelationOptions reads the option list PostgreSQL takes between a view's
// name and AS: WITH (name [= value] [, ...]). It reads nothing and returns nil
// unless the current token is WITH and the next one opens a parenthesis, so a
// WITH that opens another clause is left to its own reader.
//
// Each option comes back as written, `name=value` or a bare name, with a
// string literal still in its quotes; the SQL frontend normalizes them. label
// names the object in an error.
func (p *Parser) parseRelationOptions(label string) ([]string, error) {
	if !p.current.MatchIdentifierValue("WITH") {
		return nil, nil
	}
	if next := p.peekSignificantToken(); !next.MatchOperatorValue("(") {
		return nil, nil
	}
	p.advance()
	p.skipWhitespace()
	p.advance()

	var options []string
	for {
		p.skipWhitespace()
		option, err := p.parseRelationOption(label)
		if err != nil {
			return nil, err
		}
		options = append(options, option)
		p.skipWhitespace()
		switch {
		case p.current.MatchOperatorValue(","):
			p.advance()
		case p.current.MatchOperatorValue(")"):
			p.advance()
			p.skipWhitespace()
			return options, nil
		default:
			return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected ',' or ')' in the %s options", label))
		}
	}
}

// parseRelationOption reads one option of a WITH list: its name, and the value
// after an equals sign where it has one. A double-quoted name is read without
// its quotes.
func (p *Parser) parseRelationOption(label string) (string, error) {
	name := p.collectRelationOptionPart(endsRelationOptionName)
	if len(name) > 1 && strings.HasPrefix(name, `"`) && strings.HasSuffix(name, `"`) {
		name = strings.ReplaceAll(name[1:len(name)-1], `""`, `"`)
	}
	if name == "" {
		return "", ptaherr.At(p.current.Start, fmt.Errorf("expected an option name in the %s options", label))
	}
	p.skipWhitespace()
	if !p.current.MatchOperatorValue("=") {
		return name, nil
	}
	p.advance()
	p.skipWhitespace()
	value := p.collectRelationOptionPart(endsRelationOption)
	if value == "" {
		return "", ptaherr.At(p.current.Start, fmt.Errorf("expected a value after %s= in the %s options", name, label))
	}
	return name + "=" + value, nil
}

// endsRelationOption reports whether token ends an option of a WITH list.
func endsRelationOption(token *lexer.Token) bool {
	return token.MatchOperatorValue(",") || token.MatchOperatorValue(")")
}

// endsRelationOptionName reports whether token ends an option's name: the end
// of the option, or the equals sign before its value.
func endsRelationOptionName(token *lexer.Token) bool {
	return endsRelationOption(token) || token.MatchOperatorValue("=")
}

// collectRelationOptionPart joins the tokens up to the one ends answers true
// for, leaving out whitespace and comments. A value is several tokens where it
// is a negative number, `-` and `1`, or a string literal with a doubled quote,
// which the lexer reads as two adjacent literals.
func (p *Parser) collectRelationOptionPart(ends func(*lexer.Token) bool) string {
	var part strings.Builder
	for !p.isAtEnd() && p.current.Type != lexer.TokenSemicolon {
		if ends(&p.current) {
			break
		}
		if p.current.Type != lexer.TokenWhitespace && p.current.Type != lexer.TokenComment {
			part.WriteString(p.current.Value)
		}
		p.advance()
	}
	return part.String()
}

// A type after the first column name belongs to the target's grammar.
// Leave untyped aliases to the common path that folds them into the body.
func (p *Parser) claimTypedViewColumns(view *ast.CreateViewNode) {
	if !p.current.MatchOperatorValue("(") {
		return
	}
	scan := p.scanAhead()
	scan.next() // (
	scan.next() // name
	if after := scan.next(); !after.MatchOperatorValue(",") && !after.MatchOperatorValue(")") {
		p.claimOwnerViewClauses(sqlext.PlainViewClause, "view", view.Name, &view.Facets)
	}
}

// parseViewColumnAliases reads the optional column name list that follows a
// view name, or returns nil when the view has none.
func (p *Parser) parseViewColumnAliases() ([]string, error) {
	if !p.current.MatchOperatorValue("(") {
		return nil, nil
	}
	p.advance()

	var names []string
	for {
		p.skipWhitespace()
		name, err := p.expectIdentifier()
		if err != nil {
			return nil, fmt.Errorf("expected view column name: %w", err)
		}
		names = append(names, name)
		p.skipWhitespace()

		if p.current.MatchOperatorValue(",") {
			p.advance()
			continue
		}
		if p.current.MatchOperatorValue(")") {
			p.advance()
			p.skipWhitespace()
			return names, nil
		}
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected ',' or ')' in view column list"))
	}
}

func (p *Parser) collectStatementBody() string {
	var body strings.Builder
	for !p.atStatementEnd() {
		body.WriteString(p.current.Value)
		p.advance()
	}
	return strings.TrimSpace(body.String())
}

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
	if p.atTableQuery() {
		if err := p.parseCreateTableSelectBody(table); err != nil {
			return false, err
		}
		return true, nil
	}
	if !p.current.MatchOperatorValue("(") && p.current.Type == lexer.TokenIdentifier {
		if err := p.parseTableOptions(table); err != nil {
			return false, err
		}
		p.skipWhitespace()
		if p.atTableQuery() {
			if err := p.parseCreateTableSelectBody(table); err != nil {
				return false, err
			}
			return true, nil
		}
	}

	return false, nil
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

func (p *Parser) handleNotNull(column *ast.ColumnNode) error {
	if p.nullColumn == column && p.target.grammar.Columns.RejectNullConflict {
		return ptaherr.At(p.current.Start, fmt.Errorf("column %s declares both NULL and NOT NULL", column.Name))
	}
	p.notNullColumn = column
	// Handle NOT NULL
	p.advance()
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "NULL"); err != nil {
		return fmt.Errorf("expected NULL after NOT: %w", err)
	}
	column.SetNotNull()
	column.ExplicitNull = false
	return nil
}

func (p *Parser) handleNull(column *ast.ColumnNode) error {
	if p.notNullColumn == column {
		switch {
		case p.target.grammar.Columns.RejectNullConflict:
			return ptaherr.At(p.current.Start, fmt.Errorf("column %s declares both NULL and NOT NULL", column.Name))
		case p.target.grammar.Columns.NotNullWins:
			p.advance()
			return nil
		}
	}
	// Explicit NULL (default behavior)
	if p.identityColumn == column {
		return identityNullError(p.current.Start)
	}
	p.advance()
	column.Nullable = true
	column.ExplicitNull = true
	p.nullColumn = column
	return nil
}

// identityNullError refuses NULL on a column with an IDENTITY property, which
// is NOT NULL whatever the definition says.
func identityNullError(position int) error {
	return ptaherr.At(position, fmt.Errorf("an IDENTITY column is NOT NULL, and SQL Server 2025 answers Msg 8147 to NULL on one"))
}

func (p *Parser) handlePrimaryKey(column *ast.ColumnNode) error {
	// Handle PRIMARY KEY
	p.advance()
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "KEY"); err != nil {
		return fmt.Errorf("expected KEY after PRIMARY: %w", err)
	}
	column.SetPrimary()
	return nil
}

func (p *Parser) handleAutoIncrement(column *ast.ColumnNode) {
	// Handle AUTO_INCREMENT / AUTOINCREMENT
	p.advance()
	column.SetAutoIncrement()
}

// handleIdentityProperty reads T-SQL's IDENTITY property, `IDENTITY [(seed,
// increment)]`, which is how `ptah db read` describes a SQL Server identity
// column. The pair is written whole or not at all, and each value is an
// integer with an optional sign: measured on SQL Server 2025, IDENTITY(1) and
// IDENTITY(0x10, 1) are Msg 102 and IDENTITY(1.0, 1) is Msg 2752. A bare
// IDENTITY leaves the start and the increment unset, which the renderer writes
// as IDENTITY(1,1), the pair the server records for it.
//
// The column is NOT NULL, as the server records an identity column whether or
// not the definition says so. Read as nullable, a column the definition left
// without NOT NULL would be planned as `ALTER COLUMN ... NULL`, which the
// server refuses with Msg 8147; and so is an explicit NULL, which is refused
// here.
//
// A dialect whose grammar has no IDENTITY property refuses the word as any
// column attribute the parser does not read.
func (p *Parser) handleIdentityProperty(column *ast.ColumnNode) error {
	if p.target.known && !p.target.grammar.Columns.IdentityProperty {
		return ptaherr.At(p.current.Start, fmt.Errorf("unsupported column attribute: IDENTITY"))
	}
	if p.nullColumn == column {
		return identityNullError(p.current.Start)
	}
	p.identityColumn = column
	column.SetNotNull()
	p.advance()
	p.skipWhitespace()
	if !p.current.MatchOperatorValue("(") {
		column.SetIdentity("", "", "")
		return nil
	}
	p.advance()
	seed, err := p.identityPropertyValue("seed")
	if err != nil {
		return err
	}
	if err := p.expect(lexer.TokenOperator, ","); err != nil {
		return fmt.Errorf("IDENTITY takes a seed and an increment: %w", err)
	}
	increment, err := p.identityPropertyValue("increment")
	if err != nil {
		return err
	}
	if err := p.expect(lexer.TokenOperator, ")"); err != nil {
		return fmt.Errorf("expected ')' after the IDENTITY increment: %w", err)
	}
	column.SetIdentity("", seed, increment)
	return nil
}

// identityPropertyValue reads one value of an IDENTITY pair, an integer with
// an optional sign, in the spelling the server records: a plus sign is
// dropped, as IDENTITY(+3, +4) is recorded as 3 and 4.
func (p *Parser) identityPropertyValue(name string) (string, error) {
	p.skipWhitespace()
	sign := ""
	if p.current.MatchOperatorValue("-") || p.current.MatchOperatorValue("+") {
		sign = strings.TrimPrefix(p.current.Value, "+")
		p.advance()
		p.skipWhitespace()
	}
	value := p.current.Value
	if p.current.Type != lexer.TokenIdentifier || value == "" || strings.Trim(value, "0123456789") != "" {
		return "", ptaherr.At(p.current.Start, fmt.Errorf("expected the IDENTITY %s as an integer: got %q", name, value))
	}
	p.advance()
	return sign + value, nil
}

// handleDefault reads a column's DEFAULT clause.
//
// A column has one default, so a second DEFAULT on the same column is
// refused. The engines do not agree on what it means: PostgreSQL 18 refuses
// `a int DEFAULT 1 DEFAULT 3` with "multiple default values specified", and
// SQLite 3 keeps the last one and inserts 3. Read either way, one of the two
// values the author wrote is lost without a word.
func (p *Parser) handleDefault(column *ast.ColumnNode) error {
	if _, computed := p.computedKind(column.GeneratedKind); !computed && (column.GeneratedExpression != "" || column.IdentityGeneration != "") {
		return ptaherr.At(p.current.Start, fmt.Errorf("column %s declares both DEFAULT and a generation clause", column.Name))
	}
	if column.Default != nil {
		return ptaherr.At(p.current.Start, fmt.Errorf(
			"column %s carries a second DEFAULT: a column has one default; remove one of them", column.Name))
	}
	if _, computed := p.computedKind(column.GeneratedKind); computed {
		return ptaherr.At(p.current.Start, fmt.Errorf(
			"column %s carries a second value: it takes one of DEFAULT and %s; remove one of them",
			column.Name, computedKeywords(p.target.grammar.Columns.ComputedKinds)))
	}
	p.advance()
	p.skipWhitespace()
	start := p.current.Start
	defaultValue, err := p.parseDefaultValue()
	if err != nil {
		return fmt.Errorf("expected default value: %w", err)
	}
	if err := p.refuseRelativeTimeDefault(column, defaultValue, start); err != nil {
		return err
	}
	if defaultValue.Expression != "" {
		column.SetDefaultExpression(defaultValue.Expression)
	} else {
		column.SetDefault(defaultValue.Value)
	}

	return nil
}

// handleColumnCheck reads a CHECK written on a column, under name when the
// column wrote `CONSTRAINT name` in front of it.
//
// The model keeps one CHECK on a column, and a column may carry several:
// PostgreSQL 18.6 creates two constraints for `a int CHECK (a > 0) CHECK (a <
// 10)`, named `h2_a_check` and `h2_a_check1`. The first stays on the column.
// Each later one is read as the table-level CHECK it is equivalent to, which is
// where a renderer writes it back. Kept on the column, the second would replace
// the first, and a comparison against the database the same file built would
// plan the first for DROP.
//
// A column ALTER TABLE adds or modifies has no table body to carry a second
// CHECK, so one there is refused rather than dropped. MariaDB refuses the second
// CHECK on any column: measured on 11.8.9, `a int CHECK (a > 0) CHECK (a < 10)`
// is ERROR 1064, and a MariaDB document is refused the same way. MySQL 8.4.11
// numbers the two `_chk_1` and `_chk_2`.
func (p *Parser) handleColumnCheck(table *ast.CreateTableNode, column *ast.ColumnNode, name string) error {
	position := p.current.Start
	p.advance()
	p.skipWhitespace()
	checkExpr, err := p.parseCheckExpressionOnPath()
	if err != nil {
		return fmt.Errorf("expected check expression: %w", err)
	}
	if table != nil {
		p.columnChecks = append(p.columnChecks, columnCheck{column: column.Name, expression: checkExpr, position: position})
	}
	if column.Check == "" {
		column.SetCheck(checkExpr)
		column.SetCheckName(name)
		return nil
	}
	if refusal := p.target.grammar.Columns.SecondCheckRefusal; refusal != "" {
		return ptaherr.At(position, fmt.Errorf("column %s carries a second CHECK: %s", column.Name, refusal))
	}
	if table == nil {
		return ptaherr.At(position, fmt.Errorf(
			"column %s carries a second CHECK: a column added or modified by ALTER TABLE "+
				"keeps one CHECK; add the next with ALTER TABLE ... ADD CHECK",
			column.Name))
	}
	table.AddConstraint(&ast.ConstraintNode{Type: ast.CheckConstraint, Name: name, Expression: checkExpr})
	// CockroachDB names a column's CHECKs after the table's, so the element
	// keeps the column that wrote it.
	table.Elements[len(table.Elements)-1].OfColumn = column
	return nil
}

// refuseColumnReferences refuses a column-level REFERENCES clause where the
// dialect's descriptor refuses it, as the mysql dialect's does, and answers nil
// for every other dialect.
//
// What MySQL builds from the clause depends on the server version, and the
// reader does not know the version: internal/sqlschema reads a SQL schema file
// with its dialect alone, and neither --server-version nor the version of a
// connected database reaches it. Measured after `CREATE TABLE p (id int
// PRIMARY KEY)`:
//
//	                                         MySQL 8.4.11     MySQL 9.7.2, 26.7.0
//	CREATE TABLE c (a int REFERENCES p(id))  nothing built    foreign key c_ibfk_1, index a
//	ALTER TABLE c ADD COLUMN a int           nothing built    foreign key c_ibfk_1, index a
//	  REFERENCES p(id)
//
// Read as a foreign key, the clause adds a relationship an 8.4 source never
// had, and rendering the model back emits an ALTER TABLE ... ADD CONSTRAINT
// for it (stokaro/ptah#2791). Read as nothing, it drops a key 9.7 and 26.7
// build. Either reading is wrong on one of the lines Ptah certifies, so the
// clause is refused, and the message says what each line does (stokaro/ptah#3760).
// A table-level FOREIGN KEY builds the same key on every line.
//
// The named spelling, `a INT CONSTRAINT f REFERENCES parents(id)`, does not
// reach this refusal: every line answers ERROR 1064 to it, and
// refuseMySQLColumnConstraint refuses it with every other column kind MySQL
// takes no name before.
//
// MariaDB is deliberately not gated. Measured on MariaDB 10.11.19, 11.8.9 and
// 12.3.3, both spellings are enforced there and both build a backing index,
// so on that engine the clause means what Ptah reads it to mean.
//
// A parse with no dialect is not gated either, for the reason
// parseFunctionalKeyPart states in reverse: this syntax is not one engine's
// alone, so a dialect-neutral document carrying it is not yet wrong. The
// refusal belongs to the target that would be misread, and only the MySQL
// reader knows it is that target.
//
// The returned error satisfies errors.Is(err, [ptaherr.ErrUnsupportedFeature])
// and errors.As against *[ptaherr.CapabilityError].
func (p *Parser) refuseColumnReferences() error {
	refusal := p.target.grammar.Columns.ReferencesRefusal
	if refusal == "" {
		return nil
	}
	return ptaherr.At(p.current.Start, &ptaherr.CapabilityError{
		Dialect: p.dialect,
		Feature: "column-level REFERENCES without a server version",
		Err:     ptaherr.ErrUnsupportedFeature,
		Message: "a column-level REFERENCES clause: " + refusal,
	})
}

// refuseModifyReferences refuses a REFERENCES clause in the column definition
// of an ALTER TABLE ... MODIFY where the dialect's MODIFY takes none, as the
// MySQL family's takes none, and answers nil everywhere else.
//
// Measured on MySQL 8.4.11, 9.7.2 and 26.7.0 and on MariaDB 10.11.19, 11.8.9
// and 12.3.3, after `CREATE TABLE c (id int, a int)`: `ALTER TABLE c MODIFY a
// int REFERENCES p(id)` answers ERROR 1064 on every line, and so does MODIFY
// COLUMN, while ADD COLUMN takes the same clause. Read, the clause gives the
// column a foreign key: against a MariaDB database, `ptah schema apply` planned
// ADD CONSTRAINT fk_c_a for a file the server refuses to run (stokaro/ptah#3759).
//
// The spellings with CONSTRAINT in front are refuseMySQLColumnConstraint's,
// which knows what each engine takes CONSTRAINT before in a MODIFY.
func (p *Parser) refuseModifyReferences() error {
	if !p.target.grammar.Columns.ModifyRefusesReferences || !p.modifyColumn {
		return nil
	}
	return ptaherr.At(p.current.Start, fmt.Errorf(
		"REFERENCES in ALTER TABLE ... MODIFY: %s takes no REFERENCES clause in a "+
			"MODIFY column definition, and answers ERROR 1064 (42000) to one; add the key with "+
			"ALTER TABLE ... ADD FOREIGN KEY", p.dialect))
}

func (p *Parser) handleReferences(table *ast.CreateTableNode, column *ast.ColumnNode, name string) error {
	position := p.current.Start
	// Handle REFERENCES
	p.advance()
	at := p.current.Start
	fkRef, err := p.parseForeignKeyReference([]string{column.Name}, nil)
	if err != nil {
		return fmt.Errorf("expected foreign key reference: %w", err)
	}
	if fkRef.Period {
		return ptaherr.At(at, errPeriodOnColumn)
	}

	if column.ForeignKey == nil {
		fkRef.Name = name
		column.ForeignKey = fkRef
		return nil
	}
	if table == nil {
		return ptaherr.At(position, fmt.Errorf("column %s carries a second REFERENCES clause: add the next key with ALTER TABLE ... ADD FOREIGN KEY", column.Name))
	}
	// Keep the first key on the column. Additional keys have their own
	// names, referential actions and deferral clauses.
	table.AddConstraint(&ast.ConstraintNode{
		Type: ast.ForeignKeyConstraint, Name: name, Columns: []string{column.Name}, Reference: fkRef, Facets: fkRef.Facets,
	})
	fkRef.Facets = schemaext.Facets{}
	table.Elements[len(table.Elements)-1].OfColumn = column
	return nil
}

func (p *Parser) handleAs(column *ast.ColumnNode) error {
	if err := p.checkGeneration(column); err != nil {
		return err
	}
	// Handle AS (for generated columns)
	// Handle MySQL/MariaDB virtual columns (AS (expression) STORED)
	p.advance()
	p.skipWhitespace()

	expression, err := p.readGenerationExpression()
	if err != nil {
		return err
	}

	generatedKind := ""
	p.skipWhitespace()
	if p.current.Type == lexer.TokenIdentifier {
		storageType := strings.ToUpper(p.current.Value)
		if storageType == "STORED" || storageType == "VIRTUAL" ||
			(storageType == "PERSISTED" && p.target.grammar.Columns.PersistedComputedColumns) {
			generatedKind = storageType
			p.advance()
		}
	}
	// T-SQL's bare AS (expr) is computed on read. Read with no kind, it would
	// take the target's default, which on SQL Server is PERSISTED, and a file
	// describing a computed column would build a stored one.
	if generatedKind == "" && p.target.grammar.Columns.PersistedComputedColumns {
		generatedKind = "VIRTUAL"
	}

	generated, err := p.expressionOnPath(expression)
	if err != nil {
		return ptaherr.At(p.current.Start, err)
	}
	column.SetGenerated(generated, generatedKind)
	return nil
}

// readGenerationExpression reads the parenthesized expression of a generated
// column, and returns it without its parentheses.
func (p *Parser) readGenerationExpression() (string, error) {
	p.skipWhitespace()
	open := p.current.Start
	if err := p.expect(lexer.TokenOperator, "("); err != nil {
		return "", fmt.Errorf("expected '(' for generated expression: %w", err)
	}
	tokens, err := p.readGroup(open, "generation expression")
	if err != nil {
		return "", err
	}
	return tokenValues(tokens), nil
}

func (p *Parser) checkGeneration(column *ast.ColumnNode) error {
	if column.Default != nil || column.GeneratedExpression != "" || column.IdentityGeneration != "" {
		return ptaherr.At(p.current.Start, fmt.Errorf("column %s already has a default or generation clause", column.Name))
	}
	return nil
}

func (p *Parser) handleGenerated(column *ast.ColumnNode) error {
	if err := p.checkGeneration(column); err != nil {
		return err
	}
	p.advance()
	p.skipWhitespace()

	switch strings.ToUpper(p.current.Value) {
	case "BY":
		p.advance()
		if err := p.expect(lexer.TokenIdentifier, "DEFAULT"); err != nil {
			return fmt.Errorf("expected DEFAULT after GENERATED BY: %w", err)
		}
		if err := p.expect(lexer.TokenIdentifier, "AS"); err != nil {
			return fmt.Errorf("expected AS after GENERATED BY DEFAULT: %w", err)
		}
		return p.handleGeneratedIdentity(column, "BY_DEFAULT")
	case "ALWAYS":
		p.advance()
	default:
		return ptaherr.At(p.current.Start, fmt.Errorf("expected ALWAYS or BY after GENERATED: got %q", p.current.Value))
	}

	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "AS"); err != nil {
		return fmt.Errorf("expected AS after ALWAYS: %w", err)
	}
	p.skipWhitespace()
	if p.current.Type == lexer.TokenIdentifier && strings.EqualFold(p.current.Value, "IDENTITY") {
		return p.handleGeneratedIdentity(column, "ALWAYS")
	}
	if p.target.grammar.Routines.Body == descriptor.RoutineTransactSQL && p.current.MatchIdentifierValue("ROW") {
		return p.readRowBoundary(column)
	}

	expression, err := p.readGenerationExpression()
	if err != nil {
		return err
	}

	// STORED and VIRTUAL both, the way handleAs above already reads them.
	//
	// The two paths took different keyword sets until Oracle rendered the one
	// this path did not know: `GENERATED ALWAYS AS ("size" * 2) VIRTUAL` is
	// what an Oracle virtual column is, and reading Ptah's own rendered file
	// back answered `unsupported column attribute: VIRTUAL`. Every fixture
	// reached the other path, where VIRTUAL has always been accepted, so the
	// asymmetry cost nothing until a renderer produced the spelling that
	// separates them (stokaro/ptah#1875).
	generatedKind := ""
	p.skipWhitespace()
	if p.current.Type == lexer.TokenIdentifier {
		storageType := strings.ToUpper(p.current.Value)
		if storageType == "STORED" || storageType == "VIRTUAL" {
			generatedKind = storageType
			p.advance()
		}
	}

	generated, err := p.expressionOnPath(expression)
	if err != nil {
		return ptaherr.At(p.current.Start, err)
	}
	column.SetGenerated(generated, generatedKind)

	return nil
}

func (p *Parser) handleGeneratedIdentity(column *ast.ColumnNode, generation string) error {
	if err := p.expect(lexer.TokenIdentifier, "IDENTITY"); err != nil {
		return fmt.Errorf("expected IDENTITY after GENERATED AS: %w", err)
	}
	read, err := p.parseGeneratedIdentityOptions()
	if err != nil {
		return err
	}
	column.SetIdentity(generation, read.start, read.increment)
	column.SetIdentityOptions(read.options)
	return nil
}

// generatedIdentity is what the parenthesized list after IDENTITY states:
// START and INCREMENT, and the list as written.
type generatedIdentity struct {
	start, increment, options string
}

func (p *Parser) parseGeneratedIdentityOptions() (generatedIdentity, error) {
	var read generatedIdentity
	p.skipWhitespace()
	if p.current.Type != lexer.TokenOperator || p.current.Value != "(" {
		return read, nil
	}
	open := p.current.Start
	optionsStart := p.current.End
	p.advance()
	for !p.endsGroups() {
		p.skipWhitespace()
		if p.current.Type == lexer.TokenOperator && p.current.Value == ")" {
			read.options = strings.TrimSpace(p.input[optionsStart:p.current.Start])
			p.advance()
			return read, nil
		}
		if p.current.Type != lexer.TokenIdentifier {
			p.advance()
			continue
		}

		switch strings.ToUpper(p.current.Value) {
		case "START":
			read.start = p.parseIdentityOptionValue("WITH")
		case "INCREMENT":
			read.increment = p.parseIdentityOptionValue("BY")
		default:
			p.advance()
		}
	}
	return generatedIdentity{}, unterminatedGroup(open, "identity option list")
}

func (p *Parser) parseIdentityOptionValue(optionalKeyword string) string {
	p.advance()
	p.skipWhitespace()
	if p.current.Type == lexer.TokenIdentifier && strings.EqualFold(p.current.Value, optionalKeyword) {
		p.advance()
		p.skipWhitespace()
	}
	if p.endsGroups() || p.current.Type == lexer.TokenOperator && p.current.Value == ")" {
		return ""
	}
	value := p.current.Value
	p.advance()
	if value == "-" || value == "+" {
		p.skipWhitespace()
	}
	if (value == "-" || value == "+") && p.current.Type == lexer.TokenIdentifier {
		value += p.current.Value
		p.advance()
	}
	return value
}

func (p *Parser) handleCollate(column *ast.ColumnNode) error {
	// Handle PostgreSQL/MySQL COLLATE
	p.advance()
	p.skipWhitespace()

	if p.target.qualifiedCollations {
		return p.readCollationName(column)
	}
	if p.target.collations {
		name, ok := collatedkey.CollationName(p.current)
		if !ok {
			return ptaherr.At(p.current.Start, fmt.Errorf("expected collation name: %q is not a name", p.current.Value))
		}
		p.advance()
		column.Collate = name
		return nil
	}
	var collation string
	switch p.current.Type {
	case lexer.TokenString:
		// Quoted collation name like "C"
		collation = p.current.Value
		p.advance()
	case lexer.TokenIdentifier:
		// Unquoted collation name
		collation = p.current.Value
		p.advance()
	default:
		return ptaherr.At(p.current.Start, fmt.Errorf("expected collation name: got %s", p.current.Type))
	}

	column.Collate = collation

	return nil
}

// readCollationName reads the collation a column names on a dialect whose
// descriptor states Columns.Collations, as the server reads it: a name or a
// schema and a name, each an identifier, an unquoted one folded to lower case.
// A string constant names no collation there; PostgreSQL 17 answers `COLLATE
// 'C'` with a syntax error.
func (p *Parser) readCollationName(column *ast.ColumnNode) error {
	start := p.current.Start
	parts, err := p.parseIdentifierParts("collation name")
	if err != nil {
		return err
	}
	name, err := pgcollation.FromWritten(parts...)
	if err != nil {
		return ptaherr.At(start, err)
	}
	column.Collate = name.Model()
	return nil
}

// handleColumnComment reads a column's COMMENT clause as the text the server
// stores: the string constant decoded, without its keyword and quotes. A
// column that carries two keeps the last, as MySQL 8.4.11 keeps it
// (stokaro/ptah#3874).
func (p *Parser) handleColumnComment(column *ast.ColumnNode) error {
	p.advance()
	text, err := p.stringConstant("column comment")
	if err != nil {
		return err
	}
	column.SetComment(text)
	return nil
}

func (p *Parser) parseColumnConstraintsAndAttributes(table *ast.CreateTableNode, column *ast.ColumnNode) error {
	var err error
	// The constraint a deferral clause belongs to: PostgreSQL attaches one to
	// the constraint written just before it.
	last := columnClause{}
	// Whether that constraint was a CHECK, which ENFORCED may follow.
	lastCheck := false
	// What the enforcement clauses after that constraint said.
	var enforced enforcement
	p.definitions++
	for {
		// Check for timeout to prevent infinite loops
		if err := p.checkTimeout(); err != nil {
			return err
		}

		p.skipWhitespace()

		if p.current.Type != lexer.TokenIdentifier || p.atStatementEnd() || p.endsAddClause() {
			break
		}

		keyword := strings.ToUpper(p.current.Value)
		if p.columnPositionFollows(table, keyword) {
			break
		}
		if p.isColumnAttribute(keyword) {
			if err := p.parseColumnAttribute(columnClauseKind(last, lastCheck), &enforced); err != nil {
				return err
			}
			applyColumnEnforcement(table, column, last, enforced)
			continue
		}
		if p.startsColumnDeferral(keyword) {
			if err := p.parseColumnDeferral(table, column, last, &enforced); err != nil {
				return err
			}
			applyColumnEnforcement(table, column, last, enforced)
			continue
		}
		if last.key != "" && (keyword == "USING" || keyword == "WITH") {
			if err := p.refuseKeyIndexClause(last.key); err != nil {
				return err
			}
		}
		if p.claimOwnerColumnOption(column) {
			last, lastCheck, enforced = columnClause{}, false, enforcement{}
			continue
		}
		before := snapshotColumnClauses(table, column)
		checks := p.markColumnChecks(column)
		err = p.parseColumnConstraintOrAttribute(table, column, keyword)
		if err != nil {
			return err
		}
		last = before.clauseRead(table, column)
		lastCheck = p.markColumnChecks(column) != checks
		enforced = enforcement{}
	}

	return nil
}

func (p *Parser) columnPositionFollows(table *ast.CreateTableNode, keyword string) bool {
	return table == nil && p.target.grammar.Keys.Options && (keyword == "FIRST" || keyword == "AFTER")
}

func (p *Parser) startsColumnDeferral(keyword string) bool {
	return keyword == "DEFERRABLE" || keyword == "INITIALLY" || (keyword == "NOT" && p.nextIsDeferrable())
}

func (p *Parser) parseColumnConstraintOrAttribute(table *ast.CreateTableNode, column *ast.ColumnNode, keyword string) error {
	if kind, computed := p.computedKind(keyword); computed {
		return p.handleComputed(column, kind)
	}
	read, known := columnClauseReader(keyword)
	if !known {
		return ptaherr.At(p.current.Start, fmt.Errorf("unsupported column attribute: %s", keyword))
	}
	return read(p, table, column)
}

// columnClauseReader returns the reader of the column constraint or attribute
// keyword opens, and false for a word that opens none the shared grammar
// reads. [columnClauseStart] asks it too, so an owner's column option ends
// where one of these clauses begins and the two cannot disagree.
func columnClauseReader(keyword string) (func(p *Parser, table *ast.CreateTableNode, column *ast.ColumnNode) error, bool) {
	switch keyword {
	case "NOT":
		return func(p *Parser, _ *ast.CreateTableNode, column *ast.ColumnNode) error { return p.handleNotNull(column) }, true
	case "NULL":
		return func(p *Parser, _ *ast.CreateTableNode, column *ast.ColumnNode) error { return p.handleNull(column) }, true
	case "PRIMARY":
		return func(p *Parser, table *ast.CreateTableNode, column *ast.ColumnNode) error {
			return p.handlePrimaryKeyAttribute(table, column)
		}, true
	case "UNIQUE":
		return func(p *Parser, table *ast.CreateTableNode, column *ast.ColumnNode) error {
			return p.handleColumnUnique(table, column)
		}, true
	case "AUTO_INCREMENT", "AUTOINCREMENT":
		return func(p *Parser, _ *ast.CreateTableNode, column *ast.ColumnNode) error {
			p.handleAutoIncrement(column)
			return nil
		}, true
	case "IDENTITY":
		return func(p *Parser, _ *ast.CreateTableNode, column *ast.ColumnNode) error {
			return p.handleIdentityProperty(column)
		}, true
	case "DEFAULT":
		return func(p *Parser, _ *ast.CreateTableNode, column *ast.ColumnNode) error { return p.handleDefault(column) }, true
	case "CHECK":
		return func(p *Parser, table *ast.CreateTableNode, column *ast.ColumnNode) error {
			return p.handleColumnCheck(table, column, "")
		}, true
	case "CONSTRAINT":
		return func(p *Parser, table *ast.CreateTableNode, column *ast.ColumnNode) error {
			return p.handleColumnConstraint(table, column)
		}, true
	case "REFERENCES":
		return (*Parser).readColumnReferences, true
	case "AS":
		return func(p *Parser, _ *ast.CreateTableNode, column *ast.ColumnNode) error { return p.handleAs(column) }, true
	case "GENERATED":
		return func(p *Parser, _ *ast.CreateTableNode, column *ast.ColumnNode) error {
			return p.handleGenerated(column)
		}, true
	case "COLLATE":
		return func(p *Parser, _ *ast.CreateTableNode, column *ast.ColumnNode) error { return p.handleCollate(column) }, true
	case "COMMENT":
		return func(p *Parser, _ *ast.CreateTableNode, column *ast.ColumnNode) error {
			return p.handleColumnComment(column)
		}, true
	default:
		return nil, false
	}
}

// readColumnReferences reads a column's REFERENCES clause where the statement
// and the dialect take one.
func (p *Parser) readColumnReferences(table *ast.CreateTableNode, column *ast.ColumnNode) error {
	if err := p.refuseModifyReferences(); err != nil {
		return err
	}
	if err := p.refuseColumnReferences(); err != nil {
		return err
	}
	return p.handleReferences(table, column, "")
}

// columnClauseStart reports whether word opens a column constraint or
// attribute: a clause [columnClauseReader] reads, an enforcement clause, a
// deferral, or MySQL's VISIBLE and INVISIBLE. The shared grammar reads no
// column visibility and refuses the word where the clause starts, which is
// where a default written before it has to end: read into `DEFAULT 1 + 2
// INVISIBLE`, the word would become part of the default and the column would
// be visible.
func columnClauseStart(word string) bool {
	keyword := strings.ToUpper(word)
	_, known := columnClauseReader(keyword)
	switch keyword {
	case "ENFORCED", "DEFERRABLE", "INITIALLY", "VISIBLE", "INVISIBLE":
		return true
	default:
		return known
	}
}

// opensColumnClause reports whether word opens a column clause on the
// dialect being read: one [columnClauseStart] names, a computed kind the
// dialect's grammar states, or a word of its
// [descriptor.ColumnGrammar.UnreadClauses], which the column definition then
// refuses as an unsupported column attribute.
func (p *Parser) opensColumnClause(word string) bool {
	if _, computed := p.computedKind(word); computed {
		return true
	}
	if slices.ContainsFunc(p.target.grammar.Columns.UnreadClauses, func(clause string) bool {
		return strings.EqualFold(clause, word)
	}) {
		return true
	}
	return columnClauseStart(word)
}

// computedKind returns the computed kind of the dialect's grammar that word
// names, and false where it names none.
func (p *Parser) computedKind(word string) (descriptor.ComputedKind, bool) {
	for _, kind := range p.target.grammar.Columns.ComputedKinds {
		if strings.EqualFold(kind.Keyword, word) {
			return kind, true
		}
	}
	return descriptor.ComputedKind{}, false
}

// handleComputed reads a clause that gives the column a value computed from
// an expression, such as ClickHouse's `MATERIALIZED a + b * c`, into the
// column's generated kind and expression. The expression is read as a DEFAULT
// is and kept as written. A kind whose expression is optional and that is
// followed by the end of the column or by a COMMENT reads an empty expression.
//
// A column takes one such clause or one DEFAULT: measured on ClickHouse 24.10
// and 26.10, `x Int64 MATERIALIZED 1 DEFAULT 2` is a syntax error, so the
// second clause is refused here too.
func (p *Parser) handleComputed(column *ast.ColumnNode, kind descriptor.ComputedKind) error {
	if column.Default != nil || column.GeneratedKind != "" || column.GeneratedExpression != "" {
		return ptaherr.At(p.current.Start, fmt.Errorf(
			"column %s carries a second value: it takes one of DEFAULT and %s; remove one of them",
			column.Name, computedKeywords(p.target.grammar.Columns.ComputedKinds)))
	}
	p.advance()
	p.skipWhitespace()
	if !p.computedExpressionFollows(kind) {
		if !kind.ExpressionOptional {
			return ptaherr.At(p.current.Start, fmt.Errorf("expected %s expression", kind.Keyword))
		}
		column.SetGenerated("", kind.Keyword)
		return nil
	}
	start := p.current.Start
	if _, err := p.parseDefaultValue(); err != nil {
		return fmt.Errorf("expected %s expression: %w", kind.Keyword, err)
	}
	column.SetGenerated(strings.TrimSpace(p.input[start:p.previous.End]), kind.Keyword)
	return nil
}

// computedExpressionFollows reports whether an expression starts at the
// cursor, after kind. Only the end of the column ends the clause there: a
// comma, a closing parenthesis or the end of the statement. Any other token
// starts the expression, a word that opens a column clause included, since
// ClickHouse reads the expression first: 24.10 and 26.11 read `x UInt8
// MATERIALIZED ttl + 1`, `x UInt8 ALIAS codec` and `x UInt8 EPHEMERAL
// statistics + 1` as expressions over the columns ttl, codec and statistics,
// and answer a syntax error at the d of `x UInt8 EPHEMERAL TTL d + INTERVAL 1
// DAY`. Read as the clause, the expression would be refused, or lost to a
// column TTL.
//
// A kind whose expression is optional stands alone before a COMMENT too, as
// [descriptor.ComputedKind.ExpressionOptional] states: ClickHouse 26.11 reads
// `x UInt8 EPHEMERAL COMMENT 'c'` as an EPHEMERAL without an expression and
// prints the column so in SHOW CREATE TABLE. It answers a syntax error for
// `x UInt8 EPHEMERAL comment + 1`, and the parser refuses it as well.
func (p *Parser) computedExpressionFollows(kind descriptor.ComputedKind) bool {
	switch {
	case p.current.Type == lexer.TokenEOF,
		p.current.MatchOperatorValue(","), p.current.MatchOperatorValue(")"), p.current.MatchOperatorValue(";"):
		return false
	default:
		return !kind.ExpressionOptional || !p.current.MatchIdentifierValue("COMMENT")
	}
}

// computedKeywords lists the computed kinds of a grammar for a message.
func computedKeywords(kinds []descriptor.ComputedKind) string {
	words := make([]string, len(kinds))
	for i, kind := range kinds {
		words[i] = kind.Keyword
	}
	return strings.Join(words, ", ")
}

// handleColumnConstraint reads `CONSTRAINT <name> <constraint>` on a column.
// A CONSTRAINT written without a name is handleSymbolLessColumnConstraint's.
//
// On the MySQL family, refuseMySQLColumnConstraint answers first: MySQL takes
// a name only before CHECK, MariaDB only before REFERENCES and, in a MODIFY,
// before nothing, and each answers ERROR 1064 to every other kind. The
// branches below read what it lets pass.
//
// PostgreSQL takes a name before every column constraint -- measured on
// PostgreSQL 17.11, in front of NOT NULL, UNIQUE, PRIMARY KEY, CHECK, DEFAULT
// and REFERENCES alike. Ptah read
// exactly one of them, and refused the rest by naming the keyword that followed
// the name:
//
//	parent_id INTEGER CONSTRAINT fk_child_parent REFERENCES parent(id)
//	-> unsupported column constraint "REFERENCES"
//
// which points at a word that works perfectly well on its own, one token to the
// left (stokaro/ptah#2161).
//
// CHECK and REFERENCES are read, because [ast.ColumnNode.CheckName] and
// [ast.ForeignKeyRef.Name] are places the name survives to DDL. UNIQUE and
// PRIMARY KEY are read into the table-level constraint they describe, which is
// the level the model can carry a name for.
//
// NOT NULL is read into [ast.ColumnNode.NotNullConstraintName], which exists
// because PostgreSQL 18 persists the name as an addressable catalog object --
// pg_constraint contype 'n', keyed to the column through conkey, droppable and
// renamable by name. Whether the target can keep it is decided by
// [capability.NamedNotNullConstraints] at validation and rendering, not here:
// see the NOT branch below.
//
// DEFAULT is refused, and deliberately. A default is a value with nowhere to
// keep a name and no table-level form to read one into, and PostgreSQL records
// nothing for it at all. Reading the file would drop the name, the renderer
// would emit an unnamed default, and every later comparison would report a
// difference no apply can settle. A refusal is worse than reading the file and
// better than permanent drift.
//
// SQL Server is the exception: sys.default_constraints carries the name, the
// owning column and is_system_named, so the identity is real there, and the
// DEFAULT branch reads the name where the descriptor says the target keeps it
// ([descriptor.Columns.NamedDefaults]).
func (p *Parser) handleColumnConstraint(table *ast.CreateTableNode, column *ast.ColumnNode) error {
	start := p.current.Start
	p.advance()
	p.skipWhitespace()
	if p.constraintSymbolOmitted(columnConstraintKindWords) {
		return p.handleSymbolLessColumnConstraint(table, column, start)
	}
	name, err := p.expectIdentifier()
	if err != nil {
		return fmt.Errorf("expected column constraint name: %w", err)
	}
	p.skipWhitespace()
	if err := p.refuseMySQLColumnConstraint(start, name); err != nil {
		return err
	}
	switch {
	case p.current.MatchIdentifierValue("CHECK"):
		return p.handleColumnCheck(table, column, name)
	case p.current.MatchIdentifierValue("REFERENCES"):
		return p.handleReferences(table, column, name)
	case p.current.MatchIdentifierValue("UNIQUE"):
		return p.namedSingleColumnConstraint(table, column, name, ast.UniqueConstraint)
	case p.current.MatchIdentifierValue("NOT"):
		// The name is taken on every dialect whose grammar has the spelling,
		// and refused later where the target cannot keep it, by the layer that
		// knows the target: a parser that refused here would reject a file
		// PostgreSQL 18 accepts and round-trips, and the dialect alone cannot
		// tell PostgreSQL 18, which keeps the name, from PostgreSQL 17, which
		// records nothing (stokaro/ptah#2161). The MySQL family has no such
		// spelling, and refuseMySQLColumnConstraint refused it above.
		if err := p.handleNotNull(column); err != nil {
			return err
		}
		column.SetNotNullConstraintName(name)
		return nil
	case p.current.MatchIdentifierValue("DEFAULT") && p.target.namedDefaults:
		// The target keeps the name: SQL Server lists the default in
		// sys.default_constraints under it, and the reader reads it back.
		if err := p.handleDefault(column); err != nil {
			return err
		}
		column.Default.ConstraintName = name
		return nil
	case p.current.MatchIdentifierValue("PRIMARY"):
		// Reading the column-level spelling is correct only because the name
		// survives the render. A renderer that collapses a single-column
		// primary key back into the column drops the name on the way out --
		// `CONSTRAINT c_pk PRIMARY KEY (b)` applies as `t_pkey` on PostgreSQL
		// 17 while --dry-run answers `Schema is synced` -- and reading the name
		// here would hand it to that path to lose just as quietly. With the
		// name surviving, reading it is what keeps it.
		return p.namedSingleColumnPrimaryKey(table, column, name)
	default:
		// DEFAULT stays refused: a default is a value with nowhere to put a
		// constraint name and no table-level form to read one into the way
		// UNIQUE and PRIMARY KEY have (stokaro/ptah#2161).
		//
		// The advice is to drop the name rather than to move it, because on
		// PostgreSQL the name has nowhere to go on either side -- it accepts the
		// syntax and records nothing. Accepting a name no reader can return
		// would make every later comparison report a difference no apply can
		// settle.
		return ptaherr.At(p.current.Start, fmt.Errorf(
			"named column constraint %q: Ptah has nowhere to keep a "+
				"name on %s, and does not read one back from a database, so write the "+
				"constraint without a name; a name is kept on NOT NULL, CHECK, "+
				"REFERENCES, UNIQUE and PRIMARY KEY",
			name, p.refusedColumnConstraintKeyword(),
		))
	}
}

// refusedColumnConstraintKeyword spells the constraint a refusal is about.
//
// Every branch above returns, so the only keyword that reaches the refusal is
// one none of them took -- DEFAULT in practice. It carried a `NOT` -> `NOT NULL`
// case while a named NOT NULL was refused, because the cursor sits on one token
// and `on NOT` names half a keyword; that case is gone with the refusal it
// served (stokaro/ptah#2161).
func (p *Parser) refusedColumnConstraintKeyword() string {
	return strings.ToUpper(p.current.Value)
}

// namedSingleColumnPrimaryKey reads `CONSTRAINT <name> PRIMARY KEY` on a column,
// consuming the KEY that PRIMARY requires.
func (p *Parser) namedSingleColumnPrimaryKey(
	table *ast.CreateTableNode,
	column *ast.ColumnNode,
	name string,
) error {
	if err := p.namedSingleColumnConstraint(table, column, name, ast.PrimaryKeyConstraint); err != nil {
		return err
	}
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "KEY"); err != nil {
		return fmt.Errorf("expected KEY after PRIMARY: %w", err)
	}
	p.claimOwnerKeyModifier(table.Constraints[len(table.Constraints)-1])
	return nil
}

// namedSingleColumnConstraint reads a named UNIQUE or PRIMARY KEY written on a
// column and records it as the table constraint it is.
//
// `b INTEGER CONSTRAINT uq UNIQUE` and `UNIQUE (b) CONSTRAINT uq` describe the
// same catalog row, and the second spelling is the one Ptah's model can carry a
// name for: ColumnNode keeps Unique and Primary as booleans with nowhere to put
// one. Reading the first into the second keeps the name instead of dropping it,
// which is what made these two forms refusals rather than reads
// (stokaro/ptah#2161).
//
// This is not a rewrite of the operator's DDL. It is the same constraint, read
// at the level that holds its name; a renderer writes it back at table level,
// which every supported engine accepts and which is what Ptah already emits for
// a composite key.
func (p *Parser) namedSingleColumnConstraint(
	table *ast.CreateTableNode,
	column *ast.ColumnNode,
	name string,
	kind ast.ConstraintType,
) error {
	if table == nil {
		return ptaherr.At(p.current.Start, fmt.Errorf(
			"named column constraint %q: a %s constraint is read at table "+
				"level, and this column has no table to attach it to",
			name, kind))
	}
	p.advance()
	constraint := &ast.ConstraintNode{
		Type:    kind,
		Name:    name,
		Columns: []string{column.Name},
	}
	if kind == ast.UniqueConstraint {
		p.skipWhitespace()
		nullsDistinct, err := p.parseNullsDistinctClause()
		if err != nil {
			return err
		}
		constraint.NullsDistinct = nullsDistinct
		p.claimOwnerKeyModifier(constraint)
	}
	table.AddConstraint(constraint)
	return nil
}

func (p *Parser) handlePrimaryKeyAttribute(table *ast.CreateTableNode, column *ast.ColumnNode) error {
	if table == nil {
		return p.handlePrimaryKey(column)
	}
	handled, err := p.handlePrimaryKeyOrInlineTableConstraint(table, column)
	if err != nil {
		return err
	}
	if handled {
		return nil
	}
	return p.handlePrimaryKey(column)
}

func (p *Parser) handlePrimaryKeyOrInlineTableConstraint(table *ast.CreateTableNode, column *ast.ColumnNode) (bool, error) {
	p.advance()
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "KEY"); err != nil {
		return false, fmt.Errorf("expected KEY after PRIMARY: %w", err)
	}
	constraint := &ast.ConstraintNode{Type: ast.PrimaryKeyConstraint}
	modified := p.claimOwnerKeyModifier(constraint)
	p.skipWhitespace()
	if !p.current.MatchOperatorValue("(") {
		if modified {
			constraint.Columns = []string{column.Name}
			table.AddConstraint(constraint)
		} else {
			column.SetPrimary()
		}
		return true, nil
	}

	if err := p.parseTableColumnList(constraint, p.parseConstraintColumn); err != nil {
		return false, err
	}
	table.AddConstraint(constraint)
	return true, nil
}

// parseColumnDefinition parses a column definition.
func (p *Parser) parseColumnDefinition(table *ast.CreateTableNode) (*ast.ColumnNode, error) {
	p.skipWhitespace()
	if err := p.refuseLikeAsColumnName(); err != nil {
		return nil, err
	}

	// Get column name
	columnName, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected column name: %w", err)
	}

	p.skipWhitespace()
	return p.parseColumnDefinitionAfterName(table, columnName)
}

// parseColumnDefinitionAfterName reads the rest of a column definition whose
// name the caller has already read.
func (p *Parser) parseColumnDefinitionAfterName(table *ast.CreateTableNode, columnName string) (*ast.ColumnNode, error) {
	p.skipWhitespace()
	typeStart := p.current.Start
	// Get column type. SQLite permits columns without an explicit type.
	columnType, err := p.parseOptionalColumnType()
	if err != nil {
		return nil, fmt.Errorf("expected column type: %w", err)
	}
	if columnType, err = p.columnTypeOnPath(columnType); err != nil {
		return nil, ptaherr.At(p.current.Start, err)
	}

	column := ast.NewColumn(columnName, columnType)
	p.recordColumnTypeStart(column, typeStart)
	// Added before its constraints are read, so the table body records the
	// column ahead of the table-level elements its own clauses add: a second
	// CHECK on the column, or a named UNIQUE or PRIMARY KEY. MySQL numbers
	// an unnamed CHECK in the order the body writes it, and `a int CHECK (a >
	// 0) CHECK (a < 10)` names the first `_chk_1` (stokaro/ptah#3741).
	if table != nil {
		table.AddColumn(column)
	}
	if p.target.nullableTypes && !chtype.AdmitsNull(columnType) {
		// ClickHouse inverts SQL's default: a bare type is NOT NULL, and
		// nullability is spelled in the type as Nullable(T), which its
		// descriptor states as Comparison.NullableTypes. Reading a column
		// the ClickHouse renderer wrote -- which omits NOT NULL for exactly
		// that reason -- as nullable is what stopped `a Int32` from being
		// usable as a sorting key on the way back in (stokaro/ptah#1571).
		column.SetNotNull()
	}
	err = p.parseColumnConstraintsAndAttributes(table, column)
	if err != nil {
		return nil, err
	}

	if err := p.refuseGuardedColumnAttributes(table, columnName, typeStart); err != nil {
		return nil, err
	}
	return column, nil
}

func (p *Parser) parseOptionalColumnType() (string, error) {
	switch {
	case p.current.Type == lexer.TokenIdentifier && isColumnConstraintStart(p.current.Value):
		return "", nil
	case p.atStatementEnd() || p.current.MatchOperatorValue(",") || p.current.MatchOperatorValue(")"):
		return "", nil
	default:
		return p.parseColumnType()
	}
}

func isColumnConstraintStart(value string) bool {
	switch strings.ToUpper(value) {
	case "NOT", "NULL", "PRIMARY", "UNIQUE", "AUTO_INCREMENT", "AUTOINCREMENT", "DEFAULT", "CHECK", "REFERENCES", "COMMENT", "COLLATE", "GENERATED", "AS":
		return true
	default:
		return false
	}
}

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

func isBareWord(value string) bool {
	return value != "" && !strings.ContainsAny(value, `."`)
}

func (p *Parser) handleStringLiteral() (*ast.DefaultValue, error) {
	value := p.current.Value
	if (p.target.grammar.Columns.StoredStringDefaults || p.providerEngine()) && !isDoubleQuotedIdentifierToken(p.current) {
		// The server stores one spelling of a string default whichever the
		// file used, so the default is kept in that spelling: kept as
		// written, `$$x$$` and `E'x'` compare unequal to the 'x' the server
		// reports, and the plan writes their quoting into the default.
		//
		// A provider engine's default reaches its provider in the standard
		// spelling, which every provider reads as a literal: the lexical
		// rules a provider states (query.lexical) let its text hold E'x',
		// U&'x' and $$x$$, and a provider that read one as written would
		// store its quoting as the default's text.
		text, err := p.stringConstant("the default value")
		if err != nil {
			return nil, err
		}
		value = quotedStringConstant(text)
		if p.target.grammar.Columns.StoredStringEscapes {
			value = escapedStringConstant(text)
		}
	} else {
		p.advance()
		if p.target.mysqlStrings {
			value = p.mysqlStringConstant(value)
		}
	}

	// PostgreSQL type casts such as '{}'::jsonb or '{}'::uuid[]
	casts, err := p.parsePostgresCasts()
	if err != nil {
		return nil, err
	}
	return &ast.DefaultValue{Value: value + casts, ValueSet: true}, nil
}

func (p *Parser) parseArrayLiteral(value string) (*string, error) {
	var result *string

	p.skipWhitespace()

	if !p.current.MatchOperatorValue("[") {
		return result, nil
	}

	// Parse array literal
	var arrayLiteral strings.Builder
	arrayLiteral.WriteString(value + "[")
	open := p.current.Start
	p.advance()

	// Collect array elements
	for {
		if p.endsGroups() {
			return result, unterminatedGroup(open, "array literal in default")
		}
		if p.current.MatchOperatorValue("]") {
			arrayLiteral.WriteString("]")
			p.advance()
			break
		}
		if p.current.MatchOperatorValue("[") {
			return result, ptaherr.At(p.current.Start, fmt.Errorf("nested arrays are not supported"))
		}

		arrayLiteral.WriteString(p.current.Value)
		p.advance()
	}

	casts, err := p.parsePostgresCasts()
	if err != nil {
		return nil, err
	}
	return new(arrayLiteral.String() + casts), nil
}

func (p *Parser) handleFunctionCallOrKeyword() (result *ast.DefaultValue, uncalled string, err error) {
	start := p.current.Start
	value := p.current.Value
	p.advance()

	upperValue := strings.ToUpper(value)
	if p.introducesString(value) {
		literal, err := p.readIntroducedString(value)
		return literal, "", err
	}
	if literal, ok := p.gluedLiteral(value, upperValue); ok {
		return literal, "", nil
	}

	// A function may be schema-qualified: pg_catalog.now(), public.nextval(...).
	for p.current.MatchOperatorValue(".") {
		p.advance()
		part, err := p.expectIdentifier()
		if err != nil {
			return nil, "", fmt.Errorf("expected function name after '.' in default: %w", err)
		}
		value += "." + part
	}

	if err := p.refuseEmptyNiladicCall(value); err != nil {
		return nil, "", err
	}
	// Check if it's a function call
	if p.current.Type == lexer.TokenOperator && p.current.Value == "(" {
		call, err := p.parseDefaultFunctionCall(start)
		return call, "", err
	}

	// NULL is SQL, not the string 'NULL'. Keep it on the expression side so
	// the SQL source reader and every renderer preserve the missing value.
	if upperValue == "NULL" {
		casts, err := p.parsePostgresCasts()
		if err != nil {
			return nil, "", err
		}
		return &ast.DefaultValue{Expression: value + casts}, "", nil
	}
	// A precision such as CURRENT_TIMESTAMP(3) was already read as a call.
	if p.isNiladicCurrentTimeKeyword(upperValue) {
		return &ast.DefaultValue{Expression: value}, "", nil
	}
	// Read as a value, Oracle's SYSDATE would render as the string 'SYSDATE'.
	if p.isNiladicFunction(upperValue) {
		return &ast.DefaultValue{Expression: value}, "", nil
	}

	switch upperValue {
	case "CURRENT_TIMESTAMP", "NOW", "CURRENT_DATE", "CURRENT_TIME", "GEN_RANDOM_UUID":
		return &ast.DefaultValue{Expression: value + "()"}, "", nil
	case "ARRAY":
		array, err := p.arrayConstructorDefault(start, value)
		return array, "", err
	}

	// Some dialects allow casts on names and others only on literals.
	if p.defaultAcceptsCast(upperValue) {
		casts, err := p.parsePostgresCasts()
		if err != nil {
			return nil, "", err
		}
		if casts != "" {
			return &ast.DefaultValue{Expression: value + casts}, "", nil
		}
	}

	// Regular identifier/keyword
	result, uncalled = p.uncalledWord(value)
	return result, uncalled, nil
}

// sqlNiladicFunctions are the functions the SQL standard calls without
// parentheses, beside the current-time ones. A document read for no dialect,
// or for one a provider serves, keeps each as an expression: no descriptor
// says otherwise, and read as a value it would be written as a string.
var sqlNiladicFunctions = []string{
	"CURRENT_CATALOG", "CURRENT_ROLE", "CURRENT_SCHEMA", "CURRENT_USER", "SESSION_USER", "SYSTEM_USER", "USER",
}

// isNiladicFunction reports whether name, in upper case, is a function a
// default calls without parentheses.
func (p *Parser) isNiladicFunction(name string) bool {
	if !p.target.known {
		return slices.Contains(sqlNiladicFunctions, name)
	}
	return slices.Contains(p.target.grammar.Columns.NiladicFunctions, name)
}

// uncalledWord reads a word a default writes alone that is no keyword and no
// function the dialect knows. It is an expression where the engine reads it as
// a column or a function, and a value everywhere else. The second result is
// the word, for [Parser.refuseBareWord], and empty where the token is a number,
// a boolean or a parameter, which are no words.
func (p *Parser) uncalledWord(value string) (*ast.DefaultValue, string) {
	first, _ := utf8.DecodeRuneInString(value)
	if !unicode.IsLetter(first) && first != '_' ||
		strings.EqualFold(value, "TRUE") || strings.EqualFold(value, "FALSE") {
		return &ast.DefaultValue{Value: value, ValueSet: true}, ""
	}
	if p.target.grammar.Columns.BareWordExpressions {
		return &ast.DefaultValue{Expression: value}, ""
	}
	return &ast.DefaultValue{Value: value, ValueSet: true}, value
}

// refuseBareWord refuses a default that is the word alone, at start, where the
// dialect's descriptor sets [descriptor.ColumnGrammar.BareWordRefusal]. Read
// as a value, the word would be written as a string the author did not write,
// as `DEFAULT nonsense` became 'nonsense'. Any other token after the word, as
// in date '2024-01-01' or CASE WHEN, is left to the reading of the column,
// which refuses it.
func (p *Parser) refuseBareWord(word string, start int) error {
	refusal := p.target.grammar.Columns.BareWordRefusal
	if word == "" || refusal == "" || !p.atColumnEnd() {
		return nil
	}
	// ON NULL is Oracle's clause before the default, not a word of its own.
	if strings.EqualFold(word, "ON") && p.current.MatchIdentifierValue("NULL") {
		return ptaherr.At(start, fmt.Errorf("%w: DEFAULT ON NULL", ptaherr.ErrUnsupportedFeature))
	}
	return ptaherr.At(start, fmt.Errorf(
		"DEFAULT %s is a bare word, not a string: write DEFAULT '%s' for the string; %s", word, word, refusal))
}

// atColumnEnd reports whether the cursor is where a column definition may go
// on after a complete default: the end of its statement, a comma or a closing
// parenthesis, or a clause of the column.
func (p *Parser) atColumnEnd() bool {
	return p.atStatementEnd() ||
		p.current.MatchOperatorValue(",") || p.current.MatchOperatorValue(")") || p.currentIsColumnPart()
}

// arrayConstructorDefault reads a default that opens with the word ARRAY,
// which value holds and start locates, as a PostgreSQL array constructor such
// as ARRAY[]::TEXT[]. A grammar that declares no constructor
// ([descriptor.ColumnGrammar.ArrayConstructors]) refuses it at the word.
func (p *Parser) arrayConstructorDefault(start int, value string) (*ast.DefaultValue, error) {
	if p.target.known && !p.target.grammar.Columns.ArrayConstructors {
		return nil, ptaherr.At(start, fmt.Errorf("%s has no ARRAY[...] constructor", p.dialect))
	}
	pArrayLiteral, err := p.parseArrayLiteral(value)
	if err != nil {
		return nil, err
	}
	if pArrayLiteral == nil {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected '[' after ARRAY"))
	}
	return &ast.DefaultValue{Expression: *pArrayLiteral}, nil
}

// sequenceReferenceTokens returns how many tokens the default at the cursor
// spends reading a sequence pseudocolumn the dialect's descriptor names among
// [descriptor.ColumnGrammar.SequencePseudocolumns], and 0 where it reads none.
// The reference is a sequence name, optionally after a schema and a dot, then
// a dot and the pseudocolumn, each part bare or double-quoted and written
// without spaces, as in seq.NEXTVAL, app."Seq".CURRVAL or the
// "APP"."SEQ"."NEXTVAL" Oracle stores. An argument list after it makes the
// words a call instead. It leaves the parser where it is.
//
// Read as a value, seq.NEXTVAL renders as the string 'seq.NEXTVAL', and a
// default starting with a double-quoted name is refused at the dot.
func (p *Parser) sequenceReferenceTokens() int {
	pseudocolumns := p.target.grammar.Columns.SequencePseudocolumns
	if len(pseudocolumns) == 0 || !isNamePartToken(p.current) {
		return 0
	}
	scan := *p.lexer
	last := p.current
	for parts, tokens := 1, 1; ; parts, tokens = parts+1, tokens+2 {
		dot := scan.NextToken()
		if !dot.MatchOperatorValue(".") {
			if parts < 2 || dot.MatchOperatorValue("(") || !slices.Contains(pseudocolumns, storedNamePart(last.Value)) {
				return 0
			}
			return tokens
		}
		part := scan.NextToken()
		if parts == 3 || !isNamePartToken(part) {
			return 0
		}
		last = part
	}
}

// nextValueTokens returns how many tokens the default at the cursor spends
// reading a sequence's next value through the clause the dialect's descriptor
// names in [descriptor.ColumnGrammar.NextValueClause], and 0 where it reads
// none. The clause's words are separated by space, and the sequence name
// follows them, optionally after a schema and a dot, each part bare,
// bracketed or double-quoted, as in NEXT VALUE FOR dbo.seq or the
// NEXT VALUE FOR [dbo].[seq] SQL Server stores. It leaves the parser where it
// is.
//
// Read as a value, NEXT is a word and VALUE is refused as a column attribute.
func (p *Parser) nextValueTokens() int {
	words := strings.Fields(p.target.grammar.Columns.NextValueClause)
	if len(words) == 0 || p.current.Type != lexer.TokenIdentifier || !strings.EqualFold(p.current.Value, words[0]) {
		return 0
	}
	scan := *p.lexer
	tokens := 1
	significant := func() lexer.Token {
		for {
			tok := scan.NextToken()
			tokens++
			if tok.Type != lexer.TokenWhitespace && tok.Type != lexer.TokenComment {
				return tok
			}
		}
	}
	for _, word := range words[1:] {
		if tok := significant(); tok.Type != lexer.TokenIdentifier || !strings.EqualFold(tok.Value, word) {
			return 0
		}
	}
	if !isNamePartToken(significant()) {
		return 0
	}
	if dot := scan.NextToken(); !dot.MatchOperatorValue(".") {
		return tokens
	}
	if !isNamePartToken(scan.NextToken()) {
		return 0
	}
	return tokens + 2
}

// readSequenceReference reads the tokens [Parser.sequenceReferenceTokens] or
// [Parser.nextValueTokens] counted, and keeps them as the expression written.
func (p *Parser) readSequenceReference(tokens int) *ast.DefaultValue {
	start := p.current.Start
	for range tokens {
		p.advance()
	}
	return &ast.DefaultValue{Expression: p.input[start:p.previous.End]}
}

// isNamePartToken reports whether tok is a name a reference may hold: a bare
// identifier or a double-quoted one.
func isNamePartToken(tok lexer.Token) bool {
	return tok.Type == lexer.TokenIdentifier || isDoubleQuotedIdentifierToken(tok)
}

// storedNamePart is the upper-case spelling of a bare name part and the text
// inside the quotes of a double-quoted one, which is how a pseudocolumn is
// matched: "NEXTVAL" is NEXTVAL, and "nextval" is no pseudocolumn.
func storedNamePart(part string) string {
	if strings.HasPrefix(part, `"`) {
		return sqlident.UnquoteDoubleQuoted(part)
	}
	return strings.ToUpper(part)
}

// refuseEmptyNiladicCall refuses name followed by an empty argument list,
// with the parser just after name, where the dialect's descriptor names name
// among [descriptor.ColumnGrammar.EmptyCallFunctions]. The refusal names the
// bare spelling. A precision, as in SYSTIMESTAMP(3), passes.
func (p *Parser) refuseEmptyNiladicCall(name string) error {
	columns := p.target.grammar.Columns
	if !slices.Contains(columns.EmptyCallFunctions, strings.ToUpper(name)) {
		return nil
	}
	scan := *p.lexer
	open, _, empty := emptyArgumentList(p.current, &scan)
	if !empty {
		return nil
	}
	return ptaherr.At(open, fmt.Errorf(
		"%s() writes an empty argument list: write DEFAULT %s; %s", name, name, columns.EmptyCallRefusal))
}

// refuseParenthesizedEmptyCall refuses a parenthesized default, the group
// from start to end, that calls a function of
// [descriptor.ColumnGrammar.EmptyCallFunctions] with an empty argument list,
// as in DEFAULT (SYSDATE() + 1). The refusal writes the group with the bare
// spelling of every such call.
func (p *Parser) refuseParenthesizedEmptyCall(start, end int) error {
	columns := p.target.grammar.Columns
	if len(columns.EmptyCallFunctions) == 0 {
		return nil
	}
	scan := p.lexer.Range(start, end)
	var bare strings.Builder
	from, first, name := start, -1, ""
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		if token.Type != lexer.TokenIdentifier || !slices.Contains(columns.EmptyCallFunctions, strings.ToUpper(token.Value)) {
			continue
		}
		after := *scan
		open, closed, empty := emptyArgumentList(after.NextToken(), &after)
		if !empty {
			continue
		}
		if first < 0 {
			first, name = open, token.Value
		}
		bare.WriteString(p.input[from:token.End])
		*scan = after
		from = closed
	}
	if first < 0 {
		return nil
	}
	bare.WriteString(p.input[from:end])
	return ptaherr.At(first, fmt.Errorf(
		"%s() writes an empty argument list: write DEFAULT %s; %s", name, bare.String(), columns.EmptyCallRefusal))
}

// emptyArgumentList reports whether token and the tokens scan yields after it
// open an argument list and close it before any argument, past whitespace and
// comments, and answers where the list opens and where it ends.
func emptyArgumentList(token lexer.Token, scan *lexer.Lexer) (open, closed int, empty bool) {
	for token.Type == lexer.TokenWhitespace || token.Type == lexer.TokenComment {
		token = scan.NextToken()
	}
	if !token.MatchOperatorValue("(") {
		return 0, 0, false
	}
	open = token.Start
	for {
		token = scan.NextToken()
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			return open, token.End, token.MatchOperatorValue(")")
		}
	}
}

// isNiladicCurrentTimeKeyword keeps the SQL Server CURRENT_TIMESTAMP rule
// separate from engines that accept the whole current-time keyword family.
func (p *Parser) isNiladicCurrentTimeKeyword(value string) bool {
	if value == "CURRENT_TIMESTAMP" && p.target.grammar.Columns.CurrentTimestampNiladic {
		return true
	}
	return p.target.grammar.Columns.CurrentTimeKeywords && slices.Contains([]string{
		"CURRENT_TIMESTAMP", "CURRENT_DATE", "CURRENT_TIME", "LOCALTIMESTAMP", "LOCALTIME",
	}, value)
}

// parseDefaultFunctionCall reads a function call in a default, from the name
// that starts at start through the parenthesis that closes its arguments, and
// any casts after it.
//
// The arguments are kept as written. A call reached with any argument --
// nextval('t_id_seq'::regclass), which pg_dump writes for every serial
// column, or lower('X') -- was refused when only an empty argument list was
// read (stokaro/ptah#3611).
func (p *Parser) parseDefaultFunctionCall(start int) (*ast.DefaultValue, error) {
	open := p.current.Start
	depth := 0
	for {
		switch {
		case p.endsGroups():
			return nil, unterminatedGroup(open, "argument list in default")
		case p.current.MatchOperatorValue("("):
			depth++
		case p.current.MatchOperatorValue(")"):
			depth--
		}
		end := p.current.End
		p.advance()
		if depth == 0 {
			casts, err := p.parsePostgresCasts()
			if err != nil {
				return nil, err
			}
			return &ast.DefaultValue{Expression: strings.TrimSpace(p.input[start:end]) + casts}, nil
		}
	}
}

func (p *Parser) defaultAcceptsCast(word string) bool {
	columns := p.target.grammar.Columns
	return columns.WordCasts || columns.LiteralCasts && (isNumeric(word) || word == "TRUE" || word == "FALSE")
}

func (p *Parser) handleNumber() (*ast.DefaultValue, error) {
	prefix := ""
	if p.current.MatchOperatorValue("-") || p.current.MatchOperatorValue("+") {
		prefix = p.current.Value
		p.advance()
		p.skipWhitespace()
	}
	if p.current.MatchOperatorValue(".") {
		prefix += "."
		p.advance()
	}
	if p.current.Type != lexer.TokenIdentifier || !isNumeric(p.current.Value) {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("unexpected token for default value: %s", p.current.Value))
	}
	value := prefix + p.current.Value
	p.advance()
	if p.target.grammar.Columns.LiteralCasts {
		casts, err := p.parsePostgresCasts()
		if err != nil {
			return nil, err
		}
		if casts != "" {
			return &ast.DefaultValue{Expression: value + casts}, nil
		}
	}
	return &ast.DefaultValue{Value: value, ValueSet: true}, nil
}

// parseDefaultValue parses a default value (literal or function call), with
// the sequence each nextval, currval and setval names by a string of one name
// part resolved along the search path ([Parser.sequencesOnPath]), and the
// functions it calls and the types it casts to read along the path
// ([Parser.expressionOnPath]). A literal keeps its casts in Value, as
// `'x'::mood`, so the casts there are read too.
func (p *Parser) parseDefaultValue() (*ast.DefaultValue, error) {
	value, err := p.parseDefaultValueAsWritten()
	if err != nil || value == nil {
		return value, err
	}
	if value.Expression, err = p.sequencesOnPath(value.Expression); err != nil {
		return nil, ptaherr.At(p.current.Start, err)
	}
	if value.Expression, err = p.expressionOnPath(value.Expression); err != nil {
		return nil, ptaherr.At(p.current.Start, err)
	}
	if value.Value, err = p.expressionOnPath(value.Value); err != nil {
		return nil, ptaherr.At(p.current.Start, err)
	}
	return value, nil
}

// sequenceArgument is the call of a sequence function on a string constant
// with no dot in it: the sequence named by one part.
var sequenceArgument = regexp.MustCompile(`(?i)\b((?:pg_catalog\.)?(?:nextval|currval|setval)\s*\(\s*')([^'.]+')`)

// sequencesOnPath writes the schema a SET search_path selected in front of
// each sequence a default names by a string of one name part. PostgreSQL
// casts the string to regclass when it creates the default and keeps the
// sequence, not its name, so `DEFAULT nextval('s'::regclass)` after `SET
// search_path TO app` reads app.s, and pg_dump before version 10.3 wrote
// every serial column's default this way after `SET search_path = app,
// pg_catalog`. The plan creates the default in a session that set no path.
//
// After a path of several schemas each sequence takes the first schema of the
// path in which the document declares a relation of its name, and one it
// declares in none is refused; see [Parser.foundOnPath]. The server reads the
// string as a name part, folding it unless it is quoted, and so does the
// lookup.
func (p *Parser) sequencesOnPath(expression string) (string, error) {
	if !p.target.grammar.Statements.SearchPath || !p.searchPath || (p.usedDatabase == "" && p.path == nil) {
		return expression, nil
	}
	var refusal error
	qualified := sequenceArgument.ReplaceAllStringFunc(expression, func(call string) string {
		parts := sequenceArgument.FindStringSubmatch(call)
		schema := p.usedDatabase
		if p.path != nil {
			resolved, err := p.foundSchema(pathRelation, strings.TrimSuffix(parts[2], "'"))
			schema, refusal = resolved, cmp.Or(refusal, err)
		}
		return parts[1] + strings.ReplaceAll(schema, "'", "''") + "." + parts[2]
	})
	return qualified, refusal
}

// parseDefaultValueAsWritten parses a default value (literal or function
// call) as the document writes it.
func (p *Parser) parseDefaultValueAsWritten() (*ast.DefaultValue, error) {
	p.skipWhitespace()
	start := p.current.Start

	if p.current.MatchOperatorValue("(") {
		value, err := p.parseParenthesizedDefault()
		if err != nil {
			return nil, err
		}
		return p.extendDefaultExpression(value, start)
	}
	if p.current.MatchOperatorValue("[") {
		if p.target.known && !p.target.grammar.Columns.ArrayDefaults {
			return nil, ptaherr.At(p.current.Start, fmt.Errorf("%s has no array literal written in brackets", p.dialect))
		}
		value, err := p.parseArrayDefault()
		if err != nil {
			return nil, err
		}
		return p.extendDefaultExpression(value, start)
	}

	if tokens := p.sequenceReferenceTokens(); tokens > 0 {
		return p.extendDefaultExpression(p.readSequenceReference(tokens), start)
	}
	if tokens := p.nextValueTokens(); tokens > 0 {
		return p.extendDefaultExpression(p.readSequenceReference(tokens), start)
	}
	if p.nationalStringFollows() {
		return p.parseNationalStringDefault(start)
	}
	if p.current.MatchIdentifierValue("NOT") || p.opensWordOperand() {
		return p.parseWordOpenedDefault(start)
	}
	if p.signedOperandFollows() {
		return p.parseSignedDefault(start)
	}

	var value *ast.DefaultValue
	var uncalled string
	var err error
	first := p.current
	switch p.current.Type {
	case lexer.TokenString:
		// String literal
		value, err = p.handleStringLiteral()
	case lexer.TokenIdentifier:
		// Could be a function call or keyword like NULL, TRUE, FALSE
		value, uncalled, err = p.handleFunctionCallOrKeyword()
	case lexer.TokenOperator:
		// Could be a number (positive or negative) or just a number
		value, err = p.handleNumber()
	default:
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected default value, got %s", p.current.Type))
	}
	if err != nil {
		return nil, err
	}
	extended, err := p.extendDefaultExpression(value, start)
	if err != nil {
		return nil, err
	}
	// An operator after a name makes it an operand, which the server reads.
	if extended != value {
		return extended, nil
	}
	return p.loneDefault(first, value, uncalled, start)
}

// loneDefault applies the dialect's rules for a name to value, a default that
// holds no operator and opens with the token first at start. uncalled is the
// bare word value holds, if it holds one.
func (p *Parser) loneDefault(first lexer.Token, value *ast.DefaultValue, uncalled string, start int) (*ast.DefaultValue, error) {
	if p.isQuotedName(first) {
		return p.quotedNameDefault(first, value, start)
	}
	if err := p.refuseBareWord(uncalled, start); err != nil {
		return nil, err
	}
	return value, nil
}

// isQuotedName reports whether token is a name in double quotes, backticks or
// brackets. A double-quoted token is a string, not a name, where the dialect
// reads it as MySQL does.
func (p *Parser) isQuotedName(token lexer.Token) bool {
	switch token.Type {
	case lexer.TokenString:
		return isDoubleQuotedIdentifierToken(token) && !p.target.mysqlStrings
	case lexer.TokenIdentifier:
		return strings.HasPrefix(token.Value, `"`) || strings.HasPrefix(token.Value, "`") ||
			strings.HasPrefix(token.Value, "[")
	default:
		return false
	}
}

// quotedNameDefault reads a default that opens with the quoted name at start
// and holds no operator, where value is what was read from it: the name, or the
// name with casts after it or parts qualifying it. SQLite reads the name alone
// as a string, so `DEFAULT ""` is the empty string rather than two quotes.
// MariaDB and ClickHouse read a column, and an engine that refuses a bare word
// refuses the name too: kept as a value, `DEFAULT "new"` was written as the
// string with its quotes.
func (p *Parser) quotedNameDefault(name lexer.Token, value *ast.DefaultValue, start int) (*ast.DefaultValue, error) {
	columns := p.target.grammar.Columns
	// A token the name rules do not spell, such as one with no closing quote,
	// is left to the reading of the column.
	text, alone := defaultlit.QuotedName(name.Value)
	switch {
	case !alone || !value.ValueSet:
		return value, nil
	case columns.QuotedNameStrings && value.Value == name.Value:
		return &ast.DefaultValue{Value: quotedStringConstant(text), ValueSet: true}, nil
	case columns.BareWordExpressions:
		return &ast.DefaultValue{Expression: value.Value}, nil
	case columns.BareWordRefusal != "" && p.atColumnEnd():
		return nil, ptaherr.At(start, fmt.Errorf("DEFAULT %s is a quoted name, not a string: write DEFAULT %s for the string; %s",
			value.Value, quotedStringConstant(text), columns.BareWordRefusal))
	default:
		return value, nil
	}
}

// parseParenthesizedDefault reads a default written as a parenthesized
// expression, and the casts after it, as written.
//
// It is the form pg_get_expr prints for an operator expression,
// ('X-'::text || (gen_random_uuid())::text), and so the form pg_dump writes.
// A cast written on a default is printed after a group: now()::date reads
// back as (now())::date. An empty group is refused at its opening
// parenthesis, as PostgreSQL refuses DEFAULT () with a syntax error.
func (p *Parser) parseParenthesizedDefault() (*ast.DefaultValue, error) {
	start := p.current.Start
	body, err := p.collectParenthesizedBody("DEFAULT expression")
	if err != nil {
		return nil, err
	}
	if body == "" {
		return nil, ptaherr.At(start, fmt.Errorf("empty DEFAULT expression"))
	}
	if err := p.refuseParenthesizedEmptyCall(start, p.previous.End); err != nil {
		return nil, err
	}
	group := p.input[start:p.previous.End]
	casts, err := p.parsePostgresCasts()
	if err != nil {
		return nil, err
	}
	return &ast.DefaultValue{Expression: group + casts}, nil
}

// parseArrayDefault reads a default written as an array literal, from the `[`
// at the cursor through the `]` that closes it: ClickHouse's SHOW CREATE TABLE
// prints `DEFAULT ['a', 'b']` for an Array(String) column. A dialect whose
// grammar declares no array defaults refuses the bracket before it is read,
// and a document read with no dialect takes it. A comma, a
// parenthesis or another array inside it is the literal's. The literal is kept
// as written, except that a run of whitespace and comments is one space, as
// [Parser.readDefaultOperands] writes an operator default: a `--` comment kept
// inside it would swallow the rest of the line a renderer writes. A bracket
// closed by the other kind is refused where it closes.
func (p *Parser) parseArrayDefault() (*ast.DefaultValue, error) {
	open := p.current.Start
	var literal strings.Builder
	var closers []string
	space := false
	for {
		switch {
		case p.isAtEnd() || p.current.Type == lexer.TokenSemicolon:
			return nil, ptaherr.At(open, fmt.Errorf("unterminated array literal in default"))
		case p.current.Type == lexer.TokenWhitespace || p.current.Type == lexer.TokenComment:
			space = true
			p.advance()
			continue
		case p.current.MatchOperatorValue("("):
			closers = append(closers, ")")
		case p.current.MatchOperatorValue("["):
			closers = append(closers, "]")
		case closesGroup(p.current) && p.current.Value != closers[len(closers)-1]:
			return nil, ptaherr.At(p.current.Start, fmt.Errorf("%s closes a group the array literal in the default opened with another bracket", p.current.Value))
		case closesGroup(p.current):
			closers = closers[:len(closers)-1]
		}
		if space {
			literal.WriteString(" ")
			space = false
		}
		literal.WriteString(p.current.Value)
		p.advance()
		if len(closers) == 0 {
			return &ast.DefaultValue{Expression: literal.String()}, nil
		}
	}
}

// extendDefaultExpression reads the rest of a default that continues with a
// binary operator after its first operand, such as `now() + interval '1 day'`
// or `'X-' || gen_random_uuid()::text`, or with a comparison or a predicate,
// such as `a = 1 OR b = 3` or `x BETWEEN 1 AND 3`. The operators and words are
// those of [Parser.defaultContinues].
//
// The expression ends at a comma or a closing parenthesis outside any group,
// and at a word that opens a column clause written after a complete operand:
// in `DEFAULT (1) + 2 NOT NULL` the NOT NULL is the column's. Read into the
// default, it would leave the column nullable. A clause word right after an
// operator is an operand, as NULL is in `1 + NULL`, and so is one after IS,
// NOT, AND or OR: in `1 + 2 IS NOT NULL` the NOT NULL is the test's.
//
// A comment separates tokens as whitespace does, and is not kept: a `--`
// comment kept in the expression would swallow everything a renderer writes
// after the default on the same line. A run of whitespace and comments is one
// space.
//
// A version gate the dialect executes ends the expression after a complete
// operand too: in `DEFAULT 1 - 2 /*!80023 INVISIBLE */` the gate is the
// column's, as INVISIBLE would be without it. A dialect that does not execute
// the gate reads it as a comment.
//
// An engine whose descriptor sets [descriptor.ColumnGrammar.DefaultOperatorRefusal]
// takes the expression only in parentheses. The default is refused at its
// first operator once the whole expression is read, so the refusal can show
// the parenthesized form without the clause or gate after it. One whose
// [descriptor.ColumnGrammar.DefaultPredicates] leave a comparison or a
// predicate out refuses it where it continues the expression. One that sets
// [descriptor.ColumnGrammar.DefaultPipesRefusal] refuses a default from start
// on that holds ||, in parentheses or without, and one that sets
// [descriptor.ColumnGrammar.GroupedTupleRefusal] refuses one that writes a
// tuple in a group of its own.
func (p *Parser) extendDefaultExpression(value *ast.DefaultValue, start int) (*ast.DefaultValue, error) {
	end := p.current.Start
	p.skipWhitespace()
	if !p.defaultContinues() {
		text := strings.TrimSpace(p.input[start:end])
		if err := p.refuseDefaultPipes(text, start, end); err != nil {
			return nil, err
		}
		return value, p.refuseGroupedTuple(text, start)
	}
	operator := p.current
	first := value.Expression
	if first == "" {
		first = value.Value
	}
	// Keep the space written before the `+`, which the skip above or the
	// cast reader before it stepped over.
	if p.previous.Type == lexer.TokenWhitespace || p.previous.Type == lexer.TokenComment {
		first += " "
	}
	expression, err := p.readDefaultOperands(first)
	if err != nil {
		return nil, err
	}
	return p.operatorDefault(first, expression, operator, start)
}

// operatorDefault answers the operator default expression, read from start
// with first as its first operand, or refuses it at operator, its first
// operator, where the dialect takes such a default only in parentheses or
// reads || by the session's SQL mode.
func (p *Parser) operatorDefault(first, expression string, operator lexer.Token, start int) (*ast.DefaultValue, error) {
	if err := p.refuseDefaultPipes(expression, start, p.current.Start); err != nil {
		return nil, err
	}
	if err := p.refuseGroupedTuple(expression, start); err != nil {
		return nil, err
	}
	if refusal := p.target.grammar.Columns.DefaultOperatorRefusal; refusal != "" {
		return nil, ptaherr.At(operator.Start, fmt.Errorf(
			"%s is an operator expression outside parentheses: write DEFAULT (%s); %s",
			expression, p.withoutAtomGroup(first)+expression[len(strings.TrimSpace(first)):], refusal))
	}
	return &ast.DefaultValue{Expression: expression}, nil
}

// parseWordOpenedDefault reads a default that opens with NOT, as in
// `DEFAULT NOT a`, or with a word [Parser.opensWordOperand] names, as in
// `DEFAULT CASE WHEN a > 0 THEN 1 END + 1`, from the word at the cursor and
// at start to where [Parser.endsDefaultExpression] ends it.
//
// The NOT is a logical operator, so a dialect whose
// [descriptor.ColumnGrammar.DefaultPredicates] leave logical operators out
// refuses it. `DEFAULT NOT NULL` is the operator before NULL too: Oracle Free
// 23.26 and ClickHouse 24.10 and 26.10 store the default NOT NULL on a
// nullable column, and PostgreSQL 18, CockroachDB v26.4.1, YugabyteDB
// 2026.1.2, SQL Server 2022, MySQL 26.10 and MariaDB 12.3 answer a syntax
// error. Read as the value NOT, the column would take the string 'NOT' and
// NULL as its nullability.
func (p *Parser) parseWordOpenedDefault(start int) (*ast.DefaultValue, error) {
	operator := p.current
	expression, err := p.readDefaultOperands("")
	if err != nil {
		return nil, err
	}
	return p.operatorDefault("", expression, operator, start)
}

// opensWordOperand reports whether the cursor is at a word that opens the
// first operand of a default written without parentheses, on a dialect whose
// grammar reads it there: CASE where [descriptor.ColumnGrammar.CaseDefaults]
// is stated, and INTERVAL where [descriptor.ColumnGrammar.IntervalDefaults]
// is. Read as a value, the word ends the default, and the column definition
// is refused at the token after it.
func (p *Parser) opensWordOperand() bool {
	columns := p.target.grammar.Columns
	return columns.CaseDefaults && p.current.MatchIdentifierValue("CASE") ||
		columns.IntervalDefaults && p.current.MatchIdentifierValue("INTERVAL")
}

// nationalStringFollows reports whether the cursor is at the N of a Unicode
// string constant, N'x', on a dialect whose descriptor states
// [descriptor.ColumnGrammar.NationalStringDefaults], and leaves the parser
// where it is. The N is upper case and the quote follows it directly: SQL
// Server 2025 answers Msg 128, The name "n" is not permitted in this context,
// to DEFAULT n'x', and the same for "N" to DEFAULT N 'x'.
func (p *Parser) nationalStringFollows() bool {
	if !p.target.grammar.Columns.NationalStringDefaults || p.current.Type != lexer.TokenIdentifier || p.current.Value != "N" {
		return false
	}
	scan := *p.lexer
	next := scan.NextToken()
	return next.Type == lexer.TokenString && strings.HasPrefix(next.Value, "'") && next.Start == p.current.End
}

// parseNationalStringDefault reads a default that opens with a Unicode string
// constant, from the N at the cursor and at start. The constant alone is the
// string it holds; followed by an operator, it is the first operand of an
// expression kept as written, N and all.
func (p *Parser) parseNationalStringDefault(start int) (*ast.DefaultValue, error) {
	p.advance()
	value, err := p.handleStringLiteral()
	if err != nil {
		return nil, err
	}
	operand := &ast.DefaultValue{Expression: "N" + value.Value}
	extended, err := p.extendDefaultExpression(operand, start)
	if err != nil {
		return nil, err
	}
	// extendDefaultExpression hands back the operand it was given when no
	// operator follows it.
	if extended == operand {
		return value, nil
	}
	return extended, nil
}

// signedOperandFollows reports whether the cursor is at a sign written before
// a name, a call or a parenthesis rather than before a number, and leaves the
// parser where it is. On a dialect whose descriptor states
// [descriptor.ColumnGrammar.ArrayDefaults], an array literal is such an
// operand too, as in `DEFAULT -[1, 2][1]`.
func (p *Parser) signedOperandFollows() bool {
	if !p.current.MatchOperatorValue("-") && !p.current.MatchOperatorValue("+") {
		return false
	}
	scan := *p.lexer
	next := nextSignificantToken(&scan)
	return next.Type == lexer.TokenIdentifier && !isNumeric(next.Value) || next.MatchOperatorValue("(") ||
		next.MatchOperatorValue("[") && p.target.grammar.Columns.ArrayDefaults
}

// parseSignedDefault reads a default that opens with a sign written before a
// name, a call or a parenthesis, as in `DEFAULT -a`, `DEFAULT -abs(b)` or
// `DEFAULT -(1)`, from the sign at the cursor and at start, as an expression.
// Read as a value, `-a` would be written as the string '-a'. A dialect whose
// descriptor sets [descriptor.ColumnGrammar.DefaultOperatorRefusal] reads a
// sign outside parentheses only before a number, so the default is refused
// at the sign where no operator continues it.
//
// A sign before a word [Parser.opensWordOperand] names, as in
// `DEFAULT -CASE WHEN a > 0 THEN 1 END`, opens the expression the way the word
// does without it ([Parser.parseWordOpenedDefault]). Read as the name CASE,
// the operand ends at the word after it, and the column definition is refused
// there.
func (p *Parser) parseSignedDefault(start int) (*ast.DefaultValue, error) {
	sign := p.current
	p.advance()
	p.skipWhitespace()
	if p.opensWordOperand() {
		// The sign is no operand, so the word after it is read as the first.
		expression, err := p.readDefaultOperands("")
		if err != nil {
			return nil, err
		}
		return p.operatorDefault(sign.Value, sign.Value+expression, sign, start)
	}
	var operand *ast.DefaultValue
	var err error
	switch {
	case p.current.MatchOperatorValue("("):
		operand, err = p.parseParenthesizedDefault()
	case p.current.MatchOperatorValue("["):
		operand, err = p.parseArrayDefault()
	default:
		operand, _, err = p.handleFunctionCallOrKeyword()
	}
	if err != nil {
		return nil, err
	}
	text := operand.Expression
	if text == "" {
		text = operand.Value
	}
	value := &ast.DefaultValue{Expression: sign.Value + text}
	if refusal := p.target.grammar.Columns.DefaultOperatorRefusal; refusal != "" {
		// The space skipped here is still the token before the operator,
		// which the expression keeps.
		p.skipWhitespace()
		if !p.defaultContinues() {
			return nil, ptaherr.At(sign.Start, fmt.Errorf(
				"%s is an operator expression outside parentheses: write DEFAULT (%s); %s",
				value.Expression, value.Expression, refusal))
		}
	}
	return p.extendDefaultExpression(value, start)
}

// withoutAtomGroup answers the first operand of an operator default as the
// parenthesized form of a refusal writes it: a group around one token loses
// its parentheses, so `(1) + 2` is written DEFAULT (1 + 2). Any other operand
// is answered as written, without the space after it.
func (p *Parser) withoutAtomGroup(first string) string {
	first = strings.TrimSpace(first)
	if !strings.HasPrefix(first, "(") || !strings.HasSuffix(first, ")") {
		return first
	}
	scan := lexer.NewLexerWithOptions(first[1:len(first)-1], lexerOptions(p.dialect))
	var significant []lexer.Token
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			significant = append(significant, token)
		}
	}
	if len(significant) != 1 || significant[0].Type == lexer.TokenOperator || significant[0].Type == lexer.TokenUnknown {
		return first
	}
	return significant[0].Value
}

// refuseDefaultPipes refuses the default text, read between start and end,
// where it holds || and the dialect's descriptor sets
// [descriptor.ColumnGrammar.DefaultPipesRefusal], naming the CONCAT call the
// operands make, and answers nil everywhere else. The lexer emits || as two
// adjacent | tokens; `1 | 2` is a bitwise or and passes.
func (p *Parser) refuseDefaultPipes(text string, start, end int) error {
	refusal := p.target.grammar.Columns.DefaultPipesRefusal
	if refusal == "" {
		return nil
	}
	scan := p.lexer.Range(start, end)
	var previous lexer.Token
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		if token.MatchOperatorValue("|") && previous.MatchOperatorValue("|") && previous.End == token.Start {
			return ptaherr.At(previous.Start, fmt.Errorf(
				"%s holds ||: write DEFAULT %s for a concatenation, or OR for a logical or; %s",
				text, p.concatenation(text), refusal))
		}
		previous = token
	}
	return nil
}

// refuseGroupedTuple refuses the default text, read from start, where it
// writes a tuple as a list in a group of its own and the dialect's descriptor
// sets [descriptor.ColumnGrammar.GroupedTupleRefusal], naming the tuple and
// the tuple that holds it, and answers nil everywhere else. The words of the
// descriptor's operator precedence tell a call, tuple((1, 2)), from a group,
// a IN ((1, 2)) ([precedence.RefuseGroupedTuple]).
func (p *Parser) refuseGroupedTuple(text string, start int) error {
	offset, err := precedence.RefuseGroupedTuple(text, p.target.operatorPrecedence, lexerOptions(p.dialect),
		p.target.grammar.Columns.GroupedTupleRefusal)
	if err != nil {
		return ptaherr.At(start+offset, err)
	}
	return nil
}

// concatenation answers expression written with CONCAT where it writes ||,
// in parentheses unless one group holds the whole of it. Each run of operands
// || joins becomes one CONCAT call where it stands, so in
// `coalesce('a' || 'b', 'c')` the call takes the first argument's place.
func (p *Parser) concatenation(expression string) string {
	options := lexerOptions(p.dialect)
	written := withConcat(expression, options)
	if strings.HasPrefix(written, "(") && closesAtEnd(written, options) {
		return written
	}
	return "(" + written + ")"
}

// withConcat rewrites each run of operands || joins in text as a CONCAT call,
// in every group and argument list, and keeps the rest as written.
func withConcat(text string, options lexer.Options) string {
	var tokens []lexer.Token
	scan := lexer.NewLexerWithOptions(text, options)
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		tokens = append(tokens, token)
	}
	var out, operand strings.Builder
	var operands []string
	flush := func() {
		operands = append(operands, operand.String())
		operand.Reset()
		out.WriteString(joinedByConcat(operands))
		operands = operands[:0]
	}
	for i := 0; i < len(tokens); i++ {
		token := tokens[i]
		switch {
		case token.MatchOperatorValue("("):
			closing := matchingParenthesis(tokens, i)
			if closing < 0 {
				operand.WriteString(text[token.Start:])
				i = len(tokens)
				continue
			}
			operand.WriteString("(" + withConcat(text[token.End:tokens[closing].Start], options) + ")")
			i = closing
		case token.MatchOperatorValue(","):
			flush()
			out.WriteString(",")
		case token.MatchOperatorValue("|") && i+1 < len(tokens) && tokens[i+1].MatchOperatorValue("|") && token.End == tokens[i+1].Start:
			operands = append(operands, operand.String())
			operand.Reset()
			i++
		default:
			operand.WriteString(token.Value)
		}
	}
	flush()
	return out.String()
}

// joinedByConcat answers one operand as written, and several as the CONCAT
// call that joins them, keeping the space before the first and after the
// last.
func joinedByConcat(operands []string) string {
	if len(operands) == 1 {
		return operands[0]
	}
	trimmed := make([]string, len(operands))
	for i, operand := range operands {
		trimmed[i] = strings.TrimSpace(operand)
	}
	first, last := operands[0], operands[len(operands)-1]
	leading := first[:len(first)-len(strings.TrimLeft(first, " \t\r\n"))]
	trailing := last[len(strings.TrimRight(last, " \t\r\n")):]
	return leading + "CONCAT(" + strings.Join(trimmed, ", ") + ")" + trailing
}

// matchingParenthesis answers the index of the token that closes the
// parenthesis at open, or -1 where none does.
func matchingParenthesis(tokens []lexer.Token, open int) int {
	depth := 0
	for i := open; i < len(tokens); i++ {
		switch {
		case tokens[i].MatchOperatorValue("("):
			depth++
		case tokens[i].MatchOperatorValue(")"):
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

// closesAtEnd reports whether the parenthesis that opens text closes at its
// last byte, so that the group holds the whole of text.
func closesAtEnd(text string, options lexer.Options) bool {
	scan := lexer.NewLexerWithOptions(text, options)
	depth := 0
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		switch {
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")"):
			depth--
			if depth == 0 {
				return token.End == len(text)
			}
		}
	}
	return false
}

// readDefaultOperands reads an operator default from the operator at the
// cursor to where [Parser.endsDefaultExpression] ends it, and answers the
// whole expression with read, the text of the first operand, in front. read
// is empty before a word that opens the default, such as NOT.
//
// A CASE expression the default does not close with END, on a dialect whose
// grammar states [descriptor.ColumnGrammar.CaseDefaults], is refused where it
// opens. Kept as written, the expression would hold whatever followed the
// CASE up to the comma that ended it, and the server would refuse it.
func (p *Parser) readDefaultOperands(read string) (string, error) {
	var expr strings.Builder
	expr.WriteString(read)
	operand := strings.TrimSpace(read) != ""
	groups := defaultGroups{}
	space := false
	forms := defaultForms{}
	for !p.atStatementEnd() {
		if p.endsDefaultExpression(&groups, operand) {
			break
		}
		if groups.brackets == 0 {
			form, word := forms.at(p, operand)
			if err := p.refuseDefaultForm(strings.TrimSpace(expr.String()), form, word); err != nil {
				return "", err
			}
		}
		if p.current.Type != lexer.TokenWhitespace && p.current.Type != lexer.TokenComment {
			forms.previous = p.current
		}

		switch p.current.Type {
		case lexer.TokenWhitespace, lexer.TokenComment:
			// Space neither completes an operand nor asks for one.
			space = true
			p.advance()
			continue
		case lexer.TokenOperator:
			operand = p.current.Value == ")" || p.current.Value == "]"
		default:
			operand = !asksForOperand(p.current)
		}
		if space {
			expr.WriteString(" ")
			space = false
		}
		expr.WriteString(p.current.Value)
		p.advance()
	}
	if len(groups.cases) > 0 {
		return "", ptaherr.At(groups.cases[0].start, fmt.Errorf("unterminated CASE expression in default: END does not follow it"))
	}
	if groups.brackets > 0 {
		return "", unterminatedGroup(groups.open, "DEFAULT expression")
	}
	return strings.TrimSpace(expr.String()), nil
}

// defaultGroups are the groups open at a token of an operator default, as
// [Parser.endsDefaultExpression] counts them.
type defaultGroups struct {
	// brackets counts the parentheses and brackets open.
	brackets int
	// open is where the outermost of them opens.
	open int
	// cases holds each CASE expression whose END is still to come, the
	// outermost first.
	cases []openCase
}

// openCase is a CASE expression of an operator default whose END is still to
// come.
type openCase struct {
	// start is where the CASE opens.
	start int
	// brackets is how many parentheses and brackets are open at the CASE. Only
	// an END at that depth closes it: an END inside a call it holds, as in
	// dateDiff('day', start, end), is a column's name.
	brackets int
}

// endsDefaultExpression reports whether the token at the cursor ends an
// operator default: a comma or a closing bracket outside any parenthesis or
// bracket, or a part of the column after a complete operand outside any group.
// It records in groups each group the token opens or closes, an array
// literal's brackets among them, so the comma in `tags = ['a', 'b']` is the
// literal's.
//
// On a dialect whose grammar states [descriptor.ColumnGrammar.CaseDefaults],
// CASE opens a group too and END closes it, so the NULL in `1 + CASE WHEN a
// THEN NULL END` is the expression's. Read as a part of the column, NULL ends
// the default, and the column definition is refused at the ELSE or END after
// it.
func (p *Parser) endsDefaultExpression(groups *defaultGroups, operand bool) bool {
	if p.current.Type == lexer.TokenOperator {
		switch p.current.Value {
		case "(", "[":
			if groups.brackets == 0 {
				groups.open = p.current.Start
			}
			groups.brackets++
		case ")", "]":
			if groups.brackets == 0 {
				return true
			}
			groups.brackets--
		case ",":
			if groups.brackets == 0 {
				return true
			}
		}
	}
	if p.target.grammar.Columns.CaseDefaults {
		switch {
		case p.current.MatchIdentifierValue("CASE"):
			groups.cases = append(groups.cases, openCase{start: p.current.Start, brackets: groups.brackets})
		case p.current.MatchIdentifierValue("END") && len(groups.cases) > 0 && groups.cases[len(groups.cases)-1].brackets == groups.brackets:
			groups.cases = groups.cases[:len(groups.cases)-1]
		}
	}
	// A NOT before BETWEEN, IN or LIKE negates the predicate; before
	// anything else it opens the column's NOT NULL.
	return groups.brackets == 0 && len(groups.cases) == 0 && operand &&
		p.currentIsColumnPart() && !p.negatedPredicateFollows()
}

// negatedPredicateFollows reports whether the cursor is at a NOT that
// [negatedPredicateWord] follows, and leaves the parser where it is.
func (p *Parser) negatedPredicateFollows() bool {
	if !p.current.MatchIdentifierValue("NOT") {
		return false
	}
	scan := *p.lexer
	return negatedPredicateWord(nextSignificantToken(&scan))
}

// negatedPredicateWord reports whether token is BETWEEN, IN or LIKE, the
// predicates a NOT written after their first operand negates.
func negatedPredicateWord(token lexer.Token) bool {
	return token.MatchIdentifierValue("BETWEEN") || token.MatchIdentifierValue("IN") || token.MatchIdentifierValue("LIKE")
}

// defaultForm is a comparison or a predicate a default written without
// parentheses may hold, one per field of [descriptor.DefaultPredicates].
type defaultForm int

const (
	noDefaultForm defaultForm = iota
	comparisonForm
	doubleEqualsForm
	shiftForm
	distinctFromForm
	isForm
	logicalForm
	betweenForm
	inForm
	likeForm
)

// readBy reports whether an engine that states predicates reads the form in
// a default written without parentheses.
func (f defaultForm) readBy(predicates descriptor.DefaultPredicates) bool {
	if predicates.Refusal == "" {
		return true
	}
	switch f {
	case comparisonForm:
		return predicates.Comparison
	case doubleEqualsForm:
		return predicates.DoubleEquals
	case shiftForm:
		return predicates.Shift
	case distinctFromForm:
		return predicates.DistinctFrom
	case isForm:
		return predicates.Is
	case logicalForm:
		return predicates.Logical
	case betweenForm:
		return predicates.Between
	case inForm:
		return predicates.In
	case likeForm:
		return predicates.Like
	default:
		return true
	}
}

// defaultForms names the form each token of a default opens, as
// [Parser.readDefaultOperands] reads it outside any group.
type defaultForms struct {
	// previous is the last token read that is not whitespace or a comment.
	previous lexer.Token
	// between counts the BETWEEN predicates whose AND is still to come, so
	// that AND is the predicate's and not a logical operator.
	between int
}

// at answers the form the token at the cursor opens and how the refusal
// spells it: a comparison operator, a shift, IS, AND, OR, BETWEEN, IN, LIKE,
// or a NOT before an operand or before BETWEEN, IN or LIKE. operand reports
// that a complete operand precedes the token, which tells the NOT of NOT
// BETWEEN from a NOT before an operand. Any other token opens no form.
func (f *defaultForms) at(p *Parser, operand bool) (defaultForm, string) {
	token := p.current
	switch {
	case token.Type == lexer.TokenOperator:
		return f.comparisonAt(p)
	case token.MatchIdentifierValue("IS"):
		if p.distinctFromFollows() {
			return distinctFromForm, "IS"
		}
		return isForm, "IS"
	case token.MatchIdentifierValue("AND") && f.between > 0:
		f.between--
		return noDefaultForm, ""
	case token.MatchIdentifierValue("AND") || token.MatchIdentifierValue("OR"):
		return logicalForm, strings.ToUpper(token.Value)
	case token.MatchIdentifierValue("NOT") && f.previous.MatchIdentifierValue("IS"):
		return noDefaultForm, ""
	case token.MatchIdentifierValue("NOT") && operand:
		scan := *p.lexer
		form, word := f.predicateWord(nextSignificantToken(&scan))
		return form, "NOT " + word
	case token.MatchIdentifierValue("NOT"):
		return logicalForm, "NOT"
	case negatedPredicateWord(token):
		if token.MatchIdentifierValue("BETWEEN") {
			f.between++
		}
		return f.predicateWord(token)
	default:
		return noDefaultForm, ""
	}
}

// predicateWord answers the form of the BETWEEN, IN or LIKE token and its
// spelling in upper case.
func (f *defaultForms) predicateWord(token lexer.Token) (defaultForm, string) {
	word := strings.ToUpper(token.Value)
	switch word {
	case "BETWEEN":
		return betweenForm, word
	case "IN":
		return inForm, word
	case "LIKE":
		return likeForm, word
	default:
		return noDefaultForm, ""
	}
}

// comparisonAt answers the form and the spelling of the operator at the
// cursor, which the lexer emits one character at a time: comparisonForm for
// =, <>, !=, <, >, <=, >= and <=>, doubleEqualsForm for ==, and shiftForm for
// << and >>. A character that continues the operator before it opens
// nothing, and so does a run that spells no operator.
func (f *defaultForms) comparisonAt(p *Parser) (defaultForm, string) {
	token := p.current
	if !isComparisonCharacter(token) ||
		isComparisonCharacter(f.previous) && f.previous.End == token.Start {
		return noDefaultForm, ""
	}
	var spelled strings.Builder
	spelled.WriteString(token.Value)
	scan := *p.lexer
	for end := token.End; ; {
		next := scan.NextToken()
		if !isComparisonCharacter(next) || next.Start != end {
			break
		}
		spelled.WriteString(next.Value)
		end = next.End
	}
	switch spelled.String() {
	case "=", "<>", "!=", "<", ">", "<=", ">=", "<=>":
		return comparisonForm, spelled.String()
	case "==":
		return doubleEqualsForm, spelled.String()
	case "<<", ">>":
		return shiftForm, spelled.String()
	default:
		return noDefaultForm, ""
	}
}

// isComparisonCharacter reports whether token is one of the characters a
// comparison operator is written with.
func isComparisonCharacter(token lexer.Token) bool {
	return token.MatchOperatorValue("=") || token.MatchOperatorValue("<") ||
		token.MatchOperatorValue(">") || token.MatchOperatorValue("!")
}

// refuseDefaultForm refuses the token at the cursor, which opens form,
// spelled word, in the default read so far, where the dialect's
// [descriptor.ColumnGrammar.DefaultPredicates] leave the form out, and
// answers nil everywhere else.
func (p *Parser) refuseDefaultForm(read string, form defaultForm, word string) error {
	predicates := p.target.grammar.Columns.DefaultPredicates
	if form.readBy(predicates) {
		return nil
	}
	if read == "" {
		return ptaherr.At(p.current.Start, fmt.Errorf(
			"the default opens with %s outside parentheses: %s", word, predicates.Refusal))
	}
	return ptaherr.At(p.current.Start, fmt.Errorf(
		"%s continues with %s outside parentheses: %s", read, word, predicates.Refusal))
}

// distinctFromFollows reports whether the IS at the cursor opens IS [NOT]
// DISTINCT FROM, and leaves the parser where it is.
func (p *Parser) distinctFromFollows() bool {
	scan := *p.lexer
	next := nextSignificantToken(&scan)
	if next.MatchIdentifierValue("NOT") {
		next = nextSignificantToken(&scan)
	}
	return next.MatchIdentifierValue("DISTINCT")
}

// nextSignificantToken reads the next token from scan that is not whitespace,
// a comment or a version gate.
func nextSignificantToken(scan *lexer.Lexer) lexer.Token {
	for {
		token := scan.NextToken()
		switch token.Type {
		case lexer.TokenWhitespace, lexer.TokenComment, lexer.TokenUnknown:
		default:
			return token
		}
	}
}

// asksForOperand reports whether token is a word an operand follows in a
// default: IS, AND, OR, NOT, or a word of [negatedPredicateWord]. A clause
// word after one is that operand, as NOT and NULL are in `1 + 2 IS NOT NULL`.
func asksForOperand(token lexer.Token) bool {
	return token.MatchIdentifierValue("IS") || token.MatchIdentifierValue("AND") ||
		token.MatchIdentifierValue("OR") || token.MatchIdentifierValue("NOT") || negatedPredicateWord(token)
}

// defaultContinues reports whether the token at the cursor continues a default
// after its first operand: a binary operator of [isDefaultBinaryOperator], a
// comparison operator, a shift, IS, AND, OR, BETWEEN, IN or LIKE, or a NOT
// before BETWEEN, IN or LIKE. A NOT before anything else opens the column's
// NOT NULL. On a dialect whose descriptor states
// [descriptor.ColumnGrammar.ElementAccess], a `[` continues it too: it indexes
// the operand before it, and [Parser.readDefaultOperands] reads the index as a
// group.
func (p *Parser) defaultContinues() bool {
	token := p.current
	switch {
	case isDefaultBinaryOperator(token):
		return true
	case token.MatchOperatorValue("["):
		return p.target.grammar.Columns.ElementAccess
	case isComparisonCharacter(token):
		form, _ := (&defaultForms{}).comparisonAt(p)
		return form != noDefaultForm
	case token.MatchIdentifierValue("IS") || token.MatchIdentifierValue("AND") || token.MatchIdentifierValue("OR"):
		return true
	default:
		return negatedPredicateWord(token) || p.negatedPredicateFollows()
	}
}

// currentIsColumnPart reports whether the token at the cursor belongs to the
// column rather than to a default expression that holds a complete operand:
// a word that opens a column clause, a word that opens a column option an
// owner of the dialect claims, or a version gate the dialect executes. Read
// into the default, ClickHouse's CODEC and TTL in `DEFAULT 1 + 1 CODEC(ZSTD)`
// would leave the column without them, and the refusal of MySQL's `DEFAULT
// now() + 1 ON UPDATE CURRENT_TIMESTAMP` would write ON UPDATE inside the
// parentheses it asks for.
func (p *Parser) currentIsColumnPart() bool {
	if isVersionGate(p.current) {
		return true
	}
	return p.opensNextOption(sqlext.ColumnOption)
}

// isVersionGate reports whether token is a MySQL `/*!NNNNN ... */` or a MariaDB
// `/*M!NNNNN ... */` gate the dialect executes, which the lexer emits as one
// TokenUnknown. A dialect that does not execute the gate emits a comment, and
// a comment separates the tokens of a default as whitespace does.
func isVersionGate(token lexer.Token) bool {
	if token.Type != lexer.TokenUnknown {
		return false
	}
	_, _, ok := executableCommentBody(token.Value)
	return ok
}

// isDefaultBinaryOperator reports whether token is a binary operator a default
// continues with after its first operand: `+ - * / % ^`, or `|`, which the
// lexer emits once for each half of `||`. Without it, `DEFAULT 5 - 2` ends
// after the 5, and the table definition is refused at the `-`.
func isDefaultBinaryOperator(token lexer.Token) bool {
	if token.Type != lexer.TokenOperator {
		return false
	}
	switch token.Value {
	case "+", "-", "*", "/", "%", "^", "|":
		return true
	default:
		return false
	}
}

// parseCheckExpression parses a CHECK constraint expression.
func (p *Parser) parseCheckExpression() (string, error) {
	p.skipWhitespace()
	open := p.current.Start

	// Expect opening parenthesis
	if err := p.expect(lexer.TokenOperator, "("); err != nil {
		return "", fmt.Errorf("expected '(' for check expression: %w", err)
	}
	tokens, err := p.readGroup(open, "CHECK expression")
	if err != nil {
		return "", err
	}

	// A line comment would comment out the closing parenthesis the renderer
	// writes after the expression.
	var expr strings.Builder
	for _, token := range tokens {
		if !token.IsLineComment() {
			expr.WriteString(token.Value)
		}
	}
	return expr.String(), nil
}

// parseForeignKeyReference parses a REFERENCES clause.
func (p *Parser) parseForeignKeyReference(localColumns []string, facets *schemaext.Facets) (*ast.ForeignKeyRef, error) {
	p.skipWhitespace()

	// Get referenced table name
	tableName, err := p.parseReferencedTableName()
	if err != nil {
		return nil, err
	}

	p.skipWhitespace()

	if !p.current.MatchOperatorValue("(") {
		if !p.target.grammar.ReferencesPrimaryKey {
			return nil, ptaherr.At(p.current.Start, fmt.Errorf("REFERENCES %s: name the referenced columns in parentheses", tableName))
		}
		return p.finishForeignKey(&ast.ForeignKeyRef{Table: tableName}, localColumns, facets)
	}
	p.advance()

	p.skipWhitespace()

	// Get referenced column names
	var columnNames []string
	period := false
	for {
		marked := p.readPeriodMarker()
		columnName, err := p.expectIdentifier()
		if err != nil {
			return nil, fmt.Errorf("expected column name in REFERENCES: %w", err)
		}
		columnNames = append(columnNames, columnName)

		p.skipWhitespace()
		if marked {
			period = true
			if err := p.refuseKeyTail(errPeriodNotLast); err != nil {
				return nil, err
			}
		}
		if !p.current.MatchOperatorValue(",") {
			break
		}
		p.advance()
		p.skipWhitespace()
	}

	p.skipWhitespace()

	// Expect closing parenthesis
	if err := p.expect(lexer.TokenOperator, ")"); err != nil {
		return nil, fmt.Errorf("expected ')' after column name in REFERENCES: %w", err)
	}

	fkRef := &ast.ForeignKeyRef{
		Table:  tableName,
		Column: columnNames[0],
		Period: period,
	}
	if len(columnNames) > 1 {
		fkRef.Columns = columnNames
	}

	return p.finishForeignKey(fkRef, localColumns, facets)
}

func (p *Parser) finishForeignKey(fkRef *ast.ForeignKeyRef, localColumns []string, facets *schemaext.Facets) (*ast.ForeignKeyRef, error) {
	match, err := p.readMatchType()
	if err != nil {
		return nil, err
	}
	fkRef.Match = match
	if facets == nil {
		facets = &fkRef.Facets
	}
	if err := p.parseReferentialActions(fkRef, localColumns, facets); err != nil {
		return nil, err
	}
	return fkRef, nil
}

// parseReferentialActions reads the optional ON DELETE and ON UPDATE clauses
// after a reference's column list onto fkRef.
func (p *Parser) parseReferentialActions(fkRef *ast.ForeignKeyRef, localColumns []string, facets *schemaext.Facets) error {
	for {
		p.skipWhitespace()

		if p.current.Type != lexer.TokenIdentifier || strings.ToUpper(p.current.Value) != "ON" {
			break
		}

		p.advance() // consume ON
		p.skipWhitespace()
		if !p.current.MatchIdentifierValue("DELETE") && !p.current.MatchIdentifierValue("UPDATE") {
			return ptaherr.At(p.current.Start, fmt.Errorf("expected DELETE or UPDATE after ON in foreign key, got %q", p.current.Value))
		}
		action := strings.ToUpper(p.current.Value)
		p.advance()
		p.skipWhitespace()

		// Get the action value (CASCADE, SET NULL, etc.)
		var actionValue string
		if p.current.Type == lexer.TokenIdentifier {
			actionValue = strings.ToUpper(p.current.Value)
			p.advance()

			// Handle multi-word actions such as SET NULL and NO ACTION. The
			// latter is emitted by database readers, so leaving ACTION behind
			// makes Ptah unable to parse SQL it generated from a live schema.
			if actionValue == "SET" || actionValue == "NO" {
				p.skipWhitespace()
				if p.current.Type == lexer.TokenIdentifier {
					actionValue += " " + strings.ToUpper(p.current.Value)
					p.advance()
				}
			}
		}

		switch action {
		case "DELETE":
			fkRef.OnDelete = actionValue
		case "UPDATE":
			fkRef.OnUpdate = actionValue
		}

		p.skipWhitespace()
		for p.claimOwnerReferenceOption(action, actionValue, localColumns, facets) {
			p.skipWhitespace()
		}
	}

	return nil
}

// handleTableConstraintName reads the CONSTRAINT keyword and the symbol after
// it, when the element has them.
//
// The symbol is optional on the MySQL family, and a CONSTRAINT written without
// one leaves the element unnamed, exactly as if the keyword were absent; see
// admitSymbolLessTableConstraint.
func (p *Parser) handleTableConstraintName(constraint *ast.ConstraintNode) error {
	if !p.current.MatchIdentifierValue("CONSTRAINT") {
		return nil
	}
	start := p.current.Start
	p.advance()
	p.skipWhitespace()

	if p.constraintSymbolOmitted(tableElementKindWords) {
		return p.admitSymbolLessTableConstraint(start)
	}
	name, err := p.expectIdentifier()
	if err != nil {
		return fmt.Errorf("expected constraint name: %w", err)
	}
	constraint.Name = name
	p.skipWhitespace()

	return p.refuseConstraintBeforeIndex(start)
}

func (p *Parser) handleTableConstraintPrimaryKey(constraint *ast.ConstraintNode) error {
	p.advance()
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "KEY"); err != nil {
		return fmt.Errorf("expected KEY after PRIMARY: %w", err)
	}
	constraint.Type = ast.PrimaryKeyConstraint
	// The MySQL family takes the method before the parts as well as after
	// them: `PRIMARY KEY USING HASH (id)`.
	if p.readsKeyOptions() {
		p.skipWhitespace()
		constraint.UsingMethod = p.readIndexAccessMethod()
	}
	p.claimOwnerKeyModifier(constraint)
	return nil
}

func (p *Parser) handleTableConstraintUnique(constraint *ast.ConstraintNode) error {
	p.advance()
	p.skipWhitespace()
	keyworded := p.currentIsIndexKeyword()
	if keyworded {
		p.advance()
		p.skipWhitespace()
	}
	// The name is read whether or not KEY or INDEX preceded it. The MySQL-family
	// grammar is `UNIQUE [INDEX|KEY] [name] (key_part, ...)` and both optional
	// parts are optional independently: measured on MySQL 26.7 and MariaDB
	// 12.3, `UNIQUE uq (a)`, `UNIQUE (a)`, `UNIQUE KEY uq (a)` and
	// `UNIQUE KEY (a)` all create the index, and the first was refused here
	// because the name was read only inside the KEY branch
	// (stokaro/ptah#2776).
	//
	// The BARE form is read for those dialects alone, because the same position
	// is a keyword elsewhere: PostgreSQL writes `CONSTRAINT c UNIQUE NULLS NOT
	// DISTINCT (col)`, and a reader that took the next identifier for a name
	// would call that index `NULLS` -- which is how gating this too widely broke
	// a MariaDB fixture that parses with no dialect at all. After KEY or INDEX
	// no dialect puts a keyword there, so that name is read whatever the
	// document was declared as, exactly as before.
	if (keyworded || p.target.grammar.Keys.BareUniqueName) && p.currentIsUniqueName() {
		name, err := p.expectIdentifier()
		if err != nil {
			return err
		}
		constraint.Name = name
		p.skipWhitespace()
	}
	p.indexAccessMethod = p.readIndexAccessMethod()
	constraint.Type = ast.UniqueConstraint
	p.claimOwnerKeyModifier(constraint)

	return nil
}

// uniqueClauseKeywords are the words that may stand where a unique key's name
// goes and are not names.
//
// Both are load-bearing and both were measured by breaking them:
//
//   - USING opens the access method. `UNIQUE USING BTREE (a)` names no index
//     and both servers call it after its column, so reading USING as the name
//     renames the index silently.
//   - NULLS opens PostgreSQL's `UNIQUE NULLS [NOT] DISTINCT (col)`. Reading it
//     as a name did not merely mis-name anything: the MySQL family refuses that
//     clause on purpose (stokaro/ptah#2788), and a parse that consumed NULLS as
//     an identifier walked past the refusal entirely.
var uniqueClauseKeywords = []string{"USING", "NULLS"}

// currentIsUniqueName reports whether the cursor sits on a name rather than on
// a clause that may take its place.
func (p *Parser) currentIsUniqueName() bool {
	if !p.currentStartsIdentifier() {
		return false
	}
	for _, keyword := range uniqueClauseKeywords {
		if strings.EqualFold(p.current.Value, keyword) {
			return false
		}
	}
	return true
}

// readIndexAccessMethod reads the MySQL family's optional `USING {BTREE|HASH}`
// and answers the method it asked for, empty where the clause is absent or
// asks for the default.
//
// Stepping over the clause and discarding it is the least wrong of three
// answers while nothing can hold the value: refusing would refuse ordinary DDL
// both engines accept, and a table-body UNIQUE that stays a
// schemamodel.Constraint has nowhere to put a method. It is carried for the
// same reason a prefix length is (stokaro/ptah#2770): the element becomes the
// unique INDEX the server builds, and an index has somewhere to keep it.
//
// A discard is observable. Measured 2026-09-03 on InnoDB,
// `KEY k USING HASH (a)`:
//
//	MySQL 8.4.11    INDEX_TYPE BTREE, and SHOW CREATE TABLE drops the clause
//	MariaDB 11.8.9  INDEX_TYPE HASH, and SHOW CREATE TABLE prints it back
//
// [mysqlindex.Method] holds the rest of that measurement, including why BTREE
// is not carried and why the answer belongs to the storage engine rather than
// to the dialect. See stokaro/ptah#2825.
//
// The result outlives this call on p.indexAccessMethod, and what keeps it from
// outliving its element is that both element kinds able to carry the clause --
// UNIQUE, and a plain KEY or INDEX -- assign the answer unconditionally,
// including the empty one. The remaining kinds that become an index, SPATIAL
// and FULLTEXT, take no USING clause and supply their own prefix, which wins.
// A guard clearing the field between elements is deliberately absent: no input
// reaches a stale read, so nothing could measure it, and an unmeasurable guard
// is a second answer to a question that already has one.
func (p *Parser) readIndexAccessMethod() string {
	// `USING INDEX` names no method: it opens PostgreSQL's key made of an
	// existing index, which [Parser.parseKeyUsingIndex] reads.
	if p.current.Type != lexer.TokenIdentifier || !strings.EqualFold(p.current.Value, "USING") || p.nextIsWord("INDEX") {
		return ""
	}
	p.advance()
	p.skipWhitespace()
	if p.current.Type != lexer.TokenIdentifier {
		return ""
	}
	method := mysqlindex.Method(p.current.Value)
	p.advance()
	p.skipWhitespace()
	return method
}

func (p *Parser) handleTableConstraintForeignKey(constraint *ast.ConstraintNode) error {
	p.advance()
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "KEY"); err != nil {
		return fmt.Errorf("expected KEY after FOREIGN: %w", err)
	}
	constraint.Type = ast.ForeignKeyConstraint
	return p.readForeignKeyIndexName()
}

// readForeignKeyIndexName takes the optional identifier the MySQL family
// allows between FOREIGN KEY and the column list.
//
// Measured 2026-09-03 against `CREATE TABLE parents (id INT PRIMARY KEY)`, the
// name declares the backing INDEX rather than the constraint symbol:
// `FOREIGN KEY zidx (a) REFERENCES parents(id)` and
// `KEY zidx (a), FOREIGN KEY (a) REFERENCES parents(id)` leave MySQL 8.4.11
// with the same catalog -- symbol `child_ibfk_1`, index `zidx` -- so what the
// name builds is a node Ptah already has. parseTableConstraint turns it into
// that index rather than into a field beside the constraint.
//
// Reading it is gated on the MySQL family for the reason
// parseFunctionalKeyPart states: the syntax renders on those engines alone,
// and a dialect-neutral document is one meant to render anywhere. PostgreSQL
// refuses the spelling, and so does a parse with no dialect -- as both did
// before this was read at all, but now saying which engines have it rather
// than only that a parenthesis was expected.
func (p *Parser) readForeignKeyIndexName() error {
	p.foreignKeyIndexName = ""
	p.skipWhitespace()
	if !p.currentStartsIdentifier() {
		return nil
	}
	name := p.current.Value
	if !p.target.grammar.Keys.ForeignKeyIndexName {
		return ptaherr.At(p.current.Start, fmt.Errorf(
			"an index name after FOREIGN KEY is the MySQL family's alone; "+
				"%s has no such syntax, so write the key as FOREIGN KEY (columns) and "+
				"declare the index %q separately", describeFunctionalKeyDialect(p.dialect), name))
	}
	var err error
	p.foreignKeyIndexName, err = p.expectIdentifier()
	return err
}

// foreignKeyBackingIndex answers the index a FOREIGN KEY's optional name
// declares, and nil when it declares none.
//
// A name written beside an explicit CONSTRAINT symbol declares nothing:
// measured on MySQL 8.4.11 and MariaDB 11.8.9 alike,
// `CONSTRAINT zsym FOREIGN KEY zidx (a) REFERENCES parents(id)` records `zsym`
// for the index as well, so `zidx` is gone the moment a symbol is present.
// Reading it into an index would model an object neither server has, and every
// later comparison would report a difference no apply settles. It is accepted
// and ignored, which is what the engine does with it.
//
// Without a symbol, the engine decides what the name is, and the grammar's
// ForeignKeyIndexNameNamesKey states it. Where it is the key's own name, as on
// MariaDB, it becomes the symbol and declares no index of its own: the key's
// index takes the key's name, as it does for any named key. Read as an index
// beside an unnamed key, the key takes a derived name instead, and a schema
// file plans to rename it against the database the file built
// (stokaro/ptah#3743). Where the name is the index's alone, as on MySQL, the
// key is named like any other unnamed key.
func (p *Parser) foreignKeyBackingIndex(constraint *ast.ConstraintNode) *ast.IndexNode {
	if constraint.Type != ast.ForeignKeyConstraint || p.foreignKeyIndexName == "" {
		return nil
	}
	if constraint.Name != "" {
		return nil
	}
	if p.target.grammar.Keys.ForeignKeyIndexNameNamesKey {
		constraint.Name = p.foreignKeyIndexName
		return nil
	}
	index := &ast.IndexNode{
		Name:    p.foreignKeyIndexName,
		Columns: constraint.Columns,
		Parts:   indexPartsFromConstraintColumns(constraint.ColumnParts),
	}
	if p.foreignKeyIndexes == nil {
		p.foreignKeyIndexes = make(map[*ast.IndexNode]bool)
	}
	p.foreignKeyIndexes[index] = true
	return index
}

// ForeignKeyIndex reports whether index is the index a MySQL `FOREIGN KEY
// name (columns)` clause names in the AST this parser returned, rather than
// one the table body declares on its own.
//
// The server builds that index for the key, and treats it as the key's: it
// drops the index once another index begins with the same columns, which it
// never does to an index the author declared. A renderer has no use for the
// difference, since an index written out is declared, so no AST node carries
// it; the reader of this parse's declarations asks here.
func (p *Parser) ForeignKeyIndex(index *ast.IndexNode) bool { return p.foreignKeyIndexes[index] }

func (p *Parser) recordStatementStarts(nodes []ast.Node, start int) {
	if p.statementStarts == nil {
		p.statementStarts = make(map[ast.Node]int)
	}
	for _, node := range nodes {
		p.statementStarts[node] = start
	}
}

// StatementStart returns the byte offset, in the text given to [NewParser],
// where the statement that produced node begins, for a node this parse
// returned at the top level. A node another parse produced, such as a
// statement an owner declined and the shared grammar read by itself, has none.
//
// A refusal raised after the parse, about what a statement declares, has no
// position of its own; this is the one it can name.
func (p *Parser) StatementStart(node ast.Node) (int, bool) {
	start, found := p.statementStarts[node]
	return start, found
}

// ColumnStart returns the offset of a column declaration in a CREATE TABLE
// body. It does not report positions for ALTER TABLE column operations.
func (p *Parser) ColumnStart(column *ast.ColumnNode) (int, bool) {
	start, found := p.columnStarts[column]
	return start, found
}

// SourceOffset translates a parser offset back to the original input, which
// can differ when a script specifies client delimiters.
func (p *Parser) SourceOffset(offset int) int { return p.origins.Of(offset) }

func (p *Parser) recordColumnTypeStart(column *ast.ColumnNode, start int) {
	if p.columnTypeStarts == nil {
		p.columnTypeStarts = make(map[*ast.ColumnNode]int)
	}
	p.columnTypeStarts[column] = start
}

// ColumnTypeStart returns the byte offset, in the text given to [NewParser],
// where the type of a column definition this parse read begins. A refusal of
// the type a column declares names this position rather than the start of
// the statement, which may be lines above it.
func (p *Parser) ColumnTypeStart(column *ast.ColumnNode) (int, bool) {
	start, found := p.columnTypeStarts[column]
	return start, found
}

// Locate gives err, which carries a byte offset in the text given to
// [NewParser], the line and column of that offset, as [Parser.ParseContext]
// does for a refusal of its own.
func (p *Parser) Locate(err error) error {
	return sourcepos.Resolve(err, p.source, p.origins.Of)
}

func (p *Parser) handleTableConstraintCheck(constraint *ast.ConstraintNode) {
	p.advance()
	constraint.Type = ast.CheckConstraint
}

// handleTableConstraintTypedIndex reads `SPATIAL|FULLTEXT INDEX|KEY [name] (cols)`.
//
// Assigning ast.UniqueConstraint and the fixed name "SPATIAL_INDEX" to SPATIAL
// loses the access method, replaces whatever the author called the index, and
// gives every spatial index in a document the same identity. Worse than losing
// them: a UNIQUE constraint is a promise the
// declaration never made, and planning one against a spatial column either
// fails or adds a uniqueness guarantee nobody asked for (stokaro/ptah#2711).
//
// The grammar is `{SPATIAL|FULLTEXT} [INDEX|KEY] [name] (key_part, ...)`, and
// every optional part of it is optional here. Requiring INDEX made this reader
// unable to load a dump: both dumpers NORMALIZE to KEY, so a table created with
// `SPATIAL INDEX` comes back out of mysqldump and mariadb-dump as
// `SPATIAL KEY`, and no dump of a database holding a spatial or full-text index
// could be read at all (stokaro/ptah#2747).
//
// The keyword itself is optional too, which is easy to miss because no dumper
// writes that form. Measured on MySQL 26.7 and MariaDB 12.3:
// `FULLTEXT ft_b (bio)` and `SPATIAL sp_g (geom)` both create the index and
// both report the expected INDEX_TYPE. Refusing them would make this reader
// stricter than either engine on valid SQL somebody hand-wrote.
//
// The name is read here rather than left to the caller because these forms put
// it in the same position `INDEX` does, and an unnamed one keeps the empty
// string so the dialect's own naming applies rather than a shared invention.
func (p *Parser) handleTableConstraintTypedIndex(constraint *ast.ConstraintNode) error {
	p.advance()
	p.skipWhitespace()
	if p.currentIsIndexKeyword() {
		p.advance()
		p.skipWhitespace()
	}
	if p.currentStartsIdentifier() {
		name, err := p.expectIdentifier()
		if err != nil {
			return err
		}
		constraint.Name = name
		p.skipWhitespace()
	}
	return nil
}

// executableCommentBody answers where the SQL inside `/*!NNNNN ... */` or
// MariaDB's `/*M!NNNNN ... */` begins and ends in text, and reports whether
// text was one of those at all.
//
// The two markers are different lengths, which is the kind of thing a fixed
// offset gets wrong on exactly one engine.
func executableCommentBody(text string) (start, end int, ok bool) {
	rest, ok := strings.CutPrefix(text, "/*")
	if !ok {
		return 0, 0, false
	}
	rest = strings.TrimPrefix(strings.TrimPrefix(rest, "M"), "m")
	rest, ok = strings.CutPrefix(rest, "!")
	if !ok {
		return 0, 0, false
	}
	rest, ok = strings.CutSuffix(rest, "*/")
	if !ok {
		return 0, 0, false
	}
	body := strings.TrimLeft(rest, "0123456789")
	start = len(text) - len("*/") - len(body)
	return start, start + len(body), true
}

// currentIsIndexKeyword reports whether the cursor sits on INDEX or KEY.
func (p *Parser) currentIsIndexKeyword() bool {
	if p.current.Type != lexer.TokenIdentifier {
		return false
	}
	switch strings.ToUpper(p.current.Value) {
	case "INDEX", "KEY":
		return true
	default:
		return false
	}
}

// handleTableConstraintIndex reads MySQL's table-level `KEY`/`INDEX (cols)`.
//
// Assigning ast.UniqueConstraint here is not a representation difference: a
// plain KEY is an ordinary non-unique index, and modelling it as a uniqueness
// guarantee makes Ptah converge to a schema stricter than the DDL it was given,
// report it in sync, and reject duplicate values the author allowed
// (stokaro/ptah#2713).
// currentStartsIdentifier reports whether the current token opens a name, in
// any spelling [Parser.expectIdentifier] accepts: a bare word, a double-quoted
// one, or a bracketed one. A caller reading an OPTIONAL name asks this first,
// so the two cannot disagree about what a name looks like.
func (p *Parser) currentStartsIdentifier() bool {
	return p.current.Type == lexer.TokenIdentifier ||
		isDoubleQuotedIdentifierToken(p.current) ||
		p.current.MatchOperatorValue("[")
}

func (p *Parser) handleTableConstraintIndex(constraint *ast.ConstraintNode) {
	p.advance()
	p.skipWhitespace()
	// The optional index name, in every spelling the engine writing this DDL
	// allows. Reading only a bare identifier refused `INDEX "idx_b" (b)`, which
	// CockroachDB accepts: the quoted name was left in front of the column
	// list, and the reader answered `expected Operator, got String`
	// (stokaro/ptah#3328).
	if p.currentStartsIdentifier() {
		name, err := p.expectIdentifier()
		// The guard above is expectIdentifier's own condition, so this cannot
		// fail; leaving the name empty rather than panicking keeps the element
		// readable as the unnamed index it then is.
		if err == nil {
			constraint.Name = name
		}
		p.skipWhitespace()
	}
	// A plain KEY takes the same optional clause a UNIQUE one does, and reading
	// it here is what stops `KEY k USING HASH (a)` from being a parse error --
	// it reached the column list with USING still in front of it and answered
	// `expected '(' ... got Identifier` for DDL both engines accept.
	p.indexAccessMethod = p.readIndexAccessMethod()
}

func (p *Parser) parseTableColumnList(constraint *ast.ConstraintNode, readColumn func(int) (ast.ConstraintColumn, error)) error {
	// Parse column list for PRIMARY KEY, UNIQUE, FOREIGN KEY
	// CHECK constraints carry expressions instead of column lists.
	if constraint.Type == ast.CheckConstraint {
		return nil
	}
	if err := p.expect(lexer.TokenOperator, "("); err != nil {
		return fmt.Errorf("%w: %w", errConstraintColumnListMissing, err)
	}

	p.skipWhitespace()

	// Parse column names
	p.localPeriod = false
	for {
		period := constraint.Type == ast.ForeignKeyConstraint && p.readPeriodMarker()
		column, err := readColumn(len(constraint.Columns))
		if err != nil {
			return err
		}
		constraint.Columns = append(constraint.Columns, column.Name)
		constraint.ColumnParts = append(constraint.ColumnParts, column)

		p.skipWhitespace()
		if period {
			p.localPeriod = true
			if err := p.refuseKeyTail(errPeriodNotLast); err != nil {
				return err
			}
		}
		if constraint.Type == ast.PrimaryKeyConstraint || constraint.Type == ast.UniqueConstraint {
			if p.readWithoutOverlaps() {
				constraint.WithoutOverlaps = true
				if err := p.refuseKeyTail(errWithoutOverlapsNotLast); err != nil {
					return err
				}
			}
		}

		if p.current.MatchOperatorValue(",") {
			p.advance()
			p.skipWhitespace()
			continue
		}

		if p.current.MatchOperatorValue(")") {
			break
		}

		return ptaherr.At(p.current.Start, fmt.Errorf("expected ',' or ')' in column list"))
	}

	if err := p.expect(lexer.TokenOperator, ")"); err != nil {
		return err
	}

	return nil
}

func (p *Parser) handleTableConstraintInclude(constraint *ast.ConstraintNode) error {
	if constraint.Type != ast.PrimaryKeyConstraint && constraint.Type != ast.UniqueConstraint {
		return nil
	}
	p.skipWhitespace()
	if !p.current.MatchIdentifierValue("INCLUDE") {
		return nil
	}
	p.advance()
	p.skipWhitespace()
	if err := p.expect(lexer.TokenOperator, "("); err != nil {
		return fmt.Errorf("expected '(' after table constraint INCLUDE: %w", err)
	}
	p.skipWhitespace()
	for {
		column, err := p.expectIdentifier()
		if err != nil {
			return fmt.Errorf("expected table constraint INCLUDE column name: %w", err)
		}
		constraint.IncludeColumns = append(constraint.IncludeColumns, column)
		p.skipWhitespace()
		if p.current.MatchOperatorValue(",") {
			p.advance()
			p.skipWhitespace()
			continue
		}
		if p.current.MatchOperatorValue(")") {
			break
		}
		return ptaherr.At(p.current.Start, fmt.Errorf("expected ',' or ')' in table constraint INCLUDE list"))
	}
	return p.expect(lexer.TokenOperator, ")")
}

// isBareNumberToken reports whether the token is an unquoted number. The lexer
// emits numbers as identifiers, so a caller that means "a name" has to ask.
func isBareNumberToken(tok lexer.Token) bool {
	if tok.Type != lexer.TokenIdentifier || tok.Value == "" {
		return false
	}
	for _, r := range tok.Value {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// parseConstraintColumn reads one column of a key, the one at position in it.
func (p *Parser) parseConstraintColumn(position int) (ast.ConstraintColumn, error) {
	p.skipWhitespace()
	if p.current.MatchOperatorValue("(") {
		if p.target.grammar.Indexes.KeySharding {
			return p.parseHashGrouping(position)
		}
		return p.parseFunctionalKeyPart()
	}

	if isBareNumberToken(p.current) {
		return ast.ConstraintColumn{}, ptaherr.At(p.current.Start, fmt.Errorf(
			"%w, and %q is a number", errConstraintColumnNotAName, p.current.Value))
	}
	columnName, err := p.expectIdentifier()
	if err != nil {
		return ast.ConstraintColumn{}, fmt.Errorf("expected column name: %w", err)
	}
	column := ast.ConstraintColumn{Name: columnName}

	p.skipWhitespace()
	column.Prefix, err = p.readKeyColumnPrefix()
	if err != nil {
		return ast.ConstraintColumn{}, err
	}

	if err := p.readKeyColumnSharding(columnName, position); err != nil {
		return ast.ConstraintColumn{}, err
	}
	if p.current.MatchIdentifierValue("DESC") {
		column.Desc = true
		p.advance()
		p.skipWhitespace()
	} else if p.current.MatchIdentifierValue("ASC") {
		p.advance()
		p.skipWhitespace()
	}

	return column, nil
}

// readKeyColumnPrefix consumes a prefix length after a named key part.
func (p *Parser) readKeyColumnPrefix() (string, error) {
	if !p.current.MatchOperatorValue("(") {
		return "", nil
	}
	p.advance()
	p.skipWhitespace()
	if p.target.grammar.Keys.Options && !isBareNumberToken(p.current) {
		return "", ptaherr.At(p.current.Start, fmt.Errorf("expected a positive column prefix length"))
	}
	prefix, err := p.expectIdentifier()
	if err != nil {
		return "", fmt.Errorf("expected column prefix length: %w", err)
	}
	if p.target.grammar.Keys.Options {
		size, err := strconv.ParseUint(prefix, 10, 64)
		if err != nil || size == 0 {
			return "", fmt.Errorf("column prefix length must be a positive integer, got %q", prefix)
		}
		prefix = strconv.FormatUint(size, 10)
	}
	p.skipWhitespace()
	if err := p.expect(lexer.TokenOperator, ")"); err != nil {
		return "", fmt.Errorf("expected ')' after column prefix length: %w", err)
	}
	p.skipWhitespace()
	return prefix, nil
}

// readKeyColumnSharding reads HASH or a direction after a key's column on a
// dialect that splits the table by it, where position is the place of the
// column in the key. YugabyteDB hashes the first column of a primary key and
// orders the others unless told otherwise, and a hash serves no range or order.
// The model has no place for the word on a key, as it has on a key of CREATE
// INDEX, so a word that says what the server does anyway is read, and any other
// is refused: read without its ASC, PRIMARY KEY (id ASC) builds another table.
func (p *Parser) readKeyColumnSharding(column string, position int) error {
	if !p.target.grammar.Indexes.KeySharding {
		return nil
	}
	implied, others := "HASH", []string{"ASC", "DESC"}
	if position > 0 {
		implied, others = "ASC", []string{"HASH", "DESC"}
	}
	if p.current.MatchIdentifierValue(implied) {
		p.advance()
		p.skipWhitespace()
		return nil
	}
	for _, word := range others {
		if p.current.MatchIdentifierValue(word) {
			return ptaherr.At(p.current.Start, fmt.Errorf("%w: %s after the key column %s decides how %s splits the table, "+
				"and Ptah reads it on a key of CREATE INDEX alone; leave it out for the server's default, "+
				"a hash of the first column and an ascending order of the others",
				ptaherr.ErrUnsupportedFeature, word, column, p.dialect))
		}
	}
	return nil
}

// readTableElementKind reads the keyword that opens a table element and hands
// the rest of it to the handler for that kind.
//
// It answers whether the element turned out to be an index rather than a
// constraint, and the access method an index carries: empty for a plain
// KEY/INDEX, and the introducing keyword itself -- SPATIAL or FULLTEXT -- for
// one that names a method.
func (p *Parser) readTableElementKind(constraint *ast.ConstraintNode) (bool, string, error) {
	constraintType := strings.ToUpper(p.current.Value)
	switch constraintType {
	case "PRIMARY":
		return false, "", p.handleTableConstraintPrimaryKey(constraint)
	case "UNIQUE":
		return false, "", p.handleTableConstraintUnique(constraint)
	case "FOREIGN":
		return false, "", p.handleTableConstraintForeignKey(constraint)
	case "CHECK":
		p.handleTableConstraintCheck(constraint)
		return false, "", nil
	case "SPATIAL", "FULLTEXT":
		return true, constraintType, p.handleTableConstraintTypedIndex(constraint)
	case "INDEX", "KEY":
		p.handleTableConstraintIndex(constraint)
		return true, "", nil
	default:
		return false, "", ptaherr.At(p.current.Start, fmt.Errorf(
			"unsupported constraint type: %s", constraintType))
	}
}

// uniqueCarriesAccessMethod reports whether a table-body UNIQUE asked for an
// access method, which is another thing a schemamodel.Constraint cannot hold.
//
// It is the same promotion a prefix length and a direction already take
// (stokaro/ptah#2770): the element becomes the unique INDEX the server builds,
// where ast.IndexNode.Type has somewhere to keep the method. Dropping it
// instead was visible on MariaDB, which records and prints back the HASH a
// constraint had nowhere to carry (stokaro/ptah#2825).
func (p *Parser) uniqueCarriesAccessMethod(constraint *ast.ConstraintNode) bool {
	return constraint.Type == ast.UniqueConstraint && p.indexAccessMethod != ""
}

// uniqueCarriesIndexOptions reports whether a table-body UNIQUE carries a
// COMMENT or is invisible, which a schemamodel.Constraint cannot hold either.
// It takes the promotion [Parser.uniqueCarriesAccessMethod] takes: MySQL
// 8.4.11 and MariaDB 11.8.9 build a UNIQUE key as an index and keep both in
// STATISTICS.
func (p *Parser) uniqueCarriesIndexOptions(constraint *ast.ConstraintNode) bool {
	return constraint.Type == ast.UniqueConstraint && p.keyOptions.carriesIndexOptions()
}

// isFunctionalUnique reports whether a table element is a UNIQUE KEY carrying a
// functional key part, which is read as a unique INDEX rather than refused.
//
// It is what the server builds. Measured on MySQL 26.7,
// `UNIQUE KEY u ((a + 1))` yields one index named `u` with `NON_UNIQUE=0`, a
// null `COLUMN_NAME` and the expression in `EXPRESSION` -- an index with an
// expression key part and a uniqueness guarantee, which is exactly
// ast.IndexNode with Unique set. A schemamodel.Constraint holds column names
// and has nowhere for an expression, which is why carrying it there rendered
// `CONSTRAINT u UNIQUE (“)` and why stokaro/ptah#2795 refused it instead.
//
// A PRIMARY KEY is not promoted and stays refused: MySQL answers
// `ERROR 3756 The primary key cannot be a functional index`, so there is
// nothing to carry it to.
//
// The dialect is not asked here because parseFunctionalKeyPart has asked
// already -- only MySQL reaches this with an expression at all.
func isFunctionalUnique(constraint *ast.ConstraintNode) bool {
	if constraint.Type != ast.UniqueConstraint {
		return false
	}
	for _, column := range constraint.ColumnParts {
		if column.Expr != "" || column.Prefix != "" || column.Desc {
			return true
		}
	}
	return false
}

// refuseFunctionalConstraintPart rejects a functional key part on a table
// element that is a constraint rather than an index.
//
// Two different reasons meet here, and the message says which one applies.
//
// A PRIMARY KEY is the engine's own refusal: MySQL accepts `KEY ((a + 1))` and
// `UNIQUE KEY u ((a + 1))` and answers `ERROR 3756 (HY000): The primary key
// cannot be a functional index` -- measured on 8.4 -- so a reader that
// generalized from the accepting rows would take a table the engine it was
// written for cannot create.
//
// A UNIQUE is Ptah's: a table-body UNIQUE becomes a schemamodel.Constraint,
// which carries column names and has nowhere to keep an expression. Accepting
// it rendered `CONSTRAINT u UNIQUE (“)` -- the expression gone and an empty
// identifier in its place, which no engine takes. Refusing loudly is the
// policy's answer for a construct Ptah cannot yet model, and carrying it
// through as a unique index is stokaro/ptah#2793.
func refuseFunctionalConstraintPart(constraint *ast.ConstraintNode) error {
	expression := ""
	for _, column := range constraint.ColumnParts {
		if column.Expr != "" {
			expression = column.Expr
			break
		}
	}
	if expression == "" {
		return nil
	}
	if constraint.Type == ast.PrimaryKeyConstraint {
		return fmt.Errorf(
			"a PRIMARY KEY cannot be a functional index: the key part (%s) is an expression",
			expression)
	}
	return fmt.Errorf(
		"a functional key part is not carried on a %s: the part (%s) is an expression, "+
			"and only an index keeps one",
		describeConstraintKind(constraint.Type), expression)
}

// describeConstraintKind names a constraint in the refusal above.
func describeConstraintKind(kind ast.ConstraintType) string {
	if kind == ast.UniqueConstraint {
		return "UNIQUE constraint"
	}
	return "table constraint"
}

// parseFunctionalKeyPart reads MySQL's functional key part -- an expression
// written where a key part's column name goes, as in `KEY k ((a + 1))`.
//
// Only MySQL has them, and the dialect decides here rather than later: MariaDB
// 11.8 answers `ERROR 1064` to every spelling, named or unnamed, in an ordinary
// key and in a unique one alike, so a reader that accepted the syntax for it
// would take a document that engine cannot run.
//
// A reader with no dialect also refuses. The syntax is unambiguous, but a
// dialect-neutral document is one meant to render anywhere, and this renders on
// one engine.
func (p *Parser) parseFunctionalKeyPart() (ast.ConstraintColumn, error) {
	if !p.target.grammar.Keys.FunctionalParts {
		return ast.ConstraintColumn{}, ptaherr.At(p.current.Start, fmt.Errorf(
			"a functional key part is MySQL's alone; %s has no such syntax", describeFunctionalKeyDialect(p.dialect)))
	}
	expression, err := p.collectParenthesizedBody("functional key part")
	if err != nil {
		return ast.ConstraintColumn{}, err
	}
	if expression == "" {
		return ast.ConstraintColumn{}, ptaherr.At(p.current.Start, fmt.Errorf(
			"a functional key part declares no expression"))
	}
	column := ast.ConstraintColumn{Expr: expression}

	p.skipWhitespace()
	if p.current.MatchIdentifierValue("DESC") {
		column.Desc = true
		p.advance()
		p.skipWhitespace()
	} else if p.current.MatchIdentifierValue("ASC") {
		p.advance()
		p.skipWhitespace()
	}
	return column, nil
}

// describeFunctionalKeyDialect names the target in the refusal above, so the
// message says which engine is being written for rather than only that the
// syntax was rejected.
func describeFunctionalKeyDialect(dialect string) string {
	if dialect == "" {
		return "a dialect-neutral document"
	}
	return dialect
}

func (p *Parser) handleTableForeignKey(constraint *ast.ConstraintNode) error {
	if constraint.Type != ast.ForeignKeyConstraint {
		return nil
	}
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "REFERENCES"); err != nil {
		return fmt.Errorf("expected REFERENCES after FOREIGN KEY: %w", err)
	}

	at := p.current.Start
	fkRef, err := p.parseForeignKeyReference(constraint.Columns, &constraint.Facets)
	if err != nil {
		return err
	}
	if err := p.checkPeriodSides(fkRef, at); err != nil {
		return err
	}
	constraint.Reference = fkRef
	return nil
}

func (p *Parser) handleTableCheck(constraint *ast.ConstraintNode) error {
	if constraint.Type != ast.CheckConstraint {
		return nil
	}
	if p.target.grammar.Constraints.BareCheck {
		expr, err := p.parseBareCheckCondition()
		if err != nil {
			return err
		}
		constraint.Expression = expr
		return nil
	}
	expr, err := p.parseCheckExpressionOnPath()
	if err != nil {
		return err
	}
	constraint.Expression = expr
	return nil
}

// parseBareCheckCondition reads a table CHECK's condition on an engine whose
// grammar takes one without parentheses: ClickHouse prints
// `CONSTRAINT c CHECK v > 0` and, on 24.10, `CHECK (v + w) > 1`. The
// condition runs to the end of the table element, a comma or the closing
// parenthesis of the table body at its own depth. A condition that one pair
// of parentheses encloses whole reads as parseCheckExpression reads it, so
// `CHECK (v > 0)` and `CHECK v > 0` are one condition.
//
// The condition holds no line comment, as [Parser.captureExpression] reads
// it: written back as `CHECK (v > 0 -- note)`, the comment would take the
// closing parenthesis with it.
func (p *Parser) parseBareCheckCondition() (string, error) {
	tokens, start, err := p.captureTokens(p.endsBareCheck, "CHECK condition")
	if err != nil {
		return "", err
	}
	if inner, ok := enclosedWhole(tokens); ok {
		tokens = inner
	}
	condition := lexer.SourceText(tokens)
	if condition == "" {
		return "", ptaherr.At(start, errors.New("expected a condition after CHECK"))
	}
	return condition, nil
}

// endsBareCheck reports whether the current token ends a bare CHECK condition
// at the condition's depth: a comma before the next table element, a
// semicolon, or the end of the input. The closing parenthesis of the table
// body ends it too, which captureExpression sees as a parenthesis it did not
// open.
func (p *Parser) endsBareCheck() bool {
	return p.current.Type == lexer.TokenEOF || p.current.Type == lexer.TokenSemicolon ||
		p.current.MatchOperatorValue(",")
}

// alterIndexKind names an index in the ALTER refusal. A plain index has no
// access method, and joining the empty string onto " INDEX" spelled the refusal
// "ADD  INDEX", with two spaces.
func alterIndexKind(method string) string {
	if method == "" {
		return "INDEX"
	}
	return strings.ToUpper(method) + " INDEX"
}

// indexPartsFromConstraintColumns carries a table-level index's per-column
// attributes across from the constraint shape the column-list parser fills.
//
// The two structs describe the same thing for an index declared in a column
// list. ast.IndexPart still carries more than this syntax produces -- an
// operator class and a NULLS ordering -- but the expression is no longer among
// them: MySQL's functional key part, `KEY k ((a + 1))`, arrives here as a
// ConstraintColumn with Expr set and Name empty (stokaro/ptah#2758).
func indexPartsFromConstraintColumns(columns []ast.ConstraintColumn) []ast.IndexPart {
	if len(columns) == 0 {
		return nil
	}
	parts := make([]ast.IndexPart, 0, len(columns))
	for _, column := range columns {
		parts = append(parts, ast.IndexPart{
			Name:   column.Name,
			Expr:   column.Expr,
			Prefix: column.Prefix,
			Desc:   column.Desc,
		})
	}
	return parts
}

// addTableConstraintOrIndex routes what parseTableConstraint read.
//
// A constraint alone and an index alone are the two ordinary answers. Both are
// non-nil for one element: a FOREIGN KEY carrying the MySQL family's optional
// name, which declares the index that backs it as well as the key itself. The
// index is added first, so the declared order matches the order the engine
// reports -- the backing index exists to serve the key.
func addTableConstraintOrIndex(table *ast.CreateTableNode, constraint *ast.ConstraintNode, index *ast.IndexNode) {
	if index != nil {
		index.Table = table.Name
		table.AddIndex(index)
	}
	if constraint != nil {
		table.AddConstraint(constraint)
	}
}

// parseTableConstraint parses one table-level element from the column list.
//
// It returns EITHER a constraint or an index, never both, because MySQL spells
// two different things in the same position: `UNIQUE (a)` is a guarantee about
// the data and `KEY (a)` is an access path. Returning both as
// ast.UniqueConstraint makes a plain KEY a uniqueness promise nobody made
// (stokaro/ptah#2713, stokaro/ptah#2711).
//
// The index is built at the end rather than in the keyword handler because the
// name, the column list and the access method are parsed by the same code for
// both shapes; only the node they land in differs.
func (p *Parser) parseTableConstraint() (*ast.ConstraintNode, *ast.IndexNode, error) {
	p.skipWhitespace()

	constraint := &ast.ConstraintNode{}

	// Check for CONSTRAINT name
	if err := p.handleTableConstraintName(constraint); err != nil {
		return nil, nil, err
	}

	if p.addingConstraint && p.current.MatchIdentifierValue("NOT") && p.takesAddNotNull() {
		return nil, nil, p.readAddedNotNull(constraint.Name)
	}
	if !p.addingConstraint && p.current.MatchIdentifierValue("NOT") && p.takesTableNotNull() {
		return nil, nil, p.readTableNotNull(constraint.Name)
	}
	return p.parseConstraintAfterName(constraint)
}

// parseConstraintAfterName parses a table element from the word after its optional
// CONSTRAINT name.
func (p *Parser) parseConstraintAfterName(constraint *ast.ConstraintNode) (*ast.ConstraintNode, *ast.IndexNode, error) {
	// Parse constraint type
	if p.current.Type != lexer.TokenIdentifier {
		return nil, nil, ptaherr.At(p.current.Start, fmt.Errorf("expected constraint type, got %s", p.current.Type))
	}

	p.keyOptions = keyOptions{}
	p.definitions++
	isIndex, indexMethod, err := p.readTableElementKind(constraint)
	if err != nil {
		return nil, nil, err
	}

	p.skipWhitespace()
	if !isIndex && p.opensKeyUsingIndex(constraint) {
		return p.parseKeyUsingIndex(constraint)
	}
	if constraint.Type == ast.UniqueConstraint {
		constraint.NullsDistinct, err = p.parseNullsDistinctClause()
		if err != nil {
			return nil, nil, err
		}
		p.skipWhitespace()
	}

	// Parse column list for PRIMARY KEY, UNIQUE, FOREIGN KEY
	err = p.parseTableColumnList(constraint, p.parseConstraintColumn)
	if err != nil {
		return nil, nil, err
	}
	// Before the unique-index decision below, which reads the access method a
	// USING clause after the parts asks for.
	optionKind := tableElementKind(constraint)
	if isIndex {
		optionKind = indexElement
	}
	if err := p.readTableElementOptions(constraint, optionKind, indexMethod); err != nil {
		return nil, nil, err
	}

	// Only a real constraint is asked. ast.PrimaryKeyConstraint is the zero
	// value of ConstraintType, and the KEY/INDEX branch never sets a type, so
	// asking every element would refuse an ordinary functional key as though it
	// were a primary one.
	uniqueIndex := false
	if !isIndex {
		if isFunctionalUnique(constraint) || p.uniqueCarriesAccessMethod(constraint) ||
			p.uniqueCarriesIndexOptions(constraint) {
			isIndex, uniqueIndex = true, true
		} else if err := refuseFunctionalConstraintPart(constraint); err != nil {
			return nil, nil, err
		}
	}

	kind := tableElementKind(constraint)
	if isIndex {
		kind = indexElement
	}
	if err := p.refuseKeyIndexClause(kind); err != nil {
		return nil, nil, err
	}

	if err := p.readConstraintClauses(constraint, kind); err != nil {
		return nil, nil, err
	}

	if isIndex {
		return nil, p.tableIndex(constraint, indexMethod, uniqueIndex), nil
	}

	return constraint, p.foreignKeyBackingIndex(constraint), nil
}

// tableIndex builds the index a key element of a table body declares, from
// the columns read into constraint and the options read since.
func (p *Parser) tableIndex(constraint *ast.ConstraintNode, indexMethod string, unique bool) *ast.IndexNode {
	index := &ast.IndexNode{
		Name:    constraint.Name,
		Columns: constraint.Columns,
		// The per-column attributes travel too. parseConstraintColumn
		// already reads MySQL's prefix length and DESC into
		// ast.ConstraintColumn, and dropping them here would keep the index
		// but silently flatten `KEY k (name(7) DESC)` into `KEY k (name)` --
		// a different index that applies cleanly.
		Parts: indexPartsFromConstraintColumns(constraint.ColumnParts),
		// A prefix kind and an access method never meet on one index --
		// SPATIAL and FULLTEXT take no USING clause -- so one field holds
		// whichever the element asked for. mysqlindex reads both questions
		// out of it.
		Type:      cmp.Or(indexMethod, p.indexAccessMethod),
		Unique:    unique,
		Comment:   p.keyOptions.comment,
		Invisible: p.keyOptions.invisible,
	}
	p.keyOptions.hold(&index.Facets, "index "+index.Name)
	return index
}

// opensKeyUsingIndex reports whether a PRIMARY KEY or UNIQUE element names an
// existing index where its column list would open: `UNIQUE USING INDEX i`.
func (p *Parser) opensKeyUsingIndex(constraint *ast.ConstraintNode) bool {
	if constraint.Type != ast.PrimaryKeyConstraint && constraint.Type != ast.UniqueConstraint {
		return false
	}
	return p.current.MatchIdentifierValue("USING") && p.nextIsWord("INDEX")
}

// parseKeyUsingIndex reads the rest of PostgreSQL's `ADD [CONSTRAINT name]
// {UNIQUE | PRIMARY KEY} USING INDEX index`: the index, unqualified, and the
// deferral clauses. The key's columns are the index's, so none are read; the
// reader of the schema takes them from the index; see
// [ast.ConstraintNode.UsingIndex].
//
// PostgreSQL 18.6 takes the clause in ALTER TABLE ... ADD alone and answers
// `cannot use an existing index in CREATE TABLE` in a table body. It takes no
// INCLUDE, NULLS or WITH clause beside it, since those are the index's, and
// answers a qualified index name with a syntax error: the index is in the
// table's schema. A dialect whose grammar lacks the clause refuses it.
func (p *Parser) parseKeyUsingIndex(constraint *ast.ConstraintNode) (*ast.ConstraintNode, *ast.IndexNode, error) {
	kind := tableElementKind(constraint)
	start := p.current.Start
	if !p.addingConstraint {
		return nil, nil, ptaherr.At(start, fmt.Errorf(
			"%s USING INDEX: an existing index becomes a key only in ALTER TABLE ... ADD, "+
				"and PostgreSQL 18.6 answers `cannot use an existing index in CREATE TABLE`", kind))
	}
	if p.target.known && !p.target.grammar.AlterTable.KeyUsingIndex {
		return nil, nil, ptaherr.At(start, fmt.Errorf(
			"%s USING INDEX: a key made of an existing index is PostgreSQL's clause, "+
				"which the %s dialect does not take; list the key's columns", kind, p.dialect))
	}
	p.advance()
	p.skipWhitespace()
	p.advance()
	p.skipWhitespace()
	name, err := p.expectIdentifier()
	if err != nil {
		return nil, nil, fmt.Errorf("expected an index name after %s USING INDEX: %w", kind, err)
	}
	p.skipWhitespace()
	if p.current.MatchOperatorValue(".") {
		return nil, nil, ptaherr.At(p.current.Start, fmt.Errorf(
			"%s USING INDEX: the index is named without its schema, since it is in the table's, "+
				"and PostgreSQL 18.6 answers a qualified name with a syntax error", kind))
	}
	constraint.UsingIndex = name
	if err := p.readConstraintTail(constraint, kind); err != nil {
		return nil, nil, err
	}
	return constraint, nil, nil
}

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

// captureExpression returns the source text of the expression starting at the
// current token, as written, together with the offset it started at.
//
// It stops at the first top-level token stop accepts, so a caller decides what
// ends its expression: the next table clause, the TYPE keyword of a skipping
// index, the end of the statement. Bracketed sub-expressions are stepped over,
// because `ORDER BY (a, b)`, `TYPE set(100)` and `CHECK arr != [1, 2]` all
// carry the stop tokens' company inside brackets that are part of the value.
// A bracket the statement ends without closing is refused under label.
//
// The text ends at the expression's last token and holds no line comment; see
// [lexer.SourceText]. Read with the comment, `ORDER BY id -- key` renders as a
// sort key that comments out the rest of its statement.
func (p *Parser) captureExpression(stop func() bool, label string) (value string, start int, err error) {
	tokens, start, err := p.captureTokens(stop, label)
	return lexer.SourceText(tokens), start, err
}

// captureTokens returns the tokens of the expression starting at the current
// token, white space and comments included, and the offset it started at, as
// [Parser.captureExpression] reads them.
func (p *Parser) captureTokens(stop func() bool, label string) (tokens []lexer.Token, start int, err error) {
	p.skipWhitespace()
	start = p.current.Start
	depth, open := 0, 0
	for p.current.Type != lexer.TokenEOF && (depth == 0 || !p.endsGroups()) {
		if opensGroup(p.current) {
			if depth == 0 {
				open = p.current.Start
			}
			depth++
		}
		if closesGroup(p.current) {
			depth--
			// A closing bracket below the level this expression opened
			// belongs to whatever contains it, not to the value.
			if depth < 0 {
				break
			}
		}
		if depth == 0 && stop() {
			break
		}
		tokens = append(tokens, p.current)
		p.advance()
	}
	if depth > 0 {
		return nil, start, unterminatedGroup(open, label)
	}
	return tokens, start, nil
}

// opensGroup reports a bracket that opens a group a captured expression steps
// over: a parenthesis, or the `[` of an array literal or an element access.
// SHOW CREATE TABLE prints `CHECK arr != [1, 2]` on ClickHouse, and counted
// by parentheses alone, the comma inside the array ends the condition. A
// brace is not one: ClickHouse reads `{...}` in DDL as a query parameter and
// prints a map as `map('a', 1)`.
func opensGroup(token lexer.Token) bool {
	return token.MatchOperatorValue("(") || token.MatchOperatorValue("[")
}

// closesGroup reports a bracket that closes a group [opensGroup] opened.
func closesGroup(token lexer.Token) bool {
	return token.MatchOperatorValue(")") || token.MatchOperatorValue("]")
}

// enclosedWhole returns the tokens inside the one pair of parentheses that
// encloses all of tokens, and false when no pair does: `(v > 0)` is enclosed
// whole, and `(v + w) > 1` and `(v) > (w)` are not.
func enclosedWhole(tokens []lexer.Token) ([]lexer.Token, bool) {
	first, last := -1, -1
	for i := range tokens {
		if tokens[i].Type != lexer.TokenWhitespace && tokens[i].Type != lexer.TokenComment {
			if first < 0 {
				first = i
			}
			last = i
		}
	}
	if first < 0 || first == last || !tokens[first].MatchOperatorValue("(") || !tokens[last].MatchOperatorValue(")") {
		return nil, false
	}
	depth := 0
	for i := first; i < last; i++ {
		if tokens[i].MatchOperatorValue("(") {
			depth++
		}
		if tokens[i].MatchOperatorValue(")") {
			depth--
		}
		if depth == 0 {
			return nil, false
		}
	}
	return tokens[first+1 : last], true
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

// sqlStringContent is value without the single quotes of a SQL string
// literal, each quote doubled inside it read as one, or value unchanged when
// it is not one: `'3 days'` is `3 days`.
func sqlStringContent(value string) string {
	if len(value) < 2 || value[0] != '\'' || value[len(value)-1] != '\'' {
		return value
	}
	return strings.ReplaceAll(value[1:len(value)-1], "''", "'")
}

// parseAlterStatement dispatches on the keyword after ALTER, the way
// [Parser.parseDropStatement] does for DROP.
//
// The branch has to come before the TABLE expectation. Reading TABLE straight
// after ALTER leaves ALTER DEFAULT PRIVILEGES unreadable, and that costs more
// than a .sql file an author hand-wrote: `ptah db read` renders the statement,
// so a parser that cannot read it cannot read Ptah's own output back.
func (p *Parser) parseAlterStatement() (ast.Node, error) {
	if err := p.expect(lexer.TokenIdentifier, "ALTER"); err != nil {
		return nil, err
	}

	p.skipWhitespace()

	if p.current.Type != lexer.TokenIdentifier {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected ALTER target, got %s", p.current.Type))
	}

	target := strings.ToUpper(p.current.Value)
	switch target {
	case "ROLE":
		if p.target.grammar.Forms.AlterRoleMember {
			return p.parseAlterRoleMember()
		}
		return nil, p.refuseHead(p.current.Start, "ALTER", target, "unsupported ALTER target: %s")
	case "TABLE":
		return p.parseAlterTable()
	case "DATABASE":
		if !p.target.schemaAttributes {
			return nil, p.refuseHead(p.current.Start, "ALTER", target, "unsupported ALTER target: %s")
		}
		p.advance()
		attributes, err := p.parseSchemaAttributes("ALTER DATABASE")
		if err != nil {
			return nil, err
		}
		if attributes.charset == "" {
			return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected CHARACTER SET after ALTER DATABASE"))
		}
		return &ast.CreateDatabaseNode{Name: p.usedDatabase, Charset: attributes.charset, Collate: attributes.collate}, nil
	case "INDEX":
		switch p.target.grammar.Indexes.Alter {
		case descriptor.AlterIndexRename:
			return p.parseAlterIndex()
		case descriptor.AlterIndexVisibility:
			return p.parseCockroachAlterIndex()
		}
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("unsupported ALTER target: %s", target))
	case "SEQUENCE":
		return p.parseAlterSequence()
	case "SCHEMA", "TYPE", "DOMAIN", "FUNCTION", "PROCEDURE", "VIEW", "MATERIALIZED", "PUBLICATION":
		return p.parseAlterOwnerTo(target)
	case "TRIGGER":
		if p.readsPLSQLTriggers() {
			return p.parsePLSQLAlterTrigger()
		}
		return nil, p.refuseHead(p.current.Start, "ALTER", target, "unsupported ALTER target: %s")
	default:
		return nil, p.refuseHead(p.current.Start, "ALTER", target, "unsupported ALTER target: %s")
	}
}

func (p *Parser) readAlterTableIfExists() (bool, error) {
	if !p.current.MatchIdentifierValue("IF") || !p.nextIsWord("EXISTS") {
		return false, nil
	}
	if p.target.known && !p.target.grammar.AlterTableIfExists {
		return false, ptaherr.At(p.current.Start, fmt.Errorf("%w: ALTER TABLE IF EXISTS is not supported on %s", ptaherr.ErrUnsupportedFeature, p.dialect))
	}
	if err := p.expectWords("IF", "EXISTS"); err != nil {
		return false, err
	}
	p.skipWhitespace()
	return true, nil
}

// parseAlterTable parses the ALTER TABLE statement, with ALTER consumed and
// TABLE current. The table name and operations are common grammar; owners
// may claim whole statements or individual operations.
func (p *Parser) parseAlterTable() (ast.Node, error) {
	if err := p.expect(lexer.TokenIdentifier, "TABLE"); err != nil {
		return nil, err
	}

	p.skipWhitespace()

	guarded, err := p.readAlterTableIfExists()
	if err != nil {
		return nil, err
	}
	if p.current.MatchIdentifierValue("ONLY") {
		p.advance()
		p.skipWhitespace()
	}

	// Get table name
	tableName, err := p.parseFoundName("table name", pathRelation)
	if err != nil {
		return nil, err
	}

	p.skipWhitespace()
	if p.current.MatchIdentifierValue("OWNER") && p.readsOwnerTo(descriptor.OwnerKindTable) {
		role, err := p.readOwnerTo("ALTER TABLE")
		if err != nil {
			return nil, err
		}
		kind := p.pathObjects[p.pathKey(pathRelation, tableName)]
		if (kind == descriptor.OwnerKindView || kind == descriptor.OwnerKindMaterializedView) && p.managesOwner(kind) {
			return ast.NewAlterOwner(kind, tableName, role), nil
		}
		return nil, nil
	}

	alterNode := &ast.AlterTableNode{
		IfExists:   guarded,
		Name:       tableName,
		Operations: make([]ast.AlterOperation, 0),
	}

	// Parse alter operations
	for {
		p.skipWhitespace()

		if p.isAtEnd() || p.current.Type == lexer.TokenSemicolon {
			break
		}

		clause := p.current
		operations, err := p.parseAlterOperation(tableName)
		if err != nil {
			return nil, err
		}
		alterNode.Operations = append(alterNode.Operations, operations...)

		p.skipWhitespace()

		if p.target.grammar.AlterTable.AddSequence {
			next, err := p.nextAddClause(clause)
			if err != nil {
				return nil, err
			}
			if next {
				continue
			}
			break
		}
		// Check for comma (multiple operations)
		if p.current.Type == lexer.TokenOperator && p.current.Value == "," {
			p.advance()
			continue
		}

		break
	}

	return alterNode, nil
}

// nextAddClause reports whether another clause of an ALTER TABLE follows the
// one that began with clause, on an engine that writes its ADD clauses one
// after another ([descriptor.AlterTableGrammar.AddSequence]). Measured on
// Oracle Free 23.26: `ADD (i NUMBER) ADD (j NUMBER)`, `ADD m NUMBER ADD n
// NUMBER` and `ADD CONSTRAINT c4 CHECK (x > -1) ADD (r NUMBER)` run; `ADD (k
// NUMBER), ADD (l NUMBER)` answers ORA-01735, `ADD (p NUMBER) DROP COLUMN i`
// ORA-12987, `ADD (d NUMBER) DROP CONSTRAINT cu` and `DROP COLUMN w ADD (a
// NUMBER)` ORA-03048, `ADD (b NUMBER) RENAME COLUMN y TO y2` ORA-23290, and
// `ADD (f NUMBER) RENAME TO ou2` ORA-14047.
func (p *Parser) nextAddClause(clause lexer.Token) (bool, error) {
	switch {
	case p.isAtEnd() || p.current.Type == lexer.TokenSemicolon:
		return false, nil
	case p.current.MatchOperatorValue(","):
		return false, ptaherr.At(p.current.Start, fmt.Errorf(
			"ALTER TABLE: %s writes its clauses one after another, and refuses a comma between them", p.dialect))
	case !clause.MatchIdentifierValue("ADD") || !p.current.MatchIdentifierValue("ADD"):
		return false, ptaherr.At(p.current.Start, fmt.Errorf(
			"ALTER TABLE: %s takes a clause after another only when both are ADD clauses, got %s after %s",
			p.dialect, strings.ToUpper(p.current.Value), strings.ToUpper(clause.Value)))
	}
	return true, nil
}

// endsAddClause reports whether the next ADD clause of an ALTER TABLE begins at
// the current word, on an engine that writes its ADD clauses one after another
// ([Parser.nextAddClause]). ADD opens no column clause, so a column definition
// ends there.
func (p *Parser) endsAddClause() bool {
	return p.target.grammar.AlterTable.AddSequence && p.current.MatchIdentifierValue("ADD")
}

func (p *Parser) parseDropStatement() (ast.Node, error) {
	if err := p.expect(lexer.TokenIdentifier, "DROP"); err != nil {
		return nil, err
	}

	p.skipWhitespace()

	if p.current.Type != lexer.TokenIdentifier {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected DROP target, got %s", p.current.Type))
	}

	target := strings.ToUpper(p.current.Value)
	switch {
	case p.atTableKeyword():
		return p.parseDropTable()
	case target == "INDEX":
		return p.parseDropIndex()
	default:
		return p.parseDropObject(target)
	}
}

// atTableKeyword reports whether the current word is TABLE, or TABLES where
// DROP and RENAME take it as another spelling
// ([descriptor.StatementForms.PluralTables]).
func (p *Parser) atTableKeyword() bool {
	return p.current.MatchIdentifierValue("TABLE") ||
		(p.current.MatchIdentifierValue("TABLES") && (!p.target.known || p.target.grammar.Forms.PluralTables))
}

// parseDropTable reads DROP TABLE, with the cursor on its TABLE.
func (p *Parser) parseDropTable() (*ast.DropTableNode, error) {
	p.advance()
	p.skipWhitespace()

	ifExists := false
	if p.current.MatchIdentifierValue("IF") {
		p.advance()
		p.skipWhitespace()
		if err := p.expect(lexer.TokenIdentifier, "EXISTS"); err != nil {
			return nil, fmt.Errorf("expected EXISTS after DROP TABLE IF: %w", err)
		}
		p.skipWhitespace()
		ifExists = true
	}

	form, described := p.dropForm(descriptor.DropKindTable)
	if !described {
		form.List = true
	}
	tableNames, err := p.parseDropTableNames(form)
	if err != nil {
		return nil, err
	}

	dropTable := ast.NewDropTable(tableNames[0]).SetNames(tableNames)
	if ifExists {
		dropTable.SetIfExists()
	}

	p.skipWhitespace()
	if p.current.MatchIdentifierValue("CASCADE") {
		dropTable.SetCascade()
		p.advance()
	} else if p.current.MatchIdentifierValue("RESTRICT") {
		p.advance()
	}
	if described {
		p.parseDropSync(form)
	}
	if err := p.endStatement("DROP TABLE"); err != nil {
		return nil, err
	}
	return dropTable, nil
}

func (p *Parser) parseDropTableNames(form descriptor.Drop) ([]string, error) {
	var names []string
	for {
		tableName, err := p.parseTableName("table name")
		if err != nil {
			return nil, err
		}
		names = append(names, tableName)

		p.skipWhitespace()
		if !form.List || !p.current.MatchOperatorValue(",") {
			return names, nil
		}
		p.advance()
		p.skipWhitespace()
	}
}

// parseDropIndex parses a DROP INDEX statement into an [ast.DropIndexNode].
//
// One grammar covers every dialect Ptah renders a DROP INDEX for, because the
// forms differ in which optional clauses they use rather than in what a clause
// means:
//
//	PostgreSQL   DROP INDEX [CONCURRENTLY] [IF EXISTS] [schema.]index [CASCADE|RESTRICT]
//	SQLite       DROP INDEX [IF EXISTS] [schema.]index
//	MySQL        DROP INDEX index ON [schema.]table
//	MariaDB      DROP INDEX [IF EXISTS] index ON [schema.]table
//	SQL Server   DROP INDEX [IF EXISTS] index ON [schema.]table
//	CockroachDB  DROP INDEX [IF EXISTS] [schema.]table@index [CASCADE|RESTRICT]
//
// SQL Server's backward-compatible `DROP INDEX table.index` is the one form
// where a qualified name with no ON is not a schema-qualified index; see
// [Parser.rejectSQLServerTableQualifiedIndex] for why it is refused.
//
// ClickHouse has no DROP INDEX statement -- Ptah renders its index drops as
// ALTER TABLE ... DROP INDEX, which [Parser.parseAlterStatement] handles -- so
// it needs nothing here.
//
// The two halves of the grammar decide between them where the schema qualifier
// lands, which is the whole point of parsing the statement: the first three
// forms name the index in its own namespace and no table, the last three name
// the table and leave the index bare. See [ast.DropIndexNode.Name].
//
// A statement this function returns an error for contributes no schema change
// to callers such as migration/lint, so every form it declines is declined
// loudly rather than half-recorded. PostgreSQL's multi-index `DROP INDEX a, b`
// is the other one: [ast.DropIndexNode] models a single index, and accepting
// the list would record only its first name and report one change where two
// happened.
func (p *Parser) parseDropIndex() (*ast.DropIndexNode, error) {
	if err := p.expect(lexer.TokenIdentifier, "INDEX"); err != nil {
		return nil, err
	}

	p.skipWhitespace()

	concurrently := false
	if p.current.MatchIdentifierValue("CONCURRENTLY") {
		concurrently = true
		p.advance()
		p.skipWhitespace()
	}

	ifExists := false
	if p.current.MatchIdentifierValue("IF") {
		p.advance()
		p.skipWhitespace()
		if err := p.expect(lexer.TokenIdentifier, "EXISTS"); err != nil {
			return nil, fmt.Errorf("expected EXISTS after DROP INDEX IF: %w", err)
		}
		p.skipWhitespace()
		ifExists = true
	}

	name, table, err := p.parseDropIndexTarget()
	if err != nil {
		return nil, err
	}
	if table != "" {
		if err := p.onlineIndexOptions(); err != nil {
			return nil, err
		}
	}

	p.skipWhitespace()
	if p.current.MatchOperatorValue(",") {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("unsupported DROP INDEX with multiple index names"))
	}

	dropIndex := ast.NewDropIndex(name)
	if table != "" {
		dropIndex.SetTable(table)
	}
	if ifExists {
		dropIndex.SetIfExists()
	}
	if concurrently {
		dropIndex.SetConcurrently()
	}
	if p.current.MatchIdentifierValue("CASCADE") {
		dropIndex.SetCascade()
		p.advance()
		return dropIndex, nil
	}
	if p.current.MatchIdentifierValue("RESTRICT") {
		p.advance()
	}
	return dropIndex, nil
}

// parseDropIndexTarget reads the index a DROP INDEX names and, when the
// statement names one, its owning table. An empty table is the answer for the
// dialects whose grammar has no place to write one, not a failure to find it.
func (p *Parser) parseDropIndexTarget() (name, table string, err error) {
	start := p.current.Start
	first, err := p.parseQualifiedIdentifier("index name")
	if err != nil {
		return "", "", err
	}

	p.skipWhitespace()

	// CockroachDB writes the owning table first and joins it to the index with
	// `@`, so what was read above is the table and the index is still ahead.
	if p.current.MatchOperatorValue("@") {
		p.advance()
		p.skipWhitespace()
		indexName, err := p.expectIdentifier()
		if err != nil {
			return "", "", fmt.Errorf("expected index name after '@': %w", err)
		}
		return indexName, first, nil
	}

	if !p.current.MatchIdentifierValue("ON") {
		if err := p.rejectSQLServerTableQualifiedIndex(first); err != nil {
			return "", "", err
		}
		if p.target.grammar.Statements.SearchPath {
			parts, err := p.foundOnPath(start, sqlident.SplitQualified(first), pathRelation)
			return strings.Join(parts, "."), "", err
		}
		return first, "", nil
	}
	p.advance()
	p.skipWhitespace()
	tableName, err := p.parseTableName("table name")
	if err != nil {
		return "", "", err
	}
	return first, tableName, nil
}

// rejectSQLServerTableQualifiedIndex refuses a qualified DROP INDEX target that
// named no table, for a dialect where such a name is not a schema-qualified
// index, as the descriptor's Indexes.DropNamesTable states for SQL Server.
//
// SQL Server has no schema-qualified index names: an index lives in its table's
// namespace, and `DROP INDEX t.idx` is the backward-compatible spelling of
// `DROP INDEX idx ON t`. Recording the qualifier as a schema the way every other
// dialect's grammar means it would name an index `t.idx` that does not exist,
// render back as the single identifier "t.idx", and measure the drop against a
// schema called `t` -- a scope decision taken on an object nobody wrote.
//
// It is refused rather than decomposed because the change costs only the schema
// change count of a spelling Ptah never renders, where guessing wrong costs a
// wrong schema. Ptah renders SQL Server index drops as `DROP INDEX idx ON t`,
// which the ON branch above reads exactly.
func (p *Parser) rejectSQLServerTableQualifiedIndex(name string) error {
	if !p.target.grammar.Indexes.DropNamesTable {
		return nil
	}
	if ref, ok := tableref.Parse(name); ok && !ref.Qualified {
		return nil
	}
	return fmt.Errorf(
		"unsupported SQL Server DROP INDEX %q without ON: a qualified name there is table.index, not schema.index", name)
}

// parseAlterOperation parses one comma-separated clause of an ALTER TABLE.
//
// A clause is one operation, except the one [Parser.parseAddOperation]
// describes, so the answer is a list.
func (p *Parser) parseAlterOperation(table string) ([]ast.AlterOperation, error) {
	p.skipWhitespace()
	if operation, claimed := p.claimOwnerAlterOperation(table); claimed {
		return []ast.AlterOperation{operation}, nil
	}

	if p.current.Type != lexer.TokenIdentifier {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected ALTER operation, got %s", p.current.Type))
	}

	operation := strings.ToUpper(p.current.Value)
	if p.target.grammar.Keys.Options {
		switch operation {
		case "ALGORITHM", "LOCK":
			return nil, p.onlineOption()
		case "CHANGE":
			return p.parseChangeColumn()
		}
	}
	switch operation {
	case "ADD":
		return p.parseAddOperation()
	case "DROP":
		return oneOperation(p.parseDropOperation())
	case "ALTER":
		return p.alterObjectOperation()
	case "MODIFY":
		return oneOperation(p.parseModifyOperation())
	case "RENAME":
		return oneOperation(p.parseRenameOperation())
	case "VALIDATE":
		return oneOperation(p.parseValidateConstraintOperation())
	case "NOCHECK":
		if !p.targetHas(capability.DisabledConstraints) {
			return nil, ptaherr.At(p.current.Start, fmt.Errorf("unsupported ALTER operation: %s", operation))
		}
		return oneOperation(p.parseNoCheckConstraintOperation())
	case "ENABLE":
		if !p.target.grammar.Constraints.EnableValidate {
			return nil, ptaherr.At(p.current.Start, fmt.Errorf("unsupported ALTER operation: %s", operation))
		}
		return oneOperation(p.parseEnableConstraintOperation())
	case "REPLICA":
		if _, after, _ := p.namedWords(0, 1); len(after) == 1 && strings.EqualFold(after[0], "IDENTITY") {
			return nil, p.refuseReplicaIdentity(table)
		}
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("unsupported ALTER operation: %s", operation))
	default:
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("unsupported ALTER operation: %s", operation))
	}
}

func (p *Parser) alterObjectOperation() ([]ast.AlterOperation, error) {
	if p.readsKeyOptions() && (p.nextIsWord("INDEX") || p.nextIsWord("KEY")) {
		return oneOperation(p.parseAlterIndexVisibility())
	}
	if p.nextIsWord("CONSTRAINT") {
		return oneOperation(p.parseAlterConstraintOperation())
	}
	return oneOperation(p.parseAlterColumnOperation())
}

// parseAlterConstraintOperation reads ALTER CONSTRAINT name followed by the
// deferral clauses, which PostgreSQL takes to change when a foreign key is
// checked. A dialect without deferral refuses the clauses with its own message.
func (p *Parser) parseAlterConstraintOperation() (ast.AlterOperation, error) {
	if err := p.expect(lexer.TokenIdentifier, "ALTER"); err != nil {
		return nil, err
	}
	p.skipWhitespace()
	start := p.current.Start
	if err := p.expect(lexer.TokenIdentifier, "CONSTRAINT"); err != nil {
		return nil, err
	}
	p.skipWhitespace()
	name, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected constraint name: %w", err)
	}
	clauses, err := p.parseDeferral(nil)
	if err != nil {
		return nil, err
	}
	if !clauses.written {
		return nil, ptaherr.At(start, fmt.Errorf("ALTER CONSTRAINT: only [NOT] DEFERRABLE and INITIALLY DEFERRED | IMMEDIATE are supported"))
	}
	operation := &ast.AlterConstraintOperation{ConstraintName: name, Initially: clauses.timingWritten}
	switch {
	case clauses.notDeferrable:
		operation.Deferrable = new(false)
	case clauses.deferrable:
		operation.Deferrable = new(true)
	}
	return operation, nil
}

// parseValidateConstraintOperation reads VALIDATE CONSTRAINT name, which the
// PostgreSQL family takes to check the rows a constraint added NOT VALID left
// unchecked.
func (p *Parser) parseValidateConstraintOperation() (ast.AlterOperation, error) {
	start := p.current.Start
	if err := p.expect(lexer.TokenIdentifier, "VALIDATE"); err != nil {
		return nil, err
	}
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "CONSTRAINT"); err != nil {
		return nil, fmt.Errorf("expected CONSTRAINT after VALIDATE: %w", err)
	}
	if !p.target.takesNotValid() {
		return nil, ptaherr.At(start, fmt.Errorf("VALIDATE CONSTRAINT: the %s dialect takes no VALIDATE CONSTRAINT", dialectName(p.dialect)))
	}
	p.skipWhitespace()
	name, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected constraint name: %w", err)
	}
	return &ast.ValidateConstraintOperation{ConstraintName: name}, nil
}

// parseEnableConstraintOperation reads ENABLE [VALIDATE] CONSTRAINT name,
// which Oracle takes to check every row against a disabled or unvalidated
// CHECK or foreign key and to enforce it from then on, as VALIDATE CONSTRAINT
// completes one on the PostgreSQL family. ENABLE NOVALIDATE enforces the
// constraint without checking the rows the table holds, a state no
// declaration states, and is refused.
func (p *Parser) parseEnableConstraintOperation() (ast.AlterOperation, error) {
	p.advance()
	p.skipWhitespace()
	if p.current.MatchIdentifierValue("NOVALIDATE") {
		return nil, ptaherr.At(p.current.Start, errors.New(
			"ENABLE NOVALIDATE CONSTRAINT leaves the rows the table holds unchecked, a state no declaration states; "+
				"write ENABLE VALIDATE CONSTRAINT"))
	}
	if p.current.MatchIdentifierValue("VALIDATE") {
		p.advance()
		p.skipWhitespace()
	}
	if err := p.expect(lexer.TokenIdentifier, "CONSTRAINT"); err != nil {
		return nil, fmt.Errorf("expected CONSTRAINT after ENABLE: %w", err)
	}
	p.skipWhitespace()
	name, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected constraint name: %w", err)
	}
	return &ast.ValidateConstraintOperation{ConstraintName: name}, nil
}

// parseNoCheckConstraintOperation reads NOCHECK CONSTRAINT name, which
// disables a CHECK or foreign key on a target with
// [capability.DisabledConstraints]. NOCHECK CONSTRAINT ALL names no
// constraint the schema declares, and is refused where it is applied.
func (p *Parser) parseNoCheckConstraintOperation() (ast.AlterOperation, error) {
	p.advance()
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "CONSTRAINT"); err != nil {
		return nil, fmt.Errorf("expected CONSTRAINT after NOCHECK: %w", err)
	}
	p.skipWhitespace()
	name, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected constraint name: %w", err)
	}
	return &ast.DisableConstraintOperation{ConstraintName: name}, nil
}

func (p *Parser) parseRenameOperation() (ast.AlterOperation, error) {
	if err := p.expect(lexer.TokenIdentifier, "RENAME"); err != nil {
		return nil, err
	}
	p.skipWhitespace()

	if p.current.MatchIdentifierValue("COLUMN") {
		return p.parseRenameColumnOperation()
	}
	if p.current.MatchIdentifierValue("CONSTRAINT") {
		return p.parseRenameConstraintOperation()
	}
	if p.target.grammar.AlterTable.RenameIndex &&
		(p.current.MatchIdentifierValue("INDEX") || p.current.MatchIdentifierValue("KEY")) {
		return p.parseRenameIndexOperation()
	}
	if !p.current.MatchIdentifierValue("TO") {
		// PostgreSQL's COLUMN keyword is optional: RENAME a TO b renames a
		// column.
		return p.parseRenameColumnAfterKeyword()
	}

	p.advance()
	p.skipWhitespace()
	newName, err := p.parseRenamedTableName()
	if err != nil {
		return nil, err
	}
	return &ast.RenameTableOperation{NewName: newName}, nil
}

// parseRenameConstraintOperation parses RENAME CONSTRAINT old TO new.
func (p *Parser) parseRenameConstraintOperation() (*ast.RenameConstraintOperation, error) {
	p.advance()
	p.skipWhitespace()
	from, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected constraint name after RENAME CONSTRAINT: %w", err)
	}
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "TO"); err != nil {
		return nil, fmt.Errorf("expected TO after the constraint name: %w", err)
	}
	p.skipWhitespace()
	to, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected new constraint name: %w", err)
	}
	return &ast.RenameConstraintOperation{From: from, To: to}, nil
}

// parseRenameIndexOperation parses the MySQL family's RENAME {INDEX | KEY} old
// TO new. The other engines have no such clause in ALTER TABLE, and there the
// words are read as RENAME [COLUMN] and refused at TO.
func (p *Parser) parseRenameIndexOperation() (*ast.RenameIndexOperation, error) {
	keyword := p.current.Value
	p.advance()
	p.skipWhitespace()
	from, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected index name after RENAME %s: %w", strings.ToUpper(keyword), err)
	}
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "TO"); err != nil {
		return nil, fmt.Errorf("expected TO after the index name: %w", err)
	}
	p.skipWhitespace()
	to, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected new index name: %w", err)
	}
	return &ast.RenameIndexOperation{From: from, To: to}, nil
}

func (p *Parser) parseRenameColumnOperation() (*ast.RenameColumnOperation, error) {
	if err := p.expect(lexer.TokenIdentifier, "COLUMN"); err != nil {
		return nil, err
	}
	p.skipWhitespace()
	return p.parseRenameColumnAfterKeyword()
}

// parseRenameColumnAfterKeyword reads old TO new after RENAME [COLUMN].
func (p *Parser) parseRenameColumnAfterKeyword() (*ast.RenameColumnOperation, error) {
	oldName, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected old column name: %w", err)
	}
	p.skipWhitespace()

	if err := p.expect(lexer.TokenIdentifier, "TO"); err != nil {
		return nil, fmt.Errorf("expected TO after old column name: %w", err)
	}
	p.skipWhitespace()

	newName, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected new column name: %w", err)
	}
	return &ast.RenameColumnOperation{OldName: oldName, NewName: newName}, nil
}

// parseAddOperation parses ADD COLUMN and ADD CONSTRAINT operations.
//
// One clause can declare two objects. On MySQL, `ADD FOREIGN KEY idx (a)
// REFERENCES p(id)` adds an unnamed key and names the index the server builds
// for it `idx`, which is the catalog `ADD INDEX idx (a), ADD FOREIGN KEY (a)
// REFERENCES p(id)` builds; see [Parser.foreignKeyBackingIndex]. So the clause
// becomes both operations, the index first, as a CREATE TABLE records the two.
// Answered with the index alone, the key is lost, and a schema file plans to
// drop it from the database the file built (stokaro/ptah#3743).
func (p *Parser) parseAddOperation() ([]ast.AlterOperation, error) {
	if err := p.expect(lexer.TokenIdentifier, "ADD"); err != nil {
		return nil, err
	}

	p.skipWhitespace()

	if p.takesAddList() && p.current.Type == lexer.TokenOperator && p.current.Value == "(" {
		return p.parseAddList()
	}
	if p.isAlterAddConstraintStart() {
		return p.parseAddedConstraint()
	}

	// COLUMN is optional even before the existence guard.
	if p.current.MatchIdentifierValue("COLUMN") {
		p.advance()
		p.skipWhitespace()
	}
	guardStart := p.current.Start
	ifNotExists, err := p.parseOptionalIfNotExists()
	if err != nil {
		return nil, err
	}
	if ifNotExists {
		if err := p.refuseAlterGuard("IF NOT EXISTS", "ADD COLUMN", "", guardStart); err != nil {
			return nil, err
		}
		p.skipWhitespace()
	}

	// Parse column definition
	column, err := p.parseColumnDefinition(nil)
	if err != nil {
		return nil, err
	}

	position, err := p.columnPosition()
	if err != nil {
		return nil, err
	}
	return []ast.AlterOperation{&ast.AddColumnOperation{Column: column, IfNotExists: ifNotExists, Position: position}}, nil
}

// takesAddList reports whether the dialect reads ADD (element, ...)
// ([descriptor.AlterTableGrammar.AddList]). A document read with no dialect
// takes what any of them does.
func (p *Parser) takesAddList() bool {
	return !p.target.known || p.target.grammar.AlterTable.AddList
}

// parseAddList reads the parenthesized list of ADD (element, ...), from its
// opening parenthesis, into one operation per column and constraint, in the
// order the list states them. Each element is a table constraint or a column
// definition without the COLUMN keyword. An empty list, a comma after the
// last element and any text between an element and the comma or parenthesis
// after it are refused, as Oracle refuses them.
func (p *Parser) parseAddList() ([]ast.AlterOperation, error) {
	p.advance()
	var operations []ast.AlterOperation
	for {
		p.skipWhitespace()
		added, err := p.parseAddListElement()
		if err != nil {
			return nil, err
		}
		operations = append(operations, added...)
		p.skipWhitespace()
		if p.current.Type != lexer.TokenOperator || p.current.Value != "," && p.current.Value != ")" {
			return nil, fmt.Errorf("expected ',' or ')' after an element of the ADD list, got %q", p.current.Value)
		}
		closes := p.current.Value == ")"
		p.advance()
		if closes {
			return operations, nil
		}
	}
}

// parseAddListElement reads one element of an ADD list: a table constraint, or
// a column definition without the COLUMN keyword.
func (p *Parser) parseAddListElement() ([]ast.AlterOperation, error) {
	if p.isAlterAddConstraintStart() {
		return p.parseAddedConstraint()
	}
	column, err := p.parseColumnDefinition(nil)
	if err != nil {
		return nil, err
	}
	return []ast.AlterOperation{&ast.AddColumnOperation{Column: column}}, nil
}

// parseAddedConstraint reads the table constraint, or the MySQL family's
// index, that an ADD clause or an element of an ADD list states, from its
// first word.
func (p *Parser) parseAddedConstraint() ([]ast.AlterOperation, error) {
	p.addingConstraint = true
	p.addedNotValid = false
	constraint, index, err := p.parseTableConstraint()
	p.addingConstraint = false
	if err != nil {
		return nil, err
	}
	if p.addedNotNull != nil {
		operation := p.addedNotNull
		p.addedNotNull = nil
		return []ast.AlterOperation{operation}, nil
	}
	if constraint != nil {
		constraint.NotValid = p.addedNotValid
	}
	// The gate admits an index for the MySQL family, so one arrives here
	// rather than being refused as it was while the gate held only the
	// constraint keywords (stokaro/ptah#2713, widened by #2778).
	var operations []ast.AlterOperation
	if index != nil {
		operations = append(operations, &ast.AddIndexOperation{Index: index})
	}
	if constraint != nil {
		operations = append(operations, &ast.AddConstraintOperation{Constraint: constraint})
	}
	return operations, nil
}

// oneOperation is the list [Parser.parseAlterOperation] answers for a clause
// that declares one operation.
func oneOperation(operation ast.AlterOperation, err error) ([]ast.AlterOperation, error) {
	if err != nil {
		return nil, err
	}
	return []ast.AlterOperation{operation}, nil
}

func (p *Parser) isAlterAddConstraintStart() bool {
	if p.current.Type != lexer.TokenIdentifier {
		return false
	}
	switch strings.ToUpper(p.current.Value) {
	case "CONSTRAINT", "PRIMARY", "UNIQUE", "FOREIGN", "CHECK", "EXCLUDE":
		return true
	case "NOT":
		return p.takesAddNotNull()
	case "KEY", "SPATIAL", "FULLTEXT":
		// MySQL and MariaDB add a secondary index this way, and both accept
		// every one of these spellings -- measured on 8.4 and 11.8. Left out of
		// the gate, `ADD KEY k (a)` fell through to the column parser and was
		// dropped without a word (stokaro/ptah#2778).
		return p.target.grammar.AlterTable.AddIndex
	case "INDEX":
		// `ADD INDEX` is MySQL's other spelling of the same statement, and
		// ClickHouse's data-skipping index. The dialect is what tells them
		// apart, exactly as it does for the table-body `INDEX` keyword.
		return p.target.grammar.AlterTable.AddIndex
	default:
		return false
	}
}

// takesAddNotNull reports whether the dialect reads ADD [CONSTRAINT name] NOT NULL
// column. A document read with no dialect takes what any of them does.
func (p *Parser) takesAddNotNull() bool {
	return !p.target.known || p.target.grammar.AlterTable.AddNotNull
}

// readAddedNotNull reads the rest of ADD [CONSTRAINT name] NOT NULL column, from
// NOT, into [Parser.addedNotNull]. The clause does what SET NOT NULL does and states
// the name. NOT VALID and NO INHERIT, which PostgreSQL 18 takes after the column,
// describe a NOT NULL the model has no field for, and the statement stops on them.
func (p *Parser) readAddedNotNull(name string) error {
	if err := p.expectWords("NOT", "NULL"); err != nil {
		return err
	}
	p.skipWhitespace()
	column, err := p.expectIdentifier()
	if err != nil {
		return fmt.Errorf("expected column name after NOT NULL: %w", err)
	}
	p.addedNotNull = &ast.AlterColumnOperation{
		ColumnName: column, Action: ast.AlterColumnSetNotNull, NotNullConstraintName: name,
	}
	return nil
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

// parseDropOperation parses DROP COLUMN operations.
// parseDropOperation parses the DROP forms of ALTER TABLE: a column, a named
// constraint, and the MySQL family's DROP PRIMARY KEY, DROP FOREIGN KEY,
// DROP CHECK and DROP INDEX or KEY.
//
// CONSTRAINT, IF and the MySQL keywords are read as keywords here, so a column
// that happens to carry one of those names has to be quoted, as it has to be on
// the server.
func (p *Parser) parseDropOperation() (ast.AlterOperation, error) {
	if err := p.expect(lexer.TokenIdentifier, "DROP"); err != nil {
		return nil, err
	}
	p.skipWhitespace()

	switch {
	case p.current.MatchIdentifierValue("CONSTRAINT"):
		p.advance()
		return p.parseDropNamedConstraint(&ast.DropConstraintOperation{}, "DROP CONSTRAINT")
	case p.current.MatchIdentifierValue("PRIMARY"):
		p.advance()
		p.skipWhitespace()
		if err := p.expect(lexer.TokenIdentifier, "KEY"); err != nil {
			return nil, fmt.Errorf("expected KEY after DROP PRIMARY: %w", err)
		}
		return &ast.DropConstraintOperation{PrimaryKey: true}, nil
	case p.current.MatchIdentifierValue("FOREIGN"):
		p.advance()
		p.skipWhitespace()
		if err := p.expect(lexer.TokenIdentifier, "KEY"); err != nil {
			return nil, fmt.Errorf("expected KEY after DROP FOREIGN: %w", err)
		}
		return p.parseDropNamedConstraint(&ast.DropConstraintOperation{ForeignKey: true}, "DROP FOREIGN KEY")
	case p.current.MatchIdentifierValue("CHECK"):
		if err := p.refuseDropCheck(p.current.Start); err != nil {
			return nil, err
		}
		p.advance()
		return p.parseDropNamedConstraint(&ast.DropConstraintOperation{Check: true}, "DROP CHECK")
	case p.current.MatchIdentifierValue("INDEX"), p.current.MatchIdentifierValue("KEY"):
		clause := "DROP " + strings.ToUpper(p.current.Value)
		p.advance()
		return p.parseDropNamedConstraint(&ast.DropConstraintOperation{Unique: true}, clause)
	}

	// Optional COLUMN keyword
	clause := "DROP"
	if p.current.MatchIdentifierValue("COLUMN") {
		clause = "DROP COLUMN"
		p.advance()
		p.skipWhitespace()
	}
	guardStart := p.current.Start
	ifExists, err := p.parseOptionalIfExists()
	if err != nil {
		return nil, err
	}
	if ifExists {
		if err := p.refuseAlterGuard("IF EXISTS", clause, "", guardStart); err != nil {
			return nil, err
		}
	}
	columnName, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected column name: %w", err)
	}
	operation := &ast.DropColumnOperation{ColumnName: columnName, IfExists: ifExists}
	operation.Cascade, err = p.parseOptionalDropBehavior()
	if err != nil {
		return nil, err
	}
	return operation, nil
}

// parseDropNamedConstraint reads [IF EXISTS] name [CASCADE | RESTRICT] onto a
// DROP CONSTRAINT operation whose kind the caller already set. clause is the
// DROP clause as written, which a refused guard names.
func (p *Parser) parseDropNamedConstraint(operation *ast.DropConstraintOperation, clause string) (ast.AlterOperation, error) {
	p.skipWhitespace()
	guardStart := p.current.Start
	ifExists, err := p.parseOptionalIfExists()
	if err != nil {
		return nil, err
	}
	guardKey := capability.DropConstraintIfExists
	if operation.Unique {
		guardKey = capability.DropIndexIfExists
	}
	if ifExists {
		if err := p.refuseAlterGuard("IF EXISTS", clause, guardKey, guardStart); err != nil {
			return nil, err
		}
	}
	name, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected constraint name: %w", err)
	}
	operation.ConstraintName = name
	operation.IfExists = ifExists
	cascade, err := p.parseOptionalDropBehavior()
	if err != nil {
		return nil, err
	}
	if cascade {
		return nil, ptaherr.At(p.previous.Start, fmt.Errorf(
			"DROP CONSTRAINT %s CASCADE: CASCADE also drops the objects that depend on "+
				"the constraint, which a schema file does not list; drop them by name",
			name))
	}
	return operation, nil
}

// parseOptionalIfExists reads an optional IF EXISTS.
func (p *Parser) parseOptionalIfExists() (bool, error) {
	if !p.current.MatchIdentifierValue("IF") {
		return false, nil
	}
	p.advance()
	p.skipWhitespace()
	if err := p.expect(lexer.TokenIdentifier, "EXISTS"); err != nil {
		return false, fmt.Errorf("expected EXISTS after IF: %w", err)
	}
	p.skipWhitespace()
	return true, nil
}

// parseOptionalDropBehavior reads an optional CASCADE or RESTRICT and reports
// whether it was CASCADE. RESTRICT is the default either way.
func (p *Parser) parseOptionalDropBehavior() (bool, error) {
	p.skipWhitespace()
	switch {
	case p.current.MatchIdentifierValue("CASCADE"):
		p.advance()
		return true, nil
	case p.current.MatchIdentifierValue("RESTRICT"):
		p.advance()
		return false, nil
	default:
		return false, nil
	}
}

// parseModifyOperation parses the MySQL family's MODIFY [COLUMN], which states
// a whole new column definition.
//
// The clause is read as MySQL's, which replaces the column's definition, so a
// dialect with another MODIFY, or none, is refused rather than read as MySQL's
// (stokaro/ptah#3920). PostgreSQL, CockroachDB, YugabyteDB, SQLite, SQL Server
// and Spanner have no such clause: PostgreSQL 18.6 answers `syntax error at or
// near "MODIFY"`, where the reader planned ALTER COLUMN ... TYPE. Oracle's
// MODIFY changes only the attributes it states, and ClickHouse's is not
// measured, so neither is read as MySQL's. A document read with no dialect
// keeps the clause.
func (p *Parser) parseModifyOperation() (*ast.ModifyColumnOperation, error) {
	if err := p.refuseModify(); err != nil {
		return nil, err
	}
	p.advance()
	p.skipWhitespace()
	if p.current.MatchIdentifierValue("COLUMN") {
		p.advance()
		p.skipWhitespace()
	}
	return p.modifiedDefinition()
}

func (p *Parser) modifiedDefinition() (*ast.ModifyColumnOperation, error) {
	p.modifyColumn = true
	column, err := p.parseColumnDefinition(nil)
	p.modifyColumn = false
	if err != nil {
		return nil, err
	}
	position, err := p.columnPosition()
	if err != nil {
		return nil, err
	}
	return &ast.ModifyColumnOperation{Column: column, Position: position}, nil
}

// refuseModify refuses ALTER TABLE ... MODIFY where the dialect's MODIFY is
// not the MySQL one the reader applies; see [Parser.parseModifyOperation].
func (p *Parser) refuseModify() error {
	modify := p.target.grammar.AlterTable.Modify
	switch {
	case p.dialect == "" || modify == descriptor.ModifyDefinition || p.columnTypesOnly && modify == descriptor.ModifyOther:
		return nil
	case modify == descriptor.ModifyOther:
		return ptaherr.At(p.current.Start, fmt.Errorf(
			"MODIFY in ALTER TABLE: %s's MODIFY is not MySQL's, which replaces the column's "+
				"definition and is the one Ptah reads; state the column as it should be in CREATE TABLE", p.dialect))
	default:
		return ptaherr.At(p.current.Start, fmt.Errorf(
			"MODIFY in ALTER TABLE: %s has no MODIFY clause; change the column with "+
				"ALTER COLUMN, or state it as it should be in CREATE TABLE", p.dialect))
	}
}

// parseAlterColumnOperation parses ALTER [COLUMN] name.
//
// Two grammars share the words. PostgreSQL, and MySQL for its default, follow
// the name with one action -- SET DEFAULT, DROP NOT NULL, TYPE -- that changes
// one property. SQL Server follows it with a whole new definition, which is
// what MODIFY states on MySQL. A document read without a dialect takes the
// action form when an action keyword follows the name, and the definition
// otherwise.
// parseAlterIndexVisibility reads `ALTER INDEX name VISIBLE | INVISIBLE`, as
// MySQL spells it, or `ALTER INDEX name [NOT] IGNORED`, as MariaDB does; each
// engine answers ERROR 1064 to the other's words. MariaDB takes KEY for INDEX.
func (p *Parser) parseAlterIndexVisibility() (ast.AlterOperation, error) {
	p.advance()
	p.skipWhitespace()
	p.advance()
	p.skipWhitespace()
	name, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected index name after ALTER INDEX: %w", err)
	}
	p.skipWhitespace()
	start := p.current.Start
	keyword := strings.ToUpper(p.current.Value)
	if p.current.Type != lexer.TokenIdentifier || !p.atVisibilityWord(keyword) {
		return nil, ptaherr.At(start, fmt.Errorf("expected VISIBLE, INVISIBLE, IGNORED or NOT IGNORED after ALTER INDEX %s",
			name))
	}
	p.keyOptions = keyOptions{}
	if err := p.readKeyVisibility(indexElement, keyword, start); err != nil {
		return nil, err
	}
	return &ast.AlterIndexVisibilityOperation{IndexName: name, Invisible: p.keyOptions.invisible}, nil
}

func (p *Parser) parseAlterColumnOperation() (ast.AlterOperation, error) {
	p.advance()
	p.skipWhitespace()
	if p.current.MatchIdentifierValue("COLUMN") {
		p.advance()
		p.skipWhitespace()
	} else if p.target.grammar.AlterTable.AlterColumnDefinition {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected COLUMN after ALTER"))
	}
	columnName, err := p.expectIdentifier()
	if err != nil {
		return nil, fmt.Errorf("expected column name after ALTER COLUMN: %w", err)
	}
	p.skipWhitespace()
	switch {
	case p.target.grammar.AlterTable.AlterColumnDefinition:
		column, err := p.parseColumnDefinitionAfterName(nil, columnName)
		if err != nil {
			return nil, err
		}
		return &ast.ModifyColumnOperation{Column: column}, nil
	case p.current.Type == lexer.TokenIdentifier && alterColumnActionWords[strings.ToUpper(p.current.Value)]:
		return p.parseAlterColumnAction(columnName)
	case p.dialect == "":
		column, err := p.parseColumnDefinitionAfterName(nil, columnName)
		if err != nil {
			return nil, err
		}
		return &ast.ModifyColumnOperation{Column: column}, nil
	default:
		return nil, ptaherr.At(p.current.Start, fmt.Errorf(
			"expected an ALTER COLUMN %s action (SET, DROP or TYPE)", columnName))
	}
}

// alterColumnActionWords are the words that open an ALTER COLUMN action. Every
// one is recognized so that an action Ptah does not model is refused by name
// rather than read as the start of a column definition.
var alterColumnActionWords = map[string]bool{
	"SET": true, "DROP": true, "TYPE": true, "ADD": true, "RESET": true, "RESTART": true, "OPTIONS": true,
}

// parseAlterColumnAction reads the one action after ALTER COLUMN name.
//
// Read changes to defaults, nullability and types, plus adding an identity
// and dropping a stored expression. Refuse unmodeled actions by name so a
// statement cannot parse without changing the column it names.
func (p *Parser) parseAlterColumnAction(columnName string) (ast.AlterOperation, error) {
	start := p.current.Start
	first := strings.ToUpper(p.current.Value)
	p.advance()
	p.skipWhitespace()
	switch first {
	case "TYPE":
		return p.parseAlterColumnType(columnName)
	case "SET":
		switch {
		case p.current.MatchIdentifierValue("DEFAULT"):
			p.advance()
			p.skipWhitespace()
			value, err := p.parseDefaultValue()
			if err != nil {
				return nil, fmt.Errorf("expected default value after ALTER COLUMN %s SET DEFAULT: %w", columnName, err)
			}
			return &ast.AlterColumnOperation{ColumnName: columnName, Action: ast.AlterColumnSetDefault, Default: value}, nil
		case p.current.MatchIdentifierValue("NOT"):
			if err := p.expectWords("NOT", "NULL"); err != nil {
				return nil, fmt.Errorf("expected SET NOT NULL: %w", err)
			}
			return &ast.AlterColumnOperation{ColumnName: columnName, Action: ast.AlterColumnSetNotNull}, nil
		case p.current.MatchIdentifierValue("DATA"):
			if err := p.expectWords("DATA", "TYPE"); err != nil {
				return nil, fmt.Errorf("expected SET DATA TYPE: %w", err)
			}
			return p.parseAlterColumnType(columnName)
		}
	case "ADD":
		if p.current.MatchIdentifierValue("GENERATED") && (!p.target.known || p.target.identityColumns) {
			return p.parseAlterColumnAddIdentity(columnName)
		}
	case "DROP":
		if op, err := p.parseDropColumnAction(columnName); op != nil || err != nil {
			return op, err
		}
	}
	action := first
	if p.current.Type == lexer.TokenIdentifier {
		action += " " + strings.ToUpper(p.current.Value)
	}
	return nil, ptaherr.At(start, fmt.Errorf(
		"unsupported ALTER COLUMN %s %s: a schema file may set a column's default, "+
			"NOT NULL or type this way; declare anything else on the column itself",
		columnName, action))
}

// parseDropColumnAction reads a supported DROP action. A nil operation names
// an action the caller still needs to diagnose.
func (p *Parser) parseDropColumnAction(columnName string) (ast.AlterOperation, error) {
	switch {
	case p.current.MatchIdentifierValue("EXPRESSION") && (!p.target.known || p.target.grammar.Columns.DropStoredExpression):
		if p.target.known && !p.targetHas(capability.DropStoredGeneratedExpression) {
			return nil, fmt.Errorf("%w: ALTER COLUMN %s: DROP EXPRESSION requires PostgreSQL 13 or later", ptaherr.ErrUnsupportedFeature, columnName)
		}
		p.advance()
		return &ast.AlterColumnOperation{ColumnName: columnName, Action: ast.AlterColumnDropExpression}, nil
	case p.current.MatchIdentifierValue("DEFAULT"):
		p.advance()
		return &ast.AlterColumnOperation{ColumnName: columnName, Action: ast.AlterColumnDropDefault}, nil
	case p.current.MatchIdentifierValue("NOT"):
		if err := p.expectWords("NOT", "NULL"); err != nil {
			return nil, fmt.Errorf("expected DROP NOT NULL: %w", err)
		}
		return &ast.AlterColumnOperation{ColumnName: columnName, Action: ast.AlterColumnDropNotNull}, nil
	}
	return nil, nil
}

// parseAlterColumnType reads the type of ALTER COLUMN ... [SET DATA] TYPE and
// an optional USING expression, which runs to the end of the operation.
func (p *Parser) parseAlterColumnType(columnName string) (ast.AlterOperation, error) {
	p.skipWhitespace()
	columnType, err := p.parseColumnType()
	if err != nil {
		return nil, fmt.Errorf("expected type after ALTER COLUMN %s TYPE: %w", columnName, err)
	}
	operation := &ast.AlterColumnOperation{ColumnName: columnName, Action: ast.AlterColumnSetType, Type: columnType}
	p.skipWhitespace()
	if p.current.MatchIdentifierValue("COLLATE") {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf(
			"unsupported COLLATE in ALTER COLUMN %s TYPE: declare the collation on the column itself",
			columnName))
	}
	if !p.current.MatchIdentifierValue("USING") {
		return operation, nil
	}
	p.advance()
	tokens, start, err := p.captureTokens(func() bool {
		return p.current.MatchOperatorValue(",") || p.current.Type == lexer.TokenSemicolon
	}, "USING expression")
	if err != nil {
		return nil, err
	}
	operation.Using = lexer.SourceText(tokens)
	if operation.Using == "" {
		return nil, ptaherr.At(start, fmt.Errorf("expected an expression after USING"))
	}
	return operation, nil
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

func appendTokenValue(builder *strings.Builder, token lexer.Token, lastWasSpace *bool) {
	if token.IsLineComment() {
		return
	}
	if token.Type == lexer.TokenWhitespace {
		if builder.Len() > 0 && !*lastWasSpace {
			builder.WriteString(" ")
			*lastWasSpace = true
		}
		return
	}

	builder.WriteString(token.Value)
	*lastWasSpace = false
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

// parseCreateType parses CREATE TYPE statements (for enums).
func (p *Parser) parseCreateType() (ast.Node, error) {
	if err := p.expect(lexer.TokenIdentifier, "TYPE"); err != nil {
		return nil, err
	}

	p.skipWhitespace()

	// Get type name. A schema-qualified spelling is what Ptah's own renderer
	// emits whenever a schema is declared, so it has to parse here exactly as
	// it does for CREATE TABLE (issue #932).
	typeName, err := p.parseCreatedTypeName()
	if err != nil {
		return nil, err
	}
	p.skipWhitespace()
	if p.target.grammar.Forms.AliasAndTableTypes {
		return p.parseDefinedType(typeName)
	}

	if err := p.expect(lexer.TokenIdentifier, "AS"); err != nil {
		return nil, fmt.Errorf("expected AS after type name: %w", err)
	}

	p.skipWhitespace()

	// Dispatch on the forms after AS: ENUM (...), or a bare (...) composite,
	// which only a type owner reads.
	if p.current.Type == lexer.TokenIdentifier && strings.EqualFold(p.current.Value, "ENUM") {
		p.advance()
		p.skipWhitespace()
		p.declarePathObject(pathType, typeName)
		return p.parseEnumTypeBody(typeName)
	}
	if p.current.MatchOperatorValue("(") {
		return nil, p.refuseUserType("CREATE TYPE", typeName, "composite types")
	}
	return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected ENUM or '(' after AS"))
}

// parseEnumTypeBody parses the `(value, ...)` body of CREATE TYPE ... AS ENUM.
func (p *Parser) parseEnumTypeBody(typeName string) (*ast.EnumNode, error) {
	if err := p.expect(lexer.TokenOperator, "("); err != nil {
		return nil, fmt.Errorf("expected '(' for enum values: %w", err)
	}

	var values []string
	for {
		p.skipWhitespace()

		if p.current.Type == lexer.TokenOperator && p.current.Value == ")" {
			break
		}

		value, err := p.stringConstant("an enum label")
		if err != nil {
			return nil, err
		}
		values = append(values, value)

		p.skipWhitespace()

		if p.current.MatchOperatorValue(",") {
			p.advance()
			continue
		}

		if p.current.MatchOperatorValue(")") {
			break
		}

		return nil, ptaherr.At(p.current.Start, fmt.Errorf("expected ',' or ')' in enum values"))
	}

	if err := p.expect(lexer.TokenOperator, ")"); err != nil {
		return nil, err
	}

	return ast.NewEnum(typeName, values...), nil
}

// refuseCreateDomain refuses a CREATE DOMAIN no owner claimed. A type
// owner reads the statement: the PostgreSQL owner for the PostgreSQL family
// and for a document of no target, and the Oracle owner for Oracle.
func (p *Parser) refuseCreateDomain() (ast.Node, error) {
	if err := p.expect(lexer.TokenIdentifier, "DOMAIN"); err != nil {
		return nil, err
	}
	p.skipWhitespace()
	name, err := p.parseQualifiedIdentifier("domain name")
	if err != nil {
		return nil, err
	}
	return nil, p.refuseUserType("CREATE DOMAIN", name, "domains")
}

// refuseUserType says why a statement creating a domain or a composite type
// was refused: its target hosts none, or the read did not select the type
// owner that reads it.
func (p *Parser) refuseUserType(statement, name, feature string) error {
	target := platform.NormalizeDialect(p.dialect)
	message := fmt.Sprintf("%s %s needs the type owner of its target, which this read did not select", statement, name)
	if p.target.known && !p.target.grammar.Statements.UserTypes {
		message = fmt.Sprintf("%s %s: %s has no %s, and refuses the statement", statement, name, target, feature)
	}
	return &ptaherr.CapabilityError{Dialect: target, Feature: feature, Err: ptaherr.ErrUnsupportedFeature, Message: message}
}

// parseCommentStatement parses COMMENT ON statements (PostgreSQL).
//
// The target between ON and IS is kept as it was written rather than read
// into parts here, because its shape depends on the kind of object: a
// qualified name, a name with an argument list (FUNCTION f(int)), a name ON
// a table (TRIGGER t ON orders, CONSTRAINT c ON DOMAIN d), a two-word kind
// (MATERIALIZED VIEW) or a form of its own (CAST (a AS b)). The reader that
// applies the statement decides which of them it models and refuses the rest
// by name, so every form has to parse. The target ends at the IS that is
// outside any parentheses and followed by a string literal or NULL.
//
// The literal is the opposite: it is read here, in whichever spelling the file
// used, and written into the node as one standard single-quoted string. The
// reader then meets one spelling of the text, whether the file continued it
// on the next line, escaped it, or wrote it between dollar quotes. NULL stays
// unquoted so the reader can distinguish clearing a comment from the text NULL.
// A table constraint uses a typed comment operation so rendering executes it.
func (p *Parser) parseCommentStatement() (ast.Node, error) {
	if err := p.expect(lexer.TokenIdentifier, "COMMENT"); err != nil {
		return nil, err
	}

	p.skipWhitespace()

	if err := p.expect(lexer.TokenIdentifier, "ON"); err != nil {
		return nil, fmt.Errorf("expected ON after COMMENT: %w", err)
	}

	p.skipWhitespace()

	start := p.current.Start
	depth := 0
	for {
		if p.isAtEnd() || p.current.MatchOperatorValue(";") {
			return nil, ptaherr.At(start, fmt.Errorf("expected IS and the comment text after the object"))
		}
		switch {
		case p.current.MatchOperatorValue("("):
			depth++
		case p.current.MatchOperatorValue(")"):
			depth--
		}
		if depth == 0 && p.current.Type == lexer.TokenIdentifier && strings.EqualFold(p.current.Value, "IS") &&
			p.current.Start > start {
			isAt := p.current.Start
			p.advance()
			p.skipWhitespace()
			target, err := p.commentTargetOnPath(start, strings.TrimSpace(p.input[start:isAt]))
			if err != nil {
				return nil, err
			}
			if p.current.MatchIdentifierValue("NULL") {
				p.advance()
				node, err := constraintCommentNode(target, "", "NULL")
				return node, sourcepos.Shift(err, start)
			}
			text, err := p.stringConstant("the comment text")
			if err != nil {
				return nil, err
			}
			node, err := constraintCommentNode(target, text, quotedStringConstant(text))
			return node, sourcepos.Shift(err, start)
		}
		p.advance()
	}
}

func (p *Parser) parseCreateIndexName() ([]string, error) {
	if p.current.MatchIdentifierValue("ON") {
		return nil, ptaherr.At(p.current.Start, fmt.Errorf("%w: write an index name before ON in CREATE INDEX", ptaherr.ErrUnsupportedFeature))
	}
	return p.parseIdentifierParts("index name")
}

// parseHashGrouping reads the parentheses ysql_dump writes around the first
// column. Only the server's default split can be represented by a plain key.
func (p *Parser) parseHashGrouping(position int) (ast.ConstraintColumn, error) {
	p.advance()
	p.skipWhitespace()
	column, err := p.expectIdentifier()
	if err != nil {
		return ast.ConstraintColumn{}, err
	}
	p.skipWhitespace()
	if p.current.MatchOperatorValue(",") {
		return ast.ConstraintColumn{}, ptaherr.At(p.current.Start, fmt.Errorf(
			"%w: hash sharding on multiple columns decides how %s splits the table, and Ptah can only keep this grouping on CREATE INDEX", ptaherr.ErrUnsupportedFeature, p.dialect))
	}
	if err := p.expect(lexer.TokenOperator, ")"); err != nil {
		return ast.ConstraintColumn{}, err
	}
	p.skipWhitespace()
	if !p.current.MatchIdentifierValue("HASH") {
		return ast.ConstraintColumn{}, ptaherr.At(p.current.Start, fmt.Errorf("expected HASH after grouped %s key column %s", p.dialect, column))
	}
	if err := p.readKeyColumnSharding(column, position); err != nil {
		return ast.ConstraintColumn{}, err
	}
	return ast.ConstraintColumn{Name: column}, nil
}
