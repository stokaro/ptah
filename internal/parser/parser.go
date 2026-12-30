// Package parser provides token-to-AST parsing logic.
package parser

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlext"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/clientdelimiter"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/dumprestriction"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/sqlqualifier"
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

func (p *Parser) skipOptionalFollowingKeyword(keyword string) bool {
	p.advance()
	p.skipWhitespace()
	if p.current.MatchIdentifierValue(keyword) {
		p.advance()
	}
	return true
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

func (p *Parser) collectStatementBody() string {
	var body strings.Builder
	for !p.atStatementEnd() {
		body.WriteString(p.current.Value)
		p.advance()
	}
	return strings.TrimSpace(body.String())
}

func isBareWord(value string) bool {
	return value != "" && !strings.ContainsAny(value, `."`)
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
