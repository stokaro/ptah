// Package sqlcompound answers one question: does this semicolon end the
// statement, or is it a line of a routine body?
//
// It exists because more than one scanner has to answer it. [core/sqlutil]
// splits SQL two ways -- into executable statements and into the source text
// each statement was written as -- and [migration/lint] splits it a third way,
// over its own tokens, because it also has to carry byte offsets, line numbers
// and the suppression directives that precede a statement. Three scanners with
// three copies of the rule is three chances to disagree, and they did: the
// linter cut `CREATE PROCEDURE p() BEGIN DELETE FROM audit; DROP TABLE users;
// END` into fragments, so the routine reached the change model as nothing at
// all and its body reached the rules as statements the migration performs
// (stokaro/ptah#2069).
//
// The state is fed words, not tokens, so a scanner with its own token type can
// use it without adopting another one. What counts as a word is the caller's
// decision, and it matters: a quoted `"BEGIN"` is an identifier and not the
// keyword, so a caller that keeps its quotes in the text passes it through
// safely, and one that strips them must not.
//
// Punctuation matters too, so a scanner feeds [State.Symbol] every operator
// token. A YQL lambda's body sits between braces. Parentheses hold a routine's
// parameters, where the AS of a PL/SQL default's CAST(x AS t) and a PostgreSQL
// parameter named begin open nothing. The word after a dot is a name: a SQLite
// trigger that reads NEW.end does not end there.
//
// Which grammar a dialect's bodies are written in is the dialect
// descriptor's Scripts.Bodies, so no engine is named here.
package sqlcompound

import (
	"slices"
	"strings"

	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/descriptortable"
	"ptah.run/internal/sqlbatch"
)

// State tracks one scanner's position relative to a compound routine body.
//
// The zero value is a state for no dialect, which recognizes the dialect-blind
// forms -- `CREATE FUNCTION … BEGIN … END` -- and none of the ones that need a
// grammar to read: T-SQL's `AS`-opened body, PL/SQL's `IS`/`AS`, the PL/SQL
// terminator that belongs to the block rather than to the client, and YQL's
// actions and lambdas.
type State struct {
	bodies descriptor.Bodies
	// terminator is the line that ends a statement in the dialect's scripts,
	// Scripts.TerminatorLine, which ends an MLE module's code.
	terminator       string
	createPrefix     createStatementPrefix
	createObject     string
	inCompoundCreate bool
	// routineBodyOpener records that the body was opened by a keyword rather
	// than by BEGIN -- T-SQL's AS, PL/SQL's IS or AS -- so a semicolon inside
	// it is kept until the closing END even before any BEGIN is seen.
	routineBodyOpener bool
	// plsqlBody narrows that to the PL/SQL case, where the semicolon after the
	// closing END belongs to the block rather than to the client. Its blocks
	// are followed by blocks rather than by the counters below.
	plsqlBody bool
	blocks    plsqlBlocks
	// pendingBody holds the IS or AS of a PL/SQL function or procedure until
	// the word after it says whether it opens a body or a call spec.
	pendingBody bool
	// pendingCompound holds a trigger's COMPOUND until the TRIGGER after it.
	pendingCompound bool
	// headerParens counts the parentheses open in the header of a CREATE. A
	// PL/SQL unit's parameters may hold an AS or an IS that opens nothing, as
	// the AS of a default's CAST(1 AS NUMBER) does, and a parameter may be
	// named begin where that word is not reserved.
	headerParens int
	// headerCondition records a conditional compilation $IF or $ELSIF in a
	// PL/SQL unit's header whose $THEN has not been read, so an IS NULL in
	// the condition opens nothing.
	headerCondition bool
	// moduleCode records the AS of CREATE MLE MODULE, after which the
	// module's code starts; see [State.InlineBody].
	moduleCode bool
	// begun records that the statement has a word or a punctuation token, so
	// a PL/SQL BEGIN or DECLARE read later does not open an anonymous block.
	begun bool
	// inlineOpen records inline MLE code whose closing delimiter is missing,
	// or MLE module code that never reaches its terminator line;
	// see [State.InlineBody].
	inlineOpen bool
	// terminatorBelongsToStatement is set for the one semicolon that closed a
	// PL/SQL routine, so a flush can write it back before the reset.
	terminatorBelongsToStatement bool
	compoundDepth                int
	caseDepth                    int
	pendingEndKeyword            bool
	pendingCaseEndKeyword        bool
	// pendingBegin holds a T-SQL BEGIN until the word after it says whether
	// it opens a block; see [State.transactSQLWord].
	pendingBegin bool
	// blocksClosed records that a T-SQL END followed by a word closed the
	// last open block, so the next semicolon ends the routine as it would
	// have ended after "END;".
	blocksClosed bool
	// transactSQLBody records how a T-SQL body an AS opened starts, and
	// blockEnded that one of its blocks has closed.
	transactSQLBody transactSQLBody
	blockEnded      bool
	// yql is the YQL position, which shares nothing with the routine bodies
	// above.
	yql yqlBodies
	// trigger follows a CREATE TRIGGER's header in a grammar whose bodies
	// BEGIN opens, to the first word of the body.
	trigger triggerHeader
	// definer records a DEFINER clause after CREATE, whose account words come
	// before the object kind; see [State.observeDefinerWord].
	definer bool
	// definerName records the = or the @ of a DEFINER clause, after which a
	// word names the account's user or host, and a dot inside the host.
	definerName bool
	// definerHost records the @ of a DEFINER clause and the words and dots of
	// the host after it, `db.example.com` or `127.0.0.1` written without
	// quotes. Read as the end of the clause, the word after a dot ends the
	// compound CREATE, and the body is cut at its first semicolon.
	definerHost bool
	// altering records an ALTER that starts the statement, after which only
	// an EVENT holds a body; see [State.Word].
	altering bool
	// compoundStatement records a body that statement follows to its closing
	// END: one compound statement written without BEGIN, and in the MySQL
	// family a BEGIN block too.
	compoundStatement bool
	statement         statementBody
	// routines records that the dialect writes a routine's body as one
	// compound statement, which may be written without BEGIN.
	routines bool
	routine  routineHeader
	// compounds records that the server runs a compound statement outside a
	// routine, and pendingBlock a BEGIN that starts the statement there until
	// the word after it says whether it opens a block: BEGIN alone and BEGIN
	// WORK start a transaction.
	compounds    bool
	pendingBlock bool
	// label counts the angle brackets open in the <<label>> before an
	// anonymous PL/SQL block.
	label int
	// rule records a CREATE RULE, whose action may be several statements in
	// parentheses, and ruleParens the parentheses open in it.
	rule       bool
	ruleParens int
	// plain follows a body that is a plain block; see [plainBlock].
	plain plainBlock
	// triggerTable records the ON before the table of a CREATE TRIGGER whose
	// body is a plain block.
	triggerTable bool
	// last is the last token read, and before the one before it.
	before, last token
}

// yqlBodies tracks the YQL constructs whose body holds statements:
//
//   - DEFINE ACTION and DEFINE SUBQUERY, closed by END DEFINE;
//   - DO BEGIN, the inline action that EVALUATE FOR, EVALUATE IF, a plain DO
//     and CREATE VIEW ... AS DO all write, closed by END DO;
//   - a lambda body, ($x) -> { ...; RETURN ...; }, between braces.
//
// The grammar is SQLv1Antlr4.g.in: define_action_or_subquery_stmt,
// inline_action and lambda. Each keyword pair has to be adjacent words:
// DEFINE alone opens MATCH_RECOGNIZE's pattern definitions, and BEGIN and DO
// are ordinary names elsewhere. END alone closes a CASE, and a CASE may end
// right before the DO of an IF, as in EVALUATE IF CASE ... END DO BEGIN, so
// CASE expressions are counted and their END pairs with nothing. Measured on
// YDB 26.2.1.14, CASE and END are also names after AS and after a dot
// (SELECT 1 AS case; SELECT t.case FROM ...), where they count for nothing.
type yqlBodies struct {
	blocks   int
	braces   int
	cases    int
	previous string
	// named records that the last token was AS or a dot, after which a word
	// is a name.
	named bool
}

func (b *yqlBodies) word(word string) {
	previous, named := b.previous, b.named
	b.previous, b.named = word, word == "AS"
	if named && (word == "CASE" || word == "END") {
		b.previous = ""
		return
	}
	switch {
	case word == "CASE":
		b.cases++
	case word == "END" && b.cases > 0:
		b.cases--
		b.previous = ""
	case previous == "DEFINE" && (word == "ACTION" || word == "SUBQUERY"):
		b.blocks++
	case previous == "DO" && word == "BEGIN":
		b.blocks++
	case previous == "END" && (word == "DEFINE" || word == "DO") && b.blocks > 0:
		b.blocks--
	}
}

// separate records a semicolon, which ends a statement inside a body, so the
// words on either side of it pair with nothing.
func (b *yqlBodies) separate() {
	b.previous = ""
	b.named = false
}

// symbol records punctuation. It separates the words on either side of it as
// a semicolon does: measured on YDB 26.2.1.14, SELECT do, begin FROM ... is
// two columns, and SELECT end, define FROM ... inside an action closes
// nothing.
func (b *yqlBodies) symbol(value string) {
	b.previous = ""
	b.named = value == "."
	switch value {
	case "{":
		b.braces++
	case "}":
		if b.braces > 0 {
			b.braces--
		}
	}
}

func (b *yqlBodies) inside() bool {
	return b.blocks > 0 || b.braces > 0
}

// transactSQLBody is what a T-SQL body an AS opened starts with.
type transactSQLBody uint8

const (
	// bodyUnread is a body no statement of which has been read.
	bodyUnread transactSQLBody = iota
	// bodyBlock is a body that opens with a block, whose END closes it.
	bodyBlock
	// bodyStatements is a body that opens with another statement. It runs to
	// the end of its batch, whatever blocks it holds.
	bodyStatements
)

// New returns the state for a dialect, which reads the bodies of the grammar
// the dialect's descriptor names in Scripts.Bodies. A caller may pass
// whatever spelling it was given; an unknown dialect reads the dialect-blind
// forms, as the zero value does.
func New(dialect string) State {
	scripts := scriptsByDialect.Get(dialect)
	return State{
		bodies: scripts.Bodies, terminator: scripts.TerminatorLine,
		routines: compoundRoutinesByDialect.Get(dialect), compounds: compoundStatementsByDialect.Get(dialect),
	}
}

// AtTriggerBody returns the state for a reader that has read the header of a
// CREATE TRIGGER with a grammar of its own and stands at the body, in a dialect
// whose trigger body BEGIN opens. The state then reads the body as it reads
// one after a header: a reader and a splitter of one script end the trigger at
// the same semicolon. Fed the header instead, the state would also have to
// read every modifier a header may carry -- SQLite's TEMP, MySQL's DEFINER and
// its account -- and a modifier it does not read leaves it outside any body.
func AtTriggerBody(dialect string) State {
	state := New(dialect)
	state.createPrefix = createPrefixCreateObjectBeforeBody
	state.createObject = "TRIGGER"
	state.begun = true
	state.trigger.stage = triggerBody
	state.triggerTable = true
	return state
}

// scriptsByDialect holds every dialect's Scripts. A splitter builds a state
// for every script it reads, so the grammars are read once per registry
// rather than copied out of a descriptor per call.
var scriptsByDialect = descriptortable.New(func(described descriptor.Dialect) descriptor.Scripts {
	return described.Scripts
})

// compoundRoutinesByDialect reports whether a dialect writes a routine's body
// as one compound statement, the MySQL family's grammar.
var compoundRoutinesByDialect = descriptortable.New(func(described descriptor.Dialect) bool {
	return described.Grammar.Routines.Body == descriptor.RoutineCompoundStatement
})

// compoundStatementsByDialect reports whether a dialect's server runs a
// compound statement outside a routine.
var compoundStatementsByDialect = descriptortable.New(func(described descriptor.Dialect) bool {
	return slices.Contains(described.Grammar.Forms.Carriers, descriptor.CarrierCompound)
})

// Reset returns to the start of a statement, keeping the grammar.
func (s *State) Reset() {
	*s = State{bodies: s.bodies, terminator: s.terminator, routines: s.routines, compounds: s.compounds}
}

// Word feeds one identifier-like word, in the spelling it was written.
func (s *State) Word(value string) {
	value = strings.ToUpper(value)
	if s.bodies == descriptor.BodiesYQL {
		s.yql.word(value)
		return
	}
	if s.label > 0 {
		return
	}
	begun := s.begun
	s.begun = true
	variable := s.transactSQL() && s.last.symbol && strings.HasSuffix(s.last.text, "@")
	s.before, s.last = s.last, token{text: value, variable: variable}
	if s.pendingBlock {
		s.pendingBlock = false
		if value == "WORK" {
			return
		}
		s.openBody(opensBlock, "BEGIN")
	}
	if !s.inCompoundCreate {
		if !begun && s.observeStatementStart(value) {
			return
		}
		if !variable {
			s.observeCreatePrefix(value)
		}
		return
	}
	if s.transactSQL() {
		if !variable {
			s.transactSQLWord(value)
		}
		return
	}
	if s.plsqlBody {
		s.blocks.word(value)
		return
	}
	if s.compoundStatement {
		s.statement.word(value)
		return
	}
	if s.plain.open {
		s.plain.word(value)
		return
	}
	s.blindBodyWord(value)
}

// blindBodyWord follows the blocks of a body read with no dialect. A BEGIN
// and an END are keywords where a name cannot stand: NEW.begin, and the begin
// of SELECT begin or of SET a = begin, open no block, and no word after a dot
// is a keyword.
func (s *State) blindBodyWord(value string) {
	switch {
	case s.before == token{text: ".", symbol: true}:
		value = ""
	case value == "BEGIN" || value == "END":
		if s.before.precedesName() || value == "BEGIN" && s.before == wordToken("AS") {
			value = ""
		}
	}
	switch value {
	case "CASE":
		if s.pendingEndKeyword || s.pendingCaseEndKeyword {
			s.pendingEndKeyword = false
			s.pendingCaseEndKeyword = false
			return
		}
		s.caseDepth++
	case "BEGIN":
		s.compoundDepth++
		s.pendingEndKeyword = false
		s.pendingCaseEndKeyword = false
	case "END":
		if s.caseDepth > 0 {
			s.caseDepth--
			s.pendingEndKeyword = false
			s.pendingCaseEndKeyword = true
			return
		}
		s.pendingEndKeyword = true
		s.pendingCaseEndKeyword = false
	default:
		if s.pendingEndKeyword && isEndContinuationKeyword(value) {
			s.pendingEndKeyword = false
		}
		s.pendingCaseEndKeyword = false
	}
}

// observeStatementStart reads the first token of a statement, a word, and
// reports whether it opened what the statement holds.
func (s *State) observeStatementStart(value string) bool {
	// An anonymous PL/SQL block is a statement that starts with BEGIN, or with
	// DECLARE and a declaration section. Oracle's SQL has no statement of its
	// own that starts with either word, and the block's statements end at
	// semicolons until its outermost END.
	if s.plsql() && (value == "BEGIN" || value == "DECLARE") {
		s.openPLSQL(value == "DECLARE")
		return true
	}
	// MariaDB runs a compound statement outside a routine: BEGIN NOT ATOMIC, and
	// an IF, a CASE or a loop written without it.
	if s.compounds && value == "BEGIN" {
		s.pendingBlock = true
		return true
	}
	if s.compounds && opensCompoundStatement(value) {
		s.openBody(opensStatement, value)
		return true
	}
	// MySQL's ALTER EVENT ... DO holds a body as CREATE EVENT does. Read as no
	// compound statement, the event is cut at the first semicolon inside its
	// body (stokaro/ptah#7281). ALTER FUNCTION and ALTER PROCEDURE change
	// characteristics and hold no body.
	if s.routines && value == "ALTER" {
		s.createPrefix = createPrefixCreate
		s.altering = true
		return true
	}
	// T-SQL's ALTER of a routine or a trigger states a whole body, as its
	// CREATE does.
	if s.transactSQL() && value == "ALTER" {
		s.createPrefix = createPrefixCreate
		return true
	}
	return false
}

// transactSQLWord follows the blocks of a T-SQL routine body, which differ from
// the other dialects' in what a BEGIN and an END mean.
//
// BEGIN TRAN, BEGIN TRANSACTION, BEGIN DISTRIBUTED TRANSACTION, BEGIN DIALOG
// and BEGIN CONVERSATION TIMER open no block, and END CONVERSATION closes
// none, so a BEGIN and an END each wait for the word after them. An END that
// closes a block closes it there: T-SQL ends no block with a word of its own
// as `END IF` does elsewhere, and writes `END TRY BEGIN CATCH` with no
// semicolon between the two. When that END closed the last open block, the
// next semicolon ends the routine, as the one in "END;" does. The answers are
// the ones the parser and the SQL Server owner use (stokaro/ptah#4461).
func (s *State) transactSQLWord(value string) {
	if s.pendingBegin {
		s.pendingBegin = false
		opening := bodyStatements
		if SQLServerBeginOpensBlock(value) {
			s.compoundDepth++
			s.blocksClosed = false
			opening = bodyBlock
		}
		s.openTransactSQLBody(opening)
	} else if value != "BEGIN" {
		s.openTransactSQLBody(bodyStatements)
	}
	if s.pendingEndKeyword {
		s.pendingEndKeyword = false
		if SQLServerEndClosesBlock(value) && s.compoundDepth > 0 {
			s.compoundDepth--
			s.closeTransactSQLBlock()
		}
	}
	switch value {
	case "CASE":
		s.caseDepth++
	case "BEGIN":
		s.pendingBegin = true
	case "END":
		if s.caseDepth > 0 {
			s.caseDepth--
			return
		}
		s.pendingEndKeyword = true
	}
}

// openTransactSQLBody records, at the first statement of a body an AS opened,
// what it opens with.
func (s *State) openTransactSQLBody(opening transactSQLBody) {
	if s.routineBodyOpener && s.transactSQLBody == bodyUnread {
		s.transactSQLBody = opening
	}
}

// closeTransactSQLBlock records that an END closed a block. Where it left none
// open, the body ends at the next semicolon unless it opened with another
// statement than a block.
func (s *State) closeTransactSQLBlock() {
	if s.compoundDepth == 0 {
		s.blockEnded = true
		s.blocksClosed = s.transactSQLBody != bodyStatements
	}
}

// headerAS reports an AS of a T-SQL routine's header rather than the one that
// opens its body: the AS of EXECUTE AS, or one before a parameter's type, as
// in @a AS INT.
func (s State) headerAS() bool {
	return s.before.variable || s.before == wordToken("EXECUTE") || s.before == wordToken("EXEC")
}

// RunsPastBlocks reports a T-SQL routine body that has closed a block and runs
// on to the end of its batch, because it does not open with one. No statement
// that must open its batch is part of it.
func (s State) RunsPastBlocks() bool {
	return s.inCompoundCreate && s.transactSQLBody == bodyStatements && s.blockEnded
}

// Symbol feeds one punctuation token, such as `{` or `)`. YQL reads the
// braces around a lambda's body. PL/SQL reads parentheses, in a unit's header
// and inside its body, and an IS or an AS inside them opens nothing: a
// parameter's default may be CAST(1 AS NUMBER), and an IS NULL may stand in
// a condition. Every other grammar reads a header's parentheses, and the
// punctuation that makes the word after it a name.
func (s *State) Symbol(value string) {
	if s.plsql() && !s.begun && s.readsLabel(value) {
		return
	}
	if s.rule {
		s.ruleParens = parenDepth(s.ruleParens, value)
	}
	s.begun = true
	s.before, s.last = s.last, token{text: value, symbol: true}
	if s.readsHeader() {
		s.headerParens = parenDepth(s.headerParens, value)
	}
	switch {
	case s.bodies == descriptor.BodiesYQL:
		s.yql.symbol(value)
	case s.plsqlBody:
		s.blocks.symbol(value)
	case s.compoundStatement:
		s.statement.symbol(value)
	case s.plain.open:
		s.plain.token()
	case s.readsRoutineHeader():
		s.routine.symbol(value)
	case s.readsTriggerHeader():
		s.trigger.symbol(value)
	case s.readsDefiner():
		s.definerHost = value == "@" || (value == "." && s.definerHost)
		s.definerName = value == "=" || s.definerHost
	}
}

// readsLabel reads value as part of the <<label>> an anonymous PL/SQL block may
// open with, and reports whether it is.
func (s *State) readsLabel(value string) bool {
	switch {
	case value != "" && strings.Trim(value, "<") == "":
		s.label += len(value)
	case s.label > 0 && value != "" && strings.Trim(value, ">") == "":
		s.label -= len(value)
	}
	return s.label > 0 || strings.Trim(value, "<>") == ""
}

// Literal feeds one string literal. A routine's header reads one: the string
// after COMMENT is part of the header, and a string in the place of a word
// ends it. So does a DEFINER clause, whose user and host may be strings. A
// compound body reads one as an operand, after which an END closes a CASE
// expression ([compound.Blocks]).
func (s *State) Literal() {
	s.before, s.last = s.last, token{}
	switch {
	case s.compoundStatement:
		s.statement.literal()
	case s.plain.open:
		s.plain.token()
	case s.readsRoutineHeader():
		s.routine.literal()
	case s.readsDefiner():
		s.definerName = false
		s.definerHost = false
	}
}

// readsHeader reports whether the state stands in the header of a CREATE of a
// compound object, after the object's kind and before any body.
func (s State) readsHeader() bool {
	return !s.inCompoundCreate &&
		(s.createPrefix == createPrefixCreateObject || s.createPrefix == createPrefixCreateObjectBeforeBody)
}

// readsDefiner reports whether the state stands in a DEFINER clause after
// CREATE, before the object kind.
func (s State) readsDefiner() bool {
	return s.definer && s.createPrefix == createPrefixCreate
}

// readsRoutineHeader reports whether the state stands in the header of a
// CREATE FUNCTION or CREATE PROCEDURE whose body may be one compound
// statement without BEGIN, before any body opened.
func (s State) readsRoutineHeader() bool {
	return !s.inCompoundCreate && s.routine.reading()
}

// readsTriggerHeader reports whether the state stands in the header of a
// CREATE TRIGGER whose body may be one compound statement without BEGIN: a
// grammar with no body opener of its own, before any body opened. A MySQL
// event's header is read the same way.
func (s State) readsTriggerHeader() bool {
	return !s.inCompoundCreate && s.createPrefix == createPrefixCreateObjectBeforeBody &&
		(s.createObject == "TRIGGER" || s.createObject == "EVENT") && !s.transactSQL() && !s.plsql()
}

// parenDepth is the depth of parentheses after value, read at depth.
func parenDepth(depth int, value string) int {
	switch value {
	case "(":
		return depth + 1
	case ")":
		return max(depth-1, 0)
	default:
		return depth
	}
}

type createStatementPrefix int

const (
	createPrefixNone createStatementPrefix = iota
	createPrefixCreate
	createPrefixCreateObject
	createPrefixCreateObjectBeforeBody
)

func (s *State) observeCreatePrefix(value string) {
	switch s.createPrefix {
	case createPrefixNone:
		if value == "CREATE" {
			s.createPrefix = createPrefixCreate
		}
		return

	case createPrefixCreate:
		s.observeCreateModifier(value)
		return

	case createPrefixCreateObject:
		// A PL/SQL TYPE holds statements only in its BODY. `CREATE TYPE t AS
		// OBJECT (...)` is a declaration whose AS opens nothing.
		if s.createObject == "TYPE" && value != "BODY" {
			s.createPrefix = createPrefixNone
			return
		}
		s.createPrefix = createPrefixCreateObjectBeforeBody
		// A quoted name is not a word, so in CREATE PACKAGE "S"."P" AS the
		// word after the object kind is already the one that opens the body.
		if s.plsql() && (value == "IS" || value == "AS") {
			s.observePLSQLBeforeBody(value)
		}
		// So is the first word after a routine's parameter list, in CREATE
		// PROCEDURE `p`() IF.
		if s.routine.stage >= routineCharacteristics {
			s.observeBeforeBody(value)
		}
		return

	case createPrefixCreateObjectBeforeBody:
		s.observeBeforeBody(value)
	}
}

// observeCreateModifier reads the word after CREATE: the kind of a compound
// object, a modifier that may stand before one, or a word that makes the
// statement no compound CREATE.
func (s *State) observeCreateModifier(value string) {
	if s.observeCreateObject(value) {
		return
	}
	if value == "DEFINER" && !s.definer {
		s.definer = true
		return
	}
	if s.definer {
		s.observeDefinerWord(value)
		return
	}
	if value == "OR" || value == "ALTER" || value == "REPLACE" {
		return
	}
	// PostgreSQL's CREATE RULE ... DO ALSO (INSERT ...; DELETE ...).
	s.rule = value == "RULE"
	// SQLite's CREATE TEMP TRIGGER. Read as the object kind, the word ends the
	// compound CREATE, and the trigger is cut at the first semicolon inside
	// its body.
	if value == "TEMP" || value == "TEMPORARY" {
		return
	}
	// MariaDB's CREATE AGGREGATE FUNCTION. Read as the object kind, the word
	// ends the compound CREATE, and the function is cut at the first
	// semicolon inside its body (stokaro/ptah#7271).
	if s.routines && value == "AGGREGATE" {
		return
	}
	// DBMS_METADATA.GET_DDL writes CREATE OR REPLACE EDITIONABLE PACKAGE
	// BODY, and NONEDITIONABLE takes the same place.
	if s.plsql() && (value == "EDITIONABLE" || value == "NONEDITIONABLE") {
		return
	}
	// CREATE MLE MODULE holds JavaScript code after an AS; CREATE MLE ENV
	// has no AS outside parentheses, so it holds none.
	if s.plsql() && value == "MLE" {
		s.createPrefix = createPrefixCreateObjectBeforeBody
		s.createObject = value
		return
	}
	s.createPrefix = createPrefixNone
}

// observeCreateObject reads value as the kind of a compound object and reports
// whether it is one. After ALTER only an EVENT is.
func (s *State) observeCreateObject(value string) bool {
	if !s.isCompoundCreateObject(value) || (s.altering && value != "EVENT") {
		return false
	}
	s.createPrefix = createPrefixCreateObject
	s.createObject = value
	if s.routines && (value == "FUNCTION" || value == "PROCEDURE") {
		s.routine = routineHeaderOf(value)
	}
	if value == "EVENT" {
		s.trigger = triggerHeader{stage: eventBeforeDo}
	}
	return true
}

// observeDefinerWord reads a word of MySQL's DEFINER clause, before the object
// kind. The clause is `DEFINER = account`, where the account is CURRENT_USER,
// CURRENT_ROLE, or a user and a host, `root`@`localhost`; a scanner that feeds
// quoted names gives each as a word, and one that does not gives neither. SQL
// SECURITY and its DEFINER or INVOKER, and MariaDB's AGGREGATE, may follow.
// Read as the object kind, the user's name ends the compound CREATE, and the
// body is cut at its first semicolon (stokaro/ptah#7263). Any other word ends
// the clause, and the statement is no compound CREATE: a VIEW holds no body,
// and FUNCTION, EVENT, BEGIN and END are not reserved, so each may name a
// column in the view's query.
func (s *State) observeDefinerWord(value string) {
	name := s.definerName
	s.definerName = false
	s.definerHost = s.definerHost && name
	switch {
	case value == "VIEW":
		s.createPrefix = createPrefixNone
	case name:
	case value == "SQL", value == "SECURITY", value == "DEFINER", value == "INVOKER",
		value == "AGGREGATE", value == "CURRENT_USER", value == "CURRENT_ROLE":
	default:
		s.createPrefix = createPrefixNone
	}
}

// observeBeforeBody watches the words of a compound CREATE after its object
// kind for the one that opens the body.
//
// In the MySQL family a routine's, a trigger's and an event's header says
// where the body starts, so a BEGIN anywhere else opens nothing: a body that
// is a plain statement may name a column begin, as `DO DELETE FROM sessions
// WHERE begin < NOW()` does, and opened as a block it takes every statement
// after the CREATE into it (stokaro/ptah#7280). PostgreSQL's and SQLite's
// headers are read by position too ([State.observePlainBlockHeader]). With no
// dialect, a BEGIN opens the body wherever a name cannot stand: a SQLite
// trigger may have no FOR EACH ROW, and a WHEN clause before its BEGIN.
func (s *State) observeBeforeBody(value string) {
	if s.transactSQLRoutineObject() && value == "AS" && !s.headerAS() {
		s.inCompoundCreate = true
		s.routineBodyOpener = true
		s.pendingEndKeyword = false
		return
	}
	if s.plsql() {
		s.observePLSQLBeforeBody(value)
		return
	}
	if s.plainBlocks() {
		s.observePlainBlockHeader(value)
		return
	}
	if s.routine.stage != routineNone {
		s.openBody(s.routine.word(value), value)
		return
	}
	if s.readsTriggerHeader() {
		opening := s.trigger.word(value)
		if s.routines || opening == opensStatement {
			s.openBody(opening, value)
			return
		}
	}
	if value == "BEGIN" && s.headerParens == 0 && !s.before.precedesName() {
		s.openBody(opensBlock, value)
	}
}

// openBody opens the body a header's word opens, at that word.
//
// In the MySQL family a BEGIN block is followed through [statementBody], as a
// compound statement written without BEGIN is, so the two cannot disagree
// about which BEGIN and which END is a keyword. BEGIN and END are not reserved
// there, and counted wherever they stand, a column begin opens a block that no
// END closes (stokaro/ptah#7282).
func (s *State) openBody(opening bodyOpening, value string) {
	switch {
	case opening == opensBlock && !s.routines:
		s.inCompoundCreate = true
		s.compoundDepth = 1
		s.pendingEndKeyword = false
	case opening != opensNothing:
		s.inCompoundCreate = true
		s.compoundStatement = true
		s.statement = newStatementBody()
		s.statement.word(value)
	}
}

// observePLSQLBeforeBody watches the header of a PL/SQL CREATE for the word
// that opens its body.
func (s *State) observePLSQLBeforeBody(value string) {
	if s.createObject == "MLE" {
		s.observeModuleHeader(value)
		return
	}
	if s.pendingBody {
		s.pendingBody = false
		if plsqlCallSpec(value) {
			// A call spec: the routine's body is Java, C or an MLE module, so
			// it holds no block and ends at its semicolon, which belongs to it
			// as the semicolon after a block's END does.
			s.openPLSQL(true)
			s.blocks.open = nil
			s.blocks.inline = inlineCallSpec(value)
			return
		}
		s.openPLSQL(true)
		s.blocks.word(value)
		return
	}
	// A conditional compilation directive's condition, written between $IF
	// or $ELSIF and $THEN, opens nothing: $IF $$debug IS NULL $THEN AUTHID
	// CURRENT_USER $END is a header clause. Neither does an IS or an AS
	// inside the parameters.
	if s.headerCondition || value == "$IF" || value == "$ELSIF" {
		s.headerCondition = value != "$THEN"
		return
	}
	if s.headerParens > 0 {
		return
	}
	// PL/SQL opens a routine body with IS or AS, and what follows may be a
	// declaration section rather than BEGIN. Waiting for BEGIN splits
	// `FUNCTION f RETURN NUMBER IS x NUMBER := 0; BEGIN ... END;` at the
	// semicolon after the declaration, and the four fragments that come out
	// are four statements the server refuses.
	if s.plsqlRoutineObject() && (value == "IS" || value == "AS") {
		if s.createObject == "FUNCTION" || s.createObject == "PROCEDURE" {
			s.pendingBody = true
			return
		}
		s.openPLSQL(true)
		return
	}
	// A compound trigger's body follows COMPOUND TRIGGER: a declaration
	// section and timing points such as BEFORE STATEMENT IS ... END BEFORE
	// STATEMENT, closed by the END of the trigger.
	if s.createObject == "TRIGGER" && s.pendingCompound && value == "TRIGGER" {
		s.pendingCompound = false
		s.openPLSQL(true)
		s.blocks.compound = true
		return
	}
	s.pendingCompound = s.createObject == "TRIGGER" && value == "COMPOUND"
	// A trigger reaches its body through BEGIN, or through DECLARE when
	// it has a declaration section. Its block ends with the semicolon
	// that belongs to it, and a trigger handed over without one is
	// created INVALID -- measured, and invisible from USER_TRIGGERS,
	// which reports it ENABLED all the same.
	if value == "BEGIN" || value == "DECLARE" {
		s.openPLSQL(value == "DECLARE")
	}
}

// observeModuleHeader watches the header of CREATE MLE MODULE, [IF NOT
// EXISTS] name [LANGUAGE JAVASCRIPT] [VERSION '...'], for the AS after which
// its code starts. A module read from a file or a large object, USING BFILE,
// BLOB or CLOB, has no such AS outside parentheses, so it holds no code in
// the statement, which ends at its semicolon.
func (s *State) observeModuleHeader(value string) {
	if value == "AS" && s.headerParens == 0 {
		s.moduleCode = true
		s.createPrefix = createPrefixNone
	}
}

// openPLSQL enters the body of a PL/SQL CREATE with its outermost block open:
// in its declaration section when IS, AS or DECLARE opened it, and past it
// when BEGIN did.
func (s *State) openPLSQL(declaring bool) {
	s.inCompoundCreate = true
	s.routineBodyOpener = true
	s.plsqlBody = true
	s.blocks = plsqlBlocks{open: []bool{declaring}, leading: true}
}

// InlineBody reports whether the token that starts at text[start], the first
// one after whitespace and comments, opens the JavaScript code of an inline
// MLE call spec or of an MLE module, and if it does, returns the offset where
// the code ends. The state then reads on past the code, so a scanner takes
// text[start:end] into the statement whole, and resumes at end. A scanner asks
// before it feeds a token to [State.Word] or [State.Symbol], and the answer is
// false for every dialect but one whose bodies are PL/SQL, and everywhere but
// after MLE LANGUAGE JAVASCRIPT and its optional PURE, and after the AS of
// CREATE MLE MODULE.
//
// A module's code has no delimiter, so it ends at the start of the dialect's
// terminator line, the `/` alone on its line in SQL*Plus.
//
// The code is text no SQL scanner can read: a JavaScript string or comment
// holds an apostrophe or a semicolon as readily as code does. So the state
// reads it the way Oracle does, measured on 23.26.3: the opening delimiter is
// the run of characters up to the next whitespace, {{ in the usual spelling;
// the code ends at the first occurrence of the closing delimiter, wherever it
// stands, even inside a JavaScript string. An opening delimiter made only of
// opening brackets closes with their mates in reverse order, so {{ closes
// with }} and ({ with }); any other opening delimiter, such as ~~ or js,
// closes with itself. Code whose closing delimiter is missing runs to the end
// of text, and the unit is [State.Unterminated].
func (s *State) InlineBody(text string, start int) (end int, ok bool) {
	if s.moduleCode && start < len(text) {
		s.moduleCode = false
		return s.moduleCodeEnd(text, start)
	}
	if !s.plsqlBody || start >= len(text) || (s.blocks.inline != inlineReady && s.blocks.inline != inlinePure) {
		return 0, false
	}
	if s.blocks.inline == inlineReady && pureKeywordAt(text, start) {
		return 0, false
	}
	s.blocks.inline = inlineNone
	run := start
	for run < len(text) && !isSpaceByte(text[run]) {
		run++
	}
	closing := closingDelimiter(text[start:run])
	at := strings.Index(text[run:], closing)
	if at < 0 {
		s.inlineOpen = true
		return len(text), true
	}
	return run + at + len(closing), true
}

// moduleCodeEnd returns the offset where the code of an MLE module that
// starts at text[start] ends: the start of the dialect's terminator line, the
// `/` alone on its line that ends the statement in SQL*Plus. The code has no
// delimiter of its own and holds semicolons as readily as any JavaScript, so
// the line is the one end there is. Code that never reaches such a line runs
// to the end of text, and the unit is [State.Unterminated].
func (s *State) moduleCodeEnd(text string, start int) (int, bool) {
	for line := start; line < len(text); {
		at := line
		for at < len(text) && (text[at] == ' ' || text[at] == '\t') {
			at++
		}
		if sqlbatch.TerminatorLineAt(text, at, s.terminator) {
			return at, true
		}
		next := strings.IndexAny(text[line:], "\r\n")
		if next < 0 {
			break
		}
		line += next + 1
	}
	s.inlineOpen = true
	return len(text), true
}

// pureKeywordAt reports whether text[start:] begins with the word PURE, which
// marks the code that follows it as unable to reach the database.
func pureKeywordAt(text string, start int) bool {
	const pure = "PURE"
	if len(text)-start < len(pure) || !strings.EqualFold(text[start:start+len(pure)], pure) {
		return false
	}
	next := start + len(pure)
	return next == len(text) || !isWordByte(text[next])
}

// closingDelimiter is the delimiter that closes inline code opened by
// opening; see [State.InlineBody].
func closingDelimiter(opening string) string {
	closing := make([]byte, len(opening))
	for i := range len(opening) {
		mate, ok := closingBracket(opening[i])
		if !ok {
			return opening
		}
		closing[len(opening)-1-i] = mate
	}
	return string(closing)
}

// closingBracket is the mate of an opening bracket.
func closingBracket(c byte) (byte, bool) {
	switch c {
	case '{':
		return '}', true
	case '(':
		return ')', true
	case '[':
		return ']', true
	case '<':
		return '>', true
	default:
		return 0, false
	}
}

func isSpaceByte(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v'
}

func isWordByte(c byte) bool {
	return c == '_' || c == '$' || c == '#' || '0' <= c && c <= '9' || 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z'
}

// plsqlCallSpec reports whether value, the word after a subprogram's IS or
// AS, starts a call spec: LANGUAGE JAVA, LANGUAGE C, EXTERNAL, or an MLE
// module. A call spec holds no block, so it ends at its own semicolon, which
// is part of its text: sent without it, a standalone call spec is created
// INVALID with PLS-00103, as a block sent without the semicolon after its END
// is.
func plsqlCallSpec(value string) bool {
	switch value {
	case "LANGUAGE", "EXTERNAL", "MLE":
		return true
	default:
		return false
	}
}

func (s State) isCompoundCreateObject(value string) bool {
	switch value {
	case "FUNCTION", "PROCEDURE":
		return s.bodies != descriptor.BodiesNone && s.bodies != descriptor.BodiesTriggerBlock
	case "TRIGGER":
		return s.bodies != descriptor.BodiesNone && s.bodies != descriptor.BodiesSQLStandard
	case "PROC":
		return s.transactSQL()
	case "PACKAGE", "TYPE":
		return s.plsql()
	case "EVENT":
		// MySQL's CREATE EVENT ... DO BEGIN ... END holds statements in its
		// body. Read as no compound object, the event is cut at the first
		// semicolon inside it (stokaro/ptah#7270). PostgreSQL's CREATE EVENT
		// TRIGGER holds no BEGIN, and its grammar is not this one.
		return s.routines
	default:
		return false
	}
}

func (s State) transactSQLRoutineObject() bool {
	return s.transactSQL() &&
		(s.createObject == "FUNCTION" || s.createObject == "PROC" || s.createObject == "PROCEDURE" || s.createObject == "TRIGGER")
}

// plsqlRoutineObject reports whether the CREATE being scanned is one whose
// body PL/SQL opens with IS or AS: a function, a procedure, a package, a
// package body or a type body. A function's or a procedure's IS or AS may
// start a call spec instead, which opens no body; see [plsqlCallSpec].
//
// A TRIGGER is not in the set, and it is the one exclusion worth stating. Its
// body is opened by BEGIN, which is why Oracle triggers split correctly before
// this arm existed -- and its HEADER carries a standalone AS of its own, in
// `REFERENCING OLD AS o NEW AS n`, which opens nothing. A trigger whose body is
// a CALL has neither BEGIN nor END, so treating that AS as the opener would
// keep every semicolon after it and swallow the rest of the file into one
// statement.
func (s State) plsqlRoutineObject() bool {
	if !s.plsql() {
		return false
	}
	switch s.createObject {
	case "FUNCTION", "PROCEDURE", "PACKAGE", "TYPE":
		return true
	default:
		return false
	}
}

// plsqlBlocks follows the blocks of a PL/SQL body, so the semicolon after the
// END that closes the outermost one, and no earlier one, ends the CREATE.
//
// A block is opened by the IS or AS of a subprogram, by DECLARE or by BEGIN,
// and closed by END. The BEGIN that follows a block's declaration section
// opens no block of its own: it moves the block from its declarations to its
// statements. So a package body, whose subprograms each open and close a
// block of their own, ends at the END of the package, as does a package
// without an initialization section, which has no BEGIN at all.
//
// IS and AS open a block only after FUNCTION or PROCEDURE and before the next
// semicolon, outside parentheses: elsewhere they are a cursor's or a type's
// IS, an alias's AS, a CAST's AS in a parameter's default, or a condition's IS
// NULL. The AS of a constructor's RETURN SELF AS RESULT opens nothing either.
// Neither opens a block when the next word starts a call spec, as in FUNCTION
// f RETURN NUMBER AS LANGUAGE JAVA NAME '...'. A subprogram declared without a
// body, as a package specification or a forward declaration declares one,
// ends at its semicolon and opens nothing.
//
// In a compound trigger, a timing point such as BEFORE STATEMENT or AFTER
// EACH ROW, written as the first word of a declaration in the trigger's own
// section, opens a block with its IS, closed by END BEFORE STATEMENT.
//
// A conditional compilation directive's $IF, $THEN, $ELSIF, $ELSE, $END and
// $ERROR are words of their own to every scanner that feeds this state, never
// IF or END, and they open and close no block. The server compiles one branch
// of a $IF and drops the rest, so each branch is read from the state the $IF
// found, and the code after $END is read from the state the last branch left:
// a FUNCTION after $END starts a declaration when one could start before the
// $IF, whatever the branches hold. A condition, between $IF or $ELSIF and
// $THEN, and an error message, between $ERROR and its $END, are not code.
type plsqlBlocks struct {
	// open holds one entry per open block, the innermost last, true while
	// the block is still in its declaration section.
	open []bool
	// cases counts the CASE expressions and statements open, whose END
	// closes no block.
	cases int
	// pendingEnd holds an END until the word after it says whether it closes
	// a block: END IF and END LOOP do not.
	pendingEnd bool
	// pendingCaseEnd holds the END of a CASE, so the CASE of END CASE opens
	// none.
	pendingCaseEnd bool
	// subprogram records FUNCTION or PROCEDURE since the last semicolon.
	subprogram bool
	// leading reports that every word read since the innermost block opened,
	// or since the last semicolon, is a subprogram modifier such as MEMBER or
	// CONSTRUCTOR, so a FUNCTION or a PROCEDURE read now starts a declaration.
	leading bool
	// parens counts the parentheses open since the last semicolon.
	parens int
	// previous is the word read last, so the AS after SELF opens nothing.
	previous string
	// words counts the words read since the outermost block opened or since
	// the last semicolon, so a timing point is known by being the first.
	words int
	// pendingOpen holds a subprogram's IS or AS until the word after it says
	// whether it opens a block or starts a call spec.
	pendingOpen bool
	// compound reports a compound trigger, whose timing points open blocks.
	compound bool
	// inline is how much of an inline MLE call spec's head has been read.
	inline inlineStage
	// directive is what a conditional compilation directive left to read:
	// its condition or its error message.
	directive directiveStage
	// branches holds, for each $IF open, the innermost last, the state the
	// $IF found, which each of its branches is read from.
	branches []plsqlBlocks
}

// directiveStage is the part of a conditional compilation directive being
// read; see [plsqlBlocks].
type directiveStage int

const (
	directiveNone directiveStage = iota
	// directiveCondition reads the condition of a $IF or a $ELSIF, up to
	// its $THEN.
	directiveCondition
	// directiveMessage reads the message of a $ERROR, up to its $END.
	directiveMessage
)

// directiveWord reads value as a word of a conditional compilation
// directive, and reports whether it was one; see [plsqlBlocks].
func (b *plsqlBlocks) directiveWord(value string) bool {
	switch b.directive {
	case directiveCondition:
		if value == "$THEN" {
			b.directive = directiveNone
		}
		return true
	case directiveMessage:
		if value == "$END" {
			b.directive = directiveNone
		}
		return true
	}
	switch value {
	case "$IF":
		b.branches = append(b.branches, b.branchStart())
		b.directive = directiveCondition
	case "$ELSIF":
		b.restartBranch()
		b.directive = directiveCondition
	case "$ELSE":
		b.restartBranch()
	case "$END":
		if last := len(b.branches) - 1; last >= 0 {
			b.branches = b.branches[:last]
		}
	case "$ERROR":
		b.directive = directiveMessage
	default:
		return false
	}
	return true
}

// branchStart is a copy of the state that a branch of a $IF read now starts
// from.
func (b *plsqlBlocks) branchStart() plsqlBlocks {
	start := *b
	start.open = slices.Clone(b.open)
	start.branches = nil
	return start
}

// restartBranch returns to the state the innermost $IF found, so the branch
// that starts now is read as if the ones before it were not there.
func (b *plsqlBlocks) restartBranch() {
	last := len(b.branches) - 1
	if last < 0 {
		return
	}
	branches := b.branches
	*b = branches[last]
	b.open = slices.Clone(b.open)
	b.branches = branches
}

// inlineStage follows the head of an inline MLE call spec, MLE LANGUAGE
// JAVASCRIPT [PURE], up to the delimited code that follows it; see
// [State.InlineBody].
type inlineStage int

const (
	inlineNone inlineStage = iota
	// inlineMLE has read the MLE that started a call spec.
	inlineMLE
	// inlineLanguage has read LANGUAGE after it.
	inlineLanguage
	// inlineReady has read the language's name, so the code or PURE follows.
	inlineReady
	// inlinePure has read PURE, so the code follows.
	inlinePure
)

// inlineCallSpec is the stage a call spec started by value enters: one
// started by MLE may be an inline one, and every other call spec is not.
func inlineCallSpec(value string) inlineStage {
	if value == "MLE" {
		return inlineMLE
	}
	return inlineNone
}

// inlineWord reads value as a word of an inline MLE call spec's head, and
// reports whether it was one. MLE MODULE starts a call spec that names a
// module, and holds no code of its own.
func (b *plsqlBlocks) inlineWord(value string) bool {
	stage := b.inline
	b.inline = inlineNone
	switch {
	case stage == inlineMLE && value == "LANGUAGE":
		b.inline = inlineLanguage
	case stage == inlineLanguage:
		b.inline = inlineReady
	case stage == inlineReady && value == "PURE":
		b.inline = inlinePure
	default:
		return false
	}
	return true
}

func (b *plsqlBlocks) word(value string) {
	if b.directiveWord(value) {
		return
	}
	previous := b.previous
	b.previous = value
	b.words++
	if b.resolvePending(value) {
		b.leading = false
		return
	}
	if b.inlineWord(value) {
		return
	}
	leading := b.leading
	b.leading = leading && subprogramModifier(value)
	switch value {
	case "CASE":
		b.cases++
	case "END":
		if b.cases > 0 {
			b.cases--
			b.pendingCaseEnd = true
			return
		}
		b.pendingEnd = true
	case "BEGIN":
		if last := len(b.open) - 1; last >= 0 && b.open[last] {
			b.open[last] = false
		} else {
			b.open = append(b.open, false)
		}
		b.subprogram = false
	case "DECLARE":
		b.open = append(b.open, true)
		b.leading = true
	default:
		b.header(value, previous, leading)
	}
}

// resolvePending settles what the word before value left waiting: a
// subprogram's IS or AS, which opens a block unless value starts a call spec;
// an END, whose label value may be; and a CASE's END, which value may finish
// as END CASE. It reports whether value is used up.
func (b *plsqlBlocks) resolvePending(value string) bool {
	if b.pendingOpen {
		b.pendingOpen = false
		if plsqlCallSpec(value) {
			b.inline = inlineCallSpec(value)
			return true
		}
		b.open = append(b.open, true)
		b.leading = true
	}
	if b.pendingEnd {
		b.pendingEnd = false
		if !isEndContinuationKeyword(value) {
			// The word is the closed block's label.
			b.close()
		}
		return true
	}
	if b.pendingCaseEnd {
		b.pendingCaseEnd = false
		return value == "CASE"
	}
	return false
}

// header reads the words of a subprogram's or a timing point's header, up to
// the IS or AS that opens its block. previous is the word before value, and
// leading reports that value starts a declaration.
//
// FUNCTION and PROCEDURE start a header only there: as the first word of a
// declaration, after its modifiers, in a declaration section. Neither is
// reserved in SQL, so a column may carry either name, and a statement such as
// SELECT function INTO v FROM t WHERE id IS NULL, read as a header, would
// open a block at its IS that nothing closes (stokaro/ptah#6901). A cursor's
// query in a declaration section starts with CURSOR, so a FUNCTION inside it
// starts nothing either.
func (b *plsqlBlocks) header(value, previous string, leading bool) {
	switch value {
	case "FUNCTION", "PROCEDURE":
		b.subprogram = leading && b.declaring()
	case "BEFORE", "AFTER", "INSTEAD":
		if b.compound && b.words == 1 && len(b.open) == 1 && b.open[0] {
			b.subprogram = true
		}
	case "IS", "AS":
		if b.subprogram && b.parens == 0 && (value == "IS" || previous != "SELF") {
			b.pendingOpen = true
			b.subprogram = false
		}
	}
}

// symbol reads a punctuation token. Punctuation after a CASE's END ends the
// CASE, so the word after it is not the CASE of END CASE: in
// CASE ... END || CASE ... END, the second CASE opens an expression of its
// own (stokaro/ptah#6902). It also ends the words of an inline MLE call
// spec's head that a scanner did not take its body after.
func (b *plsqlBlocks) symbol(value string) {
	b.pendingCaseEnd = false
	b.inline = inlineNone
	switch value {
	case "(":
		b.parens++
	case ")":
		b.parens = max(b.parens-1, 0)
	}
}

// semicolon reads a semicolon and reports whether a block or a conditional
// compilation branch is still open, so the semicolon is body text. A branch
// may close the outermost block, as in $IF c $THEN RETURN 1; END; $ELSE
// RETURN 2; END; $END: the server compiles one of them, so the unit ends
// after the $END, never at a semicolon inside a branch.
func (b *plsqlBlocks) semicolon() bool {
	if b.pendingEnd {
		b.pendingEnd = false
		b.close()
	}
	b.pendingCaseEnd = false
	b.subprogram = false
	b.pendingOpen = false
	b.inline = inlineNone
	b.parens = 0
	b.words = 0
	b.leading = true
	return len(b.open) > 0 || len(b.branches) > 0
}

// declaring reports whether the innermost open block is still in its
// declaration section.
func (b *plsqlBlocks) declaring() bool {
	last := len(b.open) - 1
	return last >= 0 && b.open[last]
}

// subprogramModifier reports whether value may stand before FUNCTION or
// PROCEDURE in a declaration: the words of a type body's MEMBER, STATIC, MAP
// MEMBER, ORDER MEMBER, CONSTRUCTOR and OVERRIDING subprograms, and the FINAL,
// INSTANTIABLE and NOT that may precede them.
func subprogramModifier(value string) bool {
	switch value {
	case "CONSTRUCTOR", "MEMBER", "STATIC", "MAP", "ORDER", "OVERRIDING", "FINAL", "INSTANTIABLE", "NOT":
		return true
	default:
		return false
	}
}

func (b *plsqlBlocks) close() {
	if last := len(b.open) - 1; last >= 0 {
		b.open = b.open[:last]
	}
}

func (s State) transactSQL() bool {
	return s.bodies == descriptor.BodiesTransactSQL
}

func (s State) plsql() bool {
	return s.bodies == descriptor.BodiesPLSQL
}

// isEndContinuationKeyword reports whether value, read after an END, names
// the construct the END closes rather than ending a block: END IF, END LOOP,
// END REPEAT, END WHILE, END CASE and MariaDB's END FOR.
func isEndContinuationKeyword(value string) bool {
	switch value {
	case "IF", "LOOP", "REPEAT", "WHILE", "CASE", "FOR":
		return true
	default:
		return false
	}
}

// Unterminated reports that the text read so far ends inside a PL/SQL unit:
// its outermost block is still open, a call spec has not reached its
// semicolon, or its IS or AS still waits for the word that says what it
// opens. A script that ends there is cut short, or written in a shape this
// state does not read. Sent as it is, the unit is created INVALID, with every
// statement after it inside its text.
func (s State) Unterminated() bool {
	return s.pendingBody || s.inlineOpen || s.plsqlBody && s.inCompoundCreate
}

// InsideBody reports that the text read so far is inside a compound body no
// END has closed: a BEGIN ... END block whose outermost END is not yet read,
// or a PL/SQL unit [State.Unterminated] reports. An END followed by IF, CASE,
// LOOP, WHILE or REPEAT closes no block, so a text that ends with END IF is
// still inside its body. A reader that stops at the end of its input without
// the semicolon after the END asks it to tell a complete body from a cut one.
func (s State) InsideBody() bool {
	if s.bodies == descriptor.BodiesYQL {
		return s.yql.inside()
	}
	if s.Unterminated() {
		return true
	}
	if !s.inCompoundCreate || s.plsqlBody {
		return false
	}
	if s.compoundStatement {
		return !s.statement.closed
	}
	if s.plain.open {
		return !s.plain.closed
	}
	return !s.pendingEndKeyword || s.compoundDepth > 1
}

// BodyOpened reports that the statement read so far has opened a compound
// body: a BEGIN ... END block, a PL/SQL unit's body, or a trigger body that is
// one compound statement. It stays true after the body's closing END, up to
// the semicolon that ends the statement.
func (s State) BodyOpened() bool {
	return s.inCompoundCreate
}

// TerminatorBelongsToStatement reports that the semicolon just declined by
// [State.KeepSemicolonInsideStatement] is part of what was written rather than
// the client's terminator. It is only ever true for a PL/SQL unit, a block or
// a call spec, whose own syntax requires the semicolon -- which is why
// Oracle's client terminates such a unit with a `/` on the next line instead.
//
// Handing an Oracle server `... END` without it is not an error the driver
// reports: measured on 23.26.2.0.0 through go-ora, CREATE OR REPLACE FUNCTION
// returned no error, USER_OBJECTS reported the function INVALID with PLS-00103
// in USER_ERRORS, and USER_PROCEDURES did not list it at all -- so an apply
// reported success and left a routine nothing could call.
func (s State) TerminatorBelongsToStatement() bool {
	return s.terminatorBelongsToStatement
}

// KeepSemicolonInsideStatement reports whether the semicolon now being read is
// body text rather than a statement terminator. It advances the state, so it is
// called once per semicolon.
func (s *State) KeepSemicolonInsideStatement() bool {
	if s.bodies == descriptor.BodiesYQL {
		// A semicolon separates the words on either side of it as well, so
		// END; DO is not END DO.
		s.yql.separate()
		return s.yql.inside()
	}
	s.before, s.last = token{}, token{}
	s.pendingBlock = false
	if !s.inCompoundCreate {
		return s.ruleParens > 0
	}
	if s.plain.open {
		s.inCompoundCreate = s.plain.semicolon()
		return s.inCompoundCreate
	}
	if s.plsqlBody {
		if s.blocks.semicolon() {
			return true
		}
		s.inCompoundCreate = false
		s.terminatorBelongsToStatement = true
		return false
	}
	if s.compoundStatement {
		if s.statement.semicolon() {
			return true
		}
		s.inCompoundCreate = false
		return false
	}
	if s.blocksClosed {
		s.inCompoundCreate = false
		return false
	}
	if s.routineBodyOpener && !s.pendingEndKeyword {
		return true
	}
	if !s.pendingEndKeyword {
		return true
	}
	if s.compoundDepth > 0 {
		s.compoundDepth--
	}
	s.pendingEndKeyword = false
	if s.transactSQL() && s.compoundDepth == 0 {
		s.closeTransactSQLBlock()
		if !s.blocksClosed {
			return true
		}
	}
	if s.compoundDepth == 0 {
		s.inCompoundCreate = false
		s.terminatorBelongsToStatement = s.plsqlBody
		return false
	}
	return true
}

// SQLServerBeginOpensBlock reports whether a T-SQL BEGIN followed by the word
// next opens a block that an END closes. BEGIN TRAN, BEGIN TRANSACTION, BEGIN
// DISTRIBUTED TRANSACTION, BEGIN DIALOG and BEGIN CONVERSATION TIMER are
// statements of their own and open nothing.
//
// Three readers ask it and must agree: the parser, which finds where a CREATE
// PROCEDURE or CREATE FUNCTION ends; [State], which decides the same for the
// migration splitters; and the SQL Server owner, which splits the body inside
// it. A second list in any of them would let it read an END as closing a block
// the others never opened.
func SQLServerBeginOpensBlock(next string) bool {
	switch strings.ToUpper(next) {
	case "CONVERSATION", "DIALOG", "DISTRIBUTED", "TRAN", "TRANSACTION":
		return false
	default:
		return true
	}
}

// SQLServerEndClosesBlock reports whether a T-SQL END followed by the word
// next closes a block. END CONVERSATION is a statement of its own and closes
// nothing. The readers of [SQLServerBeginOpensBlock] ask it for the same
// reason.
func SQLServerEndClosesBlock(next string) bool {
	return !strings.EqualFold(next, "CONVERSATION")
}
