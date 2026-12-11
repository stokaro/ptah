// Package chworkload reads and writes the statements that define ClickHouse
// workload entities, `CREATE RESOURCE` and `CREATE WORKLOAD`, as the
// [chschema.WorkloadEntity] model holds them. The SQL source reads a
// declaration through [Parse], the catalog reader reads the server's
// create_query through it, and the renderer writes through [Create],
// [Replace] and [Drop], so a declaration, a read and a plan agree on one
// grammar.
package chworkload

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlident"
)

// ErrUnsupportedForm marks a statement that defines a workload entity in a
// form the model does not hold: a CPU, query slot or memory resource, ON
// CLUSTER, or a conditional or replacing CREATE in a declaration. A reader
// records such an entity as one it cannot describe rather than failing.
var ErrUnsupportedForm = errors.New("unsupported ClickHouse workload entity form")

// Statement is one parsed definition: the entity's name and what it is.
type Statement struct {
	Name   string
	Entity chschema.WorkloadEntity
}

// Parse reads one `CREATE RESOURCE` or `CREATE WORKLOAD` statement, with an
// optional trailing semicolon, read with the shared ClickHouse lexer. Keywords
// take any letter case; a name is a plain identifier, a keyword included, or
// one in backticks, double quotes or typographic double quotes, read as the
// name it stands for. A form the model does not hold is refused with an error
// wrapping [ErrUnsupportedForm]; anything else that is not one of the two
// statements is refused as a syntax error.
//
// The grammar is the server's, measured on 24.11.5, 25.8.33 and 26.11.9:
//
//	CREATE RESOURCE name (READ DISK d | WRITE DISK d | READ ANY DISK | WRITE ANY DISK [, ...])
//	CREATE WORKLOAD name [IN parent] [SETTINGS key = literal [FOR resource] [, ...]]
func Parse(text string) (Statement, error) {
	p := &parser{tokens: tokenize(text)}
	if p.err != nil {
		return Statement{}, p.err
	}
	for _, token := range p.tokens {
		if token.kind == tokenInvalid {
			return Statement{}, fmt.Errorf("syntax error in workload entity statement at %q", token.text)
		}
	}
	if !p.keyword("CREATE") {
		return Statement{}, p.fail("expected CREATE")
	}
	if p.keyword("OR") {
		return Statement{}, fmt.Errorf("%w: CREATE OR REPLACE is a migration operation; a declaration states the entity with CREATE", ErrUnsupportedForm)
	}
	var statement Statement
	var err error
	switch {
	case p.keyword("RESOURCE"):
		statement, err = p.resource()
	case p.keyword("WORKLOAD"):
		statement, err = p.workload()
	default:
		return Statement{}, p.fail("expected RESOURCE or WORKLOAD")
	}
	if err != nil {
		return Statement{}, err
	}
	p.punct(";")
	if !p.done() {
		return Statement{}, p.fail("unexpected text after the statement")
	}
	return statement, nil
}

// Change is what one migration statement does to a workload entity: it
// creates or replaces the entity, or drops it.
type Change struct {
	// Noun is the entity's form, RESOURCE or WORKLOAD.
	Noun string
	// Name is the entity the statement creates, replaces or drops.
	Name string
	// Drop reports DROP RESOURCE or DROP WORKLOAD.
	Drop bool
	// IfNotExists reports a CREATE that leaves an existing entity as it is.
	IfNotExists bool
	// References are the names a created or replaced workload names, its
	// parent and the resources its settings name, sorted and each once. A
	// resource names none.
	References []string
}

// ErrUnreadable marks a statement that begins as one that creates, replaces
// or drops a workload entity and that [ReadChange] cannot read.
var ErrUnreadable = errors.New("cannot read the ClickHouse workload entity statement")

// ReadChange reads one statement of a migration that creates, replaces or
// drops a workload entity, in the forms the server accepts there, measured on
// 26.11.9:
//
//	CREATE [OR REPLACE] RESOURCE|WORKLOAD [IF NOT EXISTS] name [ON CLUSTER c] ...
//	DROP RESOURCE|WORKLOAD [IF EXISTS] name [ON CLUSTER c]
//
// A name is any word, a keyword such as disk, in or for included, or a quoted
// name; a cluster is a name or a string literal such as '{cluster}'; IF NOT
// EXISTS is no clause after OR REPLACE, where IF is the entity's name. A
// resource's definition is read only as far as its balanced parentheses,
// since a resource names no other entity, and a workload setting's value is
// any literal the server reads there. A comment may stand anywhere.
//
// ok is false for every other statement. A statement that begins with DROP
// RESOURCE, DROP WORKLOAD, or CREATE [OR REPLACE] RESOURCE or WORKLOAD but
// that ReadChange cannot read returns ok, an error wrapping [ErrUnreadable],
// and a Change holding only its Noun and Drop, so a caller that decides from
// these statements can refuse what it cannot decide.
func ReadChange(text string) (Change, bool, error) {
	p := &parser{tokens: tokenize(text)}
	var change Change
	orReplace := false
	switch {
	case p.keyword("DROP"):
		change.Drop = true
	case p.peekKeyword("CREATE") && p.peekKeywordAt(1, "OR") && p.peekKeywordAt(2, "REPLACE"):
		p.pos += 3
		orReplace = true
	case p.keyword("CREATE"):
	default:
		return Change{}, false, nil
	}
	switch {
	case p.keyword("RESOURCE"):
		change.Noun = "RESOURCE"
	case p.keyword("WORKLOAD"):
		change.Noun = "WORKLOAD"
	default:
		return Change{}, false, nil
	}
	if err := p.readChange(&change, orReplace); err != nil {
		return Change{Noun: change.Noun, Drop: change.Drop}, true, fmt.Errorf("%w: %w", ErrUnreadable, err)
	}
	return change, true, nil
}

// ParallelStatements returns the statements a PARALLEL WITH group in text
// joins, each as written, in the order written, or text alone where it holds
// no PARALLEL WITH outside parentheses. The server runs the statements of a
// group at once, so `CREATE TABLE t (...) ENGINE = Memory PARALLEL WITH DROP
// WORKLOAD p` drops p, measured on 26.11.9, and a reader of the first
// statement alone misses the drop. The words are read with the shared
// ClickHouse lexer, so PARALLEL WITH inside a comment or a quoted name splits
// nothing.
func ParallelStatements(text string) []string {
	scanner := lexer.NewLexerWithOptions(text, options)
	var words []lexer.Token
	depth := 0
	var statements []string
	start := 0
	for read := scanner.NextToken(); read.Type != lexer.TokenEOF; read = scanner.NextToken() {
		switch {
		case read.Type == lexer.TokenWhitespace || read.Type == lexer.TokenComment:
			continue
		case read.MatchOperatorValue("("):
			depth++
		case read.MatchOperatorValue(")"):
			depth = max(depth-1, 0)
		case depth == 0 && len(words) > 0 && bareWord(read, "WITH") && bareWord(words[len(words)-1], "PARALLEL"):
			statements = append(statements, text[start:words[len(words)-1].Start])
			start = read.End
		}
		words = append(words, read)
	}
	return append(statements, text[start:])
}

// bareWord reports an unquoted identifier that is word in any letter case.
func bareWord(read lexer.Token, word string) bool {
	return read.Type == lexer.TokenIdentifier && strings.EqualFold(read.Value, word)
}

// readChange reads what follows the noun of a change statement into change.
func (p *parser) readChange(change *Change, orReplace bool) error {
	if i := slices.IndexFunc(p.tokens, func(t token) bool { return t.kind == tokenInvalid }); i >= 0 {
		return fmt.Errorf("syntax error in workload entity statement at %q", p.tokens[i].text)
	}
	p.conditional(change, orReplace)
	name, err := p.name()
	if err != nil {
		return err
	}
	change.Name = name
	if err := p.onCluster(); err != nil {
		return err
	}
	switch {
	case change.Drop:
	case change.Noun == "RESOURCE":
		if err := p.balancedParentheses(); err != nil {
			return err
		}
	default:
		if change.References, err = p.changeReferences(); err != nil {
			return err
		}
	}
	p.punct(";")
	if !p.done() {
		return p.fail("unexpected text after the statement")
	}
	return nil
}

// conditional steps over IF EXISTS on a drop, and IF NOT EXISTS on a
// creation that replaces nothing, which it records. Elsewhere IF is a name.
func (p *parser) conditional(change *Change, orReplace bool) {
	switch {
	case change.Drop && p.peekKeyword("IF") && p.peekKeywordAt(1, "EXISTS"):
		p.pos += 2
	case !change.Drop && !orReplace && p.peekKeyword("IF") && p.peekKeywordAt(1, "NOT") && p.peekKeywordAt(2, "EXISTS"):
		p.pos += 3
		change.IfNotExists = true
	}
}

// onCluster steps over an ON CLUSTER clause, whose cluster is a name or a
// string literal.
func (p *parser) onCluster() error {
	if !p.keyword("ON") {
		return nil
	}
	if !p.keyword("CLUSTER") {
		return p.fail("expected CLUSTER after ON")
	}
	if cluster := p.current(); p.done() || cluster.kind != tokenString && cluster.kind != tokenQuoted && cluster.kind != tokenWord {
		return p.fail("expected a cluster name or a string literal")
	}
	p.pos++
	return nil
}

// balancedParentheses steps over a parenthesized group and every group nested
// in it.
func (p *parser) balancedParentheses() error {
	if !p.punct("(") {
		return p.fail("expected ( after the resource name")
	}
	for depth := 1; depth > 0; {
		switch {
		case p.done():
			return p.fail("expected ) to close the resource definition")
		case p.punct("("):
			depth++
		case p.punct(")"):
			depth--
		default:
			p.pos++
		}
	}
	return nil
}

// literalWords are the literals the server reads as a setting value that are
// words rather than numbers or strings.
var literalWords = map[string]bool{"TRUE": true, "FALSE": true, "NULL": true, "INF": true, "NAN": true}

// changeReferences reads a workload's parent and settings as a migration
// writes them and returns the names they name, sorted and each once.
func (p *parser) changeReferences() ([]string, error) {
	workload := chschema.Workload{}
	var err error
	if p.keyword("IN") {
		if workload.Parent, err = p.name(); err != nil {
			return nil, err
		}
	}
	if !p.keyword("SETTINGS") {
		return chschema.WorkloadEntity{Workload: &workload}.References(), nil
	}
	for {
		if setting := p.current(); setting.kind != tokenWord && setting.kind != tokenQuoted || p.done() {
			return nil, p.fail("expected a setting name")
		}
		p.pos++
		if !p.punct("=") {
			return nil, p.fail("expected = after a setting name")
		}
		if !p.punct("+") {
			p.punct("-")
		}
		value := p.current()
		if p.done() || value.kind != tokenNumber && value.kind != tokenString && (value.kind != tokenWord || !literalWords[strings.ToUpper(value.text)]) {
			return nil, p.fail("expected a literal as a setting value")
		}
		p.pos++
		setting := chschema.WorkloadSetting{}
		if p.keyword("FOR") {
			if setting.Resource, err = p.name(); err != nil {
				return nil, err
			}
		}
		workload.Settings = append(workload.Settings, setting)
		if !p.punct(",") {
			return chschema.WorkloadEntity{Workload: &workload}.References(), nil
		}
	}
}

func (p *parser) header() (string, error) {
	if p.peekKeyword("IF") && p.peekKeywordAt(1, "NOT") && p.peekKeywordAt(2, "EXISTS") {
		return "", fmt.Errorf("%w: IF NOT EXISTS leaves an existing entity as it is, so a declaration cannot state it", ErrUnsupportedForm)
	}
	name, err := p.name()
	if err != nil {
		return "", err
	}
	if p.keyword("ON") {
		return "", fmt.Errorf("%w: ON CLUSTER is not supported; Ptah manages the workload entities of the server it connects to", ErrUnsupportedForm)
	}
	return name, nil
}

func (p *parser) resource() (Statement, error) {
	name, err := p.header()
	if err != nil {
		return Statement{}, err
	}
	if !p.punct("(") {
		return Statement{}, p.fail("expected ( after the resource name")
	}
	resource := &chschema.Resource{}
	for {
		clause, err := p.resourceClause()
		if err != nil {
			return Statement{}, err
		}
		resource.Clauses = append(resource.Clauses, clause)
		if p.punct(")") {
			break
		}
		if !p.punct(",") {
			return Statement{}, p.fail("expected , or ) in the resource definition")
		}
	}
	return Statement{Name: name, Entity: chschema.WorkloadEntity{Resource: resource}}, nil
}

func (p *parser) resourceClause() (chschema.ResourceClause, error) {
	var clause chschema.ResourceClause
	switch {
	case p.keyword("READ"):
		clause.Access = chschema.DiskRead
	case p.keyword("WRITE"):
		clause.Access = chschema.DiskWrite
	case p.peekKeyword("MASTER"), p.peekKeyword("WORKER"):
		return clause, fmt.Errorf("%w: a CPU resource (MASTER THREAD, WORKER THREAD) schedules threads, not disk I/O, and Ptah models disk resources only", ErrUnsupportedForm)
	case p.peekKeyword("QUERY"):
		return clause, fmt.Errorf("%w: a query slot resource (QUERY) is not modeled; Ptah models disk resources only", ErrUnsupportedForm)
	case p.peekKeyword("MEMORY"):
		return clause, fmt.Errorf("%w: a memory resource (MEMORY RESERVATION) is not modeled; Ptah models disk resources only", ErrUnsupportedForm)
	default:
		return clause, p.fail("expected READ or WRITE in the resource definition")
	}
	if p.keyword("ANY") {
		if !p.keyword("DISK") {
			return clause, p.fail("expected DISK after ANY")
		}
		return clause, nil
	}
	if !p.keyword("DISK") {
		return clause, p.fail("expected DISK or ANY DISK")
	}
	disk, err := p.name()
	if err != nil {
		return clause, err
	}
	clause.Disk = disk
	return clause, nil
}

func (p *parser) workload() (Statement, error) {
	name, err := p.header()
	if err != nil {
		return Statement{}, err
	}
	workload, err := p.workloadBody()
	if err != nil {
		return Statement{}, err
	}
	return Statement{Name: name, Entity: chschema.WorkloadEntity{Workload: workload}}, nil
}

// workloadBody reads what follows a workload's name: its parent and its
// settings.
func (p *parser) workloadBody() (*chschema.Workload, error) {
	workload := &chschema.Workload{}
	var err error
	if p.keyword("IN") {
		if workload.Parent, err = p.name(); err != nil {
			return nil, err
		}
	}
	if p.keyword("SETTINGS") {
		for {
			setting, err := p.setting()
			if err != nil {
				return nil, err
			}
			workload.Settings = append(workload.Settings, setting)
			if !p.punct(",") {
				break
			}
		}
	}
	return workload, nil
}

func (p *parser) setting() (chschema.WorkloadSetting, error) {
	token := p.current()
	if token.kind != tokenWord {
		return chschema.WorkloadSetting{}, p.fail("expected a setting name")
	}
	p.pos++
	setting := chschema.WorkloadSetting{Name: token.text}
	if !p.punct("=") {
		return setting, p.fail("expected = after setting " + setting.Name)
	}
	negative := p.punct("-")
	value := p.current()
	switch {
	case value.kind == tokenNumber:
		setting.Value = value.text
		if negative {
			setting.Value = "-" + value.text
		}
	case value.kind == tokenString && !negative:
		setting.Value = value.text
	default:
		return setting, p.fail("expected a number or a string as the value of setting " + setting.Name)
	}
	p.pos++
	if p.keyword("FOR") {
		resource, err := p.name()
		if err != nil {
			return setting, err
		}
		setting.Resource = resource
	}
	return setting, nil
}

// Create writes the statement that creates entity under name. Names are
// quoted only where the server would not read them bare, and every value is
// written as the model holds it.
func Create(name string, entity chschema.WorkloadEntity) string {
	return definition("CREATE ", name, entity)
}

// Replace writes the CREATE OR REPLACE that changes the existing entity name
// in place, spelled as [Create] spells it.
func Replace(name string, entity chschema.WorkloadEntity) string {
	return definition("CREATE OR REPLACE ", name, entity)
}

func definition(verb, name string, entity chschema.WorkloadEntity) string {
	var b strings.Builder
	b.WriteString(verb)
	b.WriteString(entity.Noun())
	b.WriteString(" ")
	b.WriteString(Quote(name))
	switch {
	case entity.Resource != nil:
		clauses := make([]string, len(entity.Resource.Clauses))
		for i, clause := range entity.Resource.Clauses {
			clauses[i] = strings.ToUpper(string(clause.Access)) + " ANY DISK"
			if clause.Disk != "" {
				clauses[i] = strings.ToUpper(string(clause.Access)) + " DISK " + Quote(clause.Disk)
			}
		}
		b.WriteString(" (" + strings.Join(clauses, ", ") + ")")
	case entity.Workload != nil:
		if entity.Workload.Parent != "" {
			b.WriteString(" IN " + Quote(entity.Workload.Parent))
		}
		if len(entity.Workload.Settings) > 0 {
			settings := make([]string, len(entity.Workload.Settings))
			for i, setting := range entity.Workload.Settings {
				settings[i] = setting.Name + " = " + setting.Value
				if setting.Resource != "" {
					settings[i] += " FOR " + Quote(setting.Resource)
				}
			}
			b.WriteString(" SETTINGS " + strings.Join(settings, ", "))
		}
	}
	return b.String()
}

// Drop writes the statement that drops the entity name of the given form,
// RESOURCE or WORKLOAD. It fails on the server if the entity is gone or if
// another entity still refers to it.
func Drop(noun, name string) string {
	return "DROP " + noun + " " + Quote(name)
}

// Quote writes a name bare where it is a plain identifier, and in backticks
// otherwise, as the server writes create_query.
func Quote(name string) string {
	if isPlain(name) {
		return name
	}
	return sqlident.Quote(platform.ClickHouse, name)
}

// reserved are the words [Quote] writes in backticks. The server reads each
// of them bare as a name too, measured on 26.11.9, but quoted it cannot be
// taken for the clause the word starts.
var reserved = map[string]bool{
	"CREATE": true, "RESOURCE": true, "WORKLOAD": true, "IN": true, "SETTINGS": true, "FOR": true,
	"ON": true, "IF": true, "OR": true, "READ": true, "WRITE": true, "DISK": true, "ANY": true,
}

func isPlain(name string) bool {
	if name == "" || reserved[strings.ToUpper(name)] {
		return false
	}
	for i, r := range name {
		letter := r == '_' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z'
		if !letter && (i == 0 || r < '0' || r > '9') {
			return false
		}
	}
	return true
}

type tokenKind int

const (
	tokenWord tokenKind = iota
	tokenQuoted
	tokenNumber
	tokenString
	tokenPunct
	tokenInvalid
)

type token struct {
	kind tokenKind
	text string
	// start is where a number begins in the text, which [tokenize] reads
	// the number's text from.
	start int
}

type parser struct {
	tokens []token
	pos    int
	err    error
}

func (p *parser) current() token {
	if p.pos >= len(p.tokens) {
		return token{kind: tokenPunct}
	}
	return p.tokens[p.pos]
}

func (p *parser) done() bool { return p.pos >= len(p.tokens) }

func (p *parser) peekKeyword(word string) bool {
	return p.peekKeywordAt(0, word)
}

// peekKeywordAt reports whether the token offset places after the current one
// is word.
func (p *parser) peekKeywordAt(offset int, word string) bool {
	i := p.pos + offset
	return i < len(p.tokens) && p.tokens[i].kind == tokenWord && strings.EqualFold(p.tokens[i].text, word)
}

func (p *parser) keyword(word string) bool {
	if !p.peekKeyword(word) {
		return false
	}
	p.pos++
	return true
}

func (p *parser) punct(text string) bool {
	token := p.current()
	if token.kind != tokenPunct || token.text != text || p.done() {
		return false
	}
	p.pos++
	return true
}

// name reads a name: a word, which may be a keyword, since the server reads
// one as a name wherever a name stands, or a quoted name.
func (p *parser) name() (string, error) {
	token := p.current()
	if p.done() || token.kind != tokenQuoted && token.kind != tokenWord {
		return "", p.fail("expected a name")
	}
	p.pos++
	return token.text, nil
}

func (p *parser) fail(message string) error {
	at := "the end of the statement"
	if !p.done() {
		at = fmt.Sprintf("%q", p.current().text)
	}
	return fmt.Errorf("syntax error in workload entity statement: %s, found %s", message, at)
}

// options are the lexical rules of ClickHouse, which the migrator splits a
// migration by and the server reads a statement by: nested block comments,
// line comments that end at a line feed, typographic quotes, and the escapes
// of a quoted name.
var options = dialectlexer.Options(platform.ClickHouse)

// tokenize reads text with the shared ClickHouse lexer into words, quoted
// names, numbers, strings and punctuation, skipping white space and comments.
// A quoted name is returned as the name it stands for, its quotes removed and
// its escapes decoded; a string keeps its quotes, since the model holds the
// literal. A token the grammar has no use for, a quote or block comment that
// never ends, and an escape the server refuses end the tokens with
// tokenInvalid holding the rest of the text, so a reader refuses what it
// cannot read rather than reading it differently from the server.
func tokenize(text string) []token {
	scanner := lexer.NewLexerWithOptions(text, options)
	var tokens []token
	for read := scanner.NextToken(); read.Type != lexer.TokenEOF; read = scanner.NextToken() {
		if read.Type == lexer.TokenWhitespace || read.Type == lexer.TokenComment && !openBlockComment(read.Value) {
			continue
		}
		tok := classify(text, read)
		if tok.kind == tokenNumber {
			// The lexer reads 1.5e-3 as several tokens; the number is the
			// run of them with no space between, and a token that runs past
			// it is one the grammar cannot read.
			end := numberEnd(text, read.Start)
			for read.End < end {
				read = scanner.NextToken()
			}
			tok.text = text[tok.start:end]
			if read.End != end {
				tok.kind = tokenInvalid
			}
		}
		if tok.kind == tokenInvalid {
			return append(tokens, token{kind: tokenInvalid, text: text[read.Start:]})
		}
		tokens = append(tokens, tok)
	}
	return tokens
}

// classify is the grammar's token for one token of the shared lexer read
// from text.
func classify(text string, read lexer.Token) token {
	value := read.Value
	invalid := token{kind: tokenInvalid, text: value}
	switch read.Type {
	case lexer.TokenSemicolon:
		return token{kind: tokenPunct, text: ";"}
	case lexer.TokenString:
		if _, ok := lexer.StringValue(value, options); !ok {
			return invalid
		}
		if strings.HasPrefix(value, `"`) {
			name, _ := lexer.StringValue(value, options)
			return token{kind: tokenQuoted, text: name}
		}
		return token{kind: tokenString, text: value}
	case lexer.TokenIdentifier:
		return identifier(read)
	case lexer.TokenOperator:
		if value == "." && read.End < len(text) && isDigit(text[read.End]) {
			return token{kind: tokenNumber, start: read.Start}
		}
		if len(value) == 1 && strings.IndexByte("(),=-+", value[0]) >= 0 {
			return token{kind: tokenPunct, text: value}
		}
	}
	return invalid
}

// openBlockComment reports a block comment that never ends, which reads the
// rest of the text as comment text.
func openBlockComment(comment string) bool {
	return strings.HasPrefix(comment, "/*") && !lexer.BlockCommentClosed(comment, options)
}

// identifier is the grammar's token for an identifier of the shared lexer: a
// number, a bare word, or a name in backticks or typographic double quotes.
func identifier(read lexer.Token) token {
	value := read.Value
	switch {
	case strings.HasPrefix(value, "\u201c"):
		name, closed := strings.CutSuffix(strings.TrimPrefix(value, "\u201c"), "\u201d")
		if !closed {
			return token{kind: tokenInvalid, text: value}
		}
		return token{kind: tokenQuoted, text: name}
	case strings.HasPrefix(value, "`"):
		name, ok := backtickedName(value)
		if !ok {
			return token{kind: tokenInvalid, text: value}
		}
		return token{kind: tokenQuoted, text: name}
	case isDigit(value[0]):
		return token{kind: tokenNumber, start: read.Start}
	default:
		return token{kind: tokenWord, text: value}
	}
}

// backtickedName is the name a backticked identifier stands for: a doubled
// backtick stands for one, and a backslash escape reads as in a string
// ([lexer.ControlAndHexEscape]), so `\x70` is the name p. It reports false
// for a name whose closing backtick is missing and for an escape the server
// refuses.
func backtickedName(value string) (string, bool) {
	inner, closed := strings.CutSuffix(strings.TrimPrefix(value, "`"), "`")
	if !closed || len(value) < 2 {
		return "", false
	}
	var name strings.Builder
	for i := 0; i < len(inner); i++ {
		switch {
		case inner[i] == '\\' && i+1 < len(inner):
			decoded, size, ok := lexer.ControlAndHexEscape(inner[i+1:])
			if !ok {
				return "", false
			}
			name.WriteString(decoded)
			i += size
		case inner[i] == '`' && i+1 < len(inner) && inner[i+1] == '`':
			name.WriteByte('`')
			i++
		case inner[i] == '`' || inner[i] == '\\':
			return "", false
		default:
			name.WriteByte(inner[i])
		}
	}
	return name.String(), true
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }

// numberEnd returns the index after the number at start, an exponent's sign
// included.
func numberEnd(text string, start int) int {
	i := start
	for i < len(text) && (isWordByte(text[i]) || text[i] == '.' ||
		(text[i] == '+' || text[i] == '-') && (text[i-1] == 'e' || text[i-1] == 'E')) {
		i++
	}
	return i
}

func isWordByte(c byte) bool {
	return c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
}
