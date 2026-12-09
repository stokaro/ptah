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
	"unicode/utf8"

	"ptah.run/core/platform"
	"ptah.run/dialect/clickhouse/chschema"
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
// optional trailing semicolon. Keywords take any letter case; a name is a
// plain identifier or one in backticks or double quotes. A form the model
// does not hold is refused with an error wrapping [ErrUnsupportedForm];
// anything else that is not one of the two statements is refused as a syntax
// error.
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

// ReadChange reads one statement of a migration that creates, replaces or
// drops a workload entity, in the forms the server accepts there:
//
//	CREATE [OR REPLACE] RESOURCE|WORKLOAD [IF NOT EXISTS] name [ON CLUSTER c] ...
//	DROP RESOURCE|WORKLOAD [IF EXISTS] name [ON CLUSTER c]
//
// Unlike [Parse], it reads the resource's definition only as far as its name,
// since a resource names no other entity. ok is false for every other
// statement and for one it cannot read, such as a workload whose settings are
// not in the grammar [Parse] reads.
func ReadChange(text string) (Change, bool) {
	p := &parser{tokens: tokenize(text)}
	if slices.ContainsFunc(p.tokens, func(t token) bool { return t.kind == tokenInvalid }) {
		return Change{}, false
	}
	var change Change
	switch {
	case p.keyword("DROP"):
		change.Drop = true
	case p.keyword("CREATE"):
		if p.keyword("OR") && !p.keyword("REPLACE") {
			return Change{}, false
		}
	default:
		return Change{}, false
	}
	switch {
	case p.keyword("RESOURCE"):
		change.Noun = "RESOURCE"
	case p.keyword("WORKLOAD"):
		change.Noun = "WORKLOAD"
	default:
		return Change{}, false
	}
	if p.keyword("IF") {
		if !change.Drop && !p.keyword("NOT") || !p.keyword("EXISTS") {
			return Change{}, false
		}
		change.IfNotExists = !change.Drop
	}
	name, err := p.name()
	if err != nil {
		return Change{}, false
	}
	change.Name = name
	if p.keyword("ON") {
		if !p.keyword("CLUSTER") {
			return Change{}, false
		}
		if _, err := p.name(); err != nil {
			return Change{}, false
		}
	}
	if change.Drop || change.Noun == "RESOURCE" {
		return change, true
	}
	workload, err := p.workloadBody()
	p.punct(";")
	if err != nil || !p.done() {
		return Change{}, false
	}
	change.References = chschema.WorkloadEntity{Workload: workload}.References()
	return change, true
}

func (p *parser) header() (string, error) {
	if p.keyword("IF") {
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

// reserved are the words that end a clause, which a bare name may not be.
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
	token := p.current()
	return token.kind == tokenWord && strings.EqualFold(token.text, word)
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

func (p *parser) name() (string, error) {
	token := p.current()
	switch {
	case token.kind == tokenQuoted:
		p.pos++
		return token.text, nil
	case token.kind == tokenWord && !reserved[strings.ToUpper(token.text)]:
		p.pos++
		return token.text, nil
	default:
		return "", p.fail("expected a name")
	}
}

func (p *parser) fail(message string) error {
	at := "the end of the statement"
	if !p.done() {
		at = fmt.Sprintf("%q", p.current().text)
	}
	return fmt.Errorf("syntax error in workload entity statement: %s, found %s", message, at)
}

// tokenize splits text into words, quoted names, numbers, strings and
// punctuation, skipping white space and comments. A quoted name is returned
// without its quotes; a string keeps them, since the model holds the literal.
func tokenize(text string) []token {
	var tokens []token
	for i := 0; i < len(text); {
		next, skipped := skipIgnored(text, i)
		if next < 0 {
			return append(tokens, token{kind: tokenInvalid, text: text[i:]})
		}
		if skipped {
			i = next
			continue
		}
		tok, next := scanToken(text, i)
		tokens = append(tokens, tok)
		if tok.kind == tokenInvalid {
			return tokens
		}
		i = next
	}
	return tokens
}

// skipIgnored steps over white space or a comment at i. It returns the index
// after it and true, i and false where none starts, and -1 for a comment
// that never ends.
func skipIgnored(text string, i int) (int, bool) {
	c := text[i]
	switch {
	case c == ' ' || c == '\t' || c == '\n' || c == '\r':
		return i + 1, true
	case strings.HasPrefix(text[i:], "--"):
		end := strings.IndexByte(text[i:], '\n')
		if end < 0 {
			return len(text), true
		}
		return i + end, true
	case strings.HasPrefix(text[i:], "/*"):
		end := strings.Index(text[i+2:], "*/")
		if end < 0 {
			return -1, false
		}
		return i + end + 4, true
	default:
		return i, false
	}
}

// scanToken reads the token at i and returns it with the index after it. A
// token that cannot be read is tokenInvalid and holds the rest of the text.
func scanToken(text string, i int) (token, int) {
	c := text[i]
	invalid := token{kind: tokenInvalid, text: text[i:]}
	switch {
	case c == '`' || c == '"':
		value, next, ok := quoted(text, i, c)
		if !ok {
			return invalid, len(text)
		}
		return token{kind: tokenQuoted, text: value}, next
	case c == '\'':
		next, ok := stringEnd(text, i)
		if !ok {
			return invalid, len(text)
		}
		return token{kind: tokenString, text: text[i:next]}, next
	case isDigit(c) || c == '.' && i+1 < len(text) && isDigit(text[i+1]):
		end := numberEnd(text, i)
		return token{kind: tokenNumber, text: text[i:end]}, end
	case isWordByte(c) || c >= utf8.RuneSelf:
		end := wordEnd(text, i)
		return token{kind: tokenWord, text: text[i:end]}, end
	case strings.IndexByte("(),=;-", c) >= 0:
		return token{kind: tokenPunct, text: string(c)}, i + 1
	default:
		return invalid, len(text)
	}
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

// wordEnd returns the index after the word at start.
func wordEnd(text string, start int) int {
	i := start
	for i < len(text) && (isWordByte(text[i]) || text[i] >= utf8.RuneSelf) {
		i++
	}
	return i
}

func isWordByte(c byte) bool {
	return c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
}

// quoted reads a name in quote, where a doubled quote or a backslash stands
// for the character after it.
func quoted(text string, start int, quote byte) (string, int, bool) {
	var b strings.Builder
	for i := start + 1; i < len(text); i++ {
		switch {
		case text[i] == '\\' && i+1 < len(text):
			i++
			b.WriteByte(text[i])
		case text[i] == quote && i+1 < len(text) && text[i+1] == quote:
			i++
			b.WriteByte(quote)
		case text[i] == quote:
			return b.String(), i + 1, true
		default:
			b.WriteByte(text[i])
		}
	}
	return "", 0, false
}

// stringEnd returns the index after the single-quoted literal at start.
func stringEnd(text string, start int) (int, bool) {
	for i := start + 1; i < len(text); i++ {
		switch {
		case text[i] == '\\':
			i++
		case text[i] == '\'' && i+1 < len(text) && text[i+1] == '\'':
			i++
		case text[i] == '\'':
			return i + 1, true
		}
	}
	return 0, false
}
