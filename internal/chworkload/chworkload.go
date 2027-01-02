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
	"strings"

	"ptah.run/core/platform"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/chddl"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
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
	p := &parser{chddl.Read("workload entity", text)}
	if err := p.Invalid(); err != nil {
		return Statement{}, err
	}
	if !p.Keyword("CREATE") {
		return Statement{}, p.Fail("expected CREATE")
	}
	if p.Keyword("OR") {
		return Statement{}, fmt.Errorf("%w: CREATE OR REPLACE is a migration operation; a declaration states the entity with CREATE", ErrUnsupportedForm)
	}
	var statement Statement
	var err error
	switch {
	case p.Keyword("RESOURCE"):
		statement, err = p.resource()
	case p.Keyword("WORKLOAD"):
		statement, err = p.workload()
	default:
		return Statement{}, p.Fail("expected RESOURCE or WORKLOAD")
	}
	if err != nil {
		return Statement{}, err
	}
	p.Punct(";")
	if !p.Done() {
		return Statement{}, p.Fail("unexpected text after the statement")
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
	p := &parser{chddl.Read("workload entity", text)}
	var change Change
	orReplace := false
	switch {
	case p.Keyword("DROP"):
		change.Drop = true
	case p.PeekKeyword("CREATE") && p.PeekKeywordAt(1, "OR") && p.PeekKeywordAt(2, "REPLACE"):
		p.Skip(3)
		orReplace = true
	case p.Keyword("CREATE"):
	default:
		return Change{}, false, nil
	}
	switch {
	case p.Keyword("RESOURCE"):
		change.Noun = "RESOURCE"
	case p.Keyword("WORKLOAD"):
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
	scanner := lexer.NewLexerWithOptions(text, dialectlexer.Options(platform.ClickHouse))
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
	if err := p.Invalid(); err != nil {
		return err
	}
	p.conditional(change, orReplace)
	name, err := p.Name()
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
	p.Punct(";")
	if !p.Done() {
		return p.Fail("unexpected text after the statement")
	}
	return nil
}

// conditional steps over IF EXISTS on a drop, and IF NOT EXISTS on a
// creation that replaces nothing, which it records. Elsewhere IF is a name.
func (p *parser) conditional(change *Change, orReplace bool) {
	switch {
	case change.Drop && p.PeekKeyword("IF") && p.PeekKeywordAt(1, "EXISTS"):
		p.Skip(2)
	case !change.Drop && !orReplace && p.PeekKeyword("IF") && p.PeekKeywordAt(1, "NOT") && p.PeekKeywordAt(2, "EXISTS"):
		p.Skip(3)
		change.IfNotExists = true
	}
}

// onCluster steps over an ON CLUSTER clause, whose cluster is a name or a
// string literal.
func (p *parser) onCluster() error {
	if !p.Keyword("ON") {
		return nil
	}
	if !p.Keyword("CLUSTER") {
		return p.Fail("expected CLUSTER after ON")
	}
	if cluster := p.Current(); p.Done() || cluster.Kind != chddl.String && cluster.Kind != chddl.Quoted && cluster.Kind != chddl.Word {
		return p.Fail("expected a cluster name or a string literal")
	}
	p.Skip(1)
	return nil
}

// balancedParentheses steps over a parenthesized group and every group nested
// in it.
func (p *parser) balancedParentheses() error {
	if !p.Punct("(") {
		return p.Fail("expected ( after the resource name")
	}
	for depth := 1; depth > 0; {
		switch {
		case p.Done():
			return p.Fail("expected ) to close the resource definition")
		case p.Punct("("):
			depth++
		case p.Punct(")"):
			depth--
		default:
			p.Skip(1)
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
	if p.Keyword("IN") {
		if workload.Parent, err = p.Name(); err != nil {
			return nil, err
		}
	}
	if !p.Keyword("SETTINGS") {
		return chschema.WorkloadEntity{Workload: &workload}.References(), nil
	}
	for {
		if setting := p.Current(); setting.Kind != chddl.Word && setting.Kind != chddl.Quoted || p.Done() {
			return nil, p.Fail("expected a setting name")
		}
		p.Skip(1)
		if !p.Punct("=") {
			return nil, p.Fail("expected = after a setting name")
		}
		if !p.Punct("+") {
			p.Punct("-")
		}
		value := p.Current()
		if p.Done() || value.Kind != chddl.Number && value.Kind != chddl.String && (value.Kind != chddl.Word || !literalWords[strings.ToUpper(value.Text)]) {
			return nil, p.Fail("expected a literal as a setting value")
		}
		p.Skip(1)
		setting := chschema.WorkloadSetting{}
		if p.Keyword("FOR") {
			if setting.Resource, err = p.Name(); err != nil {
				return nil, err
			}
		}
		workload.Settings = append(workload.Settings, setting)
		if !p.Punct(",") {
			return chschema.WorkloadEntity{Workload: &workload}.References(), nil
		}
	}
}

func (p *parser) header() (string, error) {
	if p.PeekKeyword("IF") && p.PeekKeywordAt(1, "NOT") && p.PeekKeywordAt(2, "EXISTS") {
		return "", fmt.Errorf("%w: IF NOT EXISTS leaves an existing entity as it is, so a declaration cannot state it", ErrUnsupportedForm)
	}
	name, err := p.Name()
	if err != nil {
		return "", err
	}
	if p.Keyword("ON") {
		return "", fmt.Errorf("%w: ON CLUSTER is not supported; Ptah manages the workload entities of the server it connects to", ErrUnsupportedForm)
	}
	return name, nil
}

func (p *parser) resource() (Statement, error) {
	name, err := p.header()
	if err != nil {
		return Statement{}, err
	}
	if !p.Punct("(") {
		return Statement{}, p.Fail("expected ( after the resource name")
	}
	resource := &chschema.Resource{}
	for {
		clause, err := p.resourceClause()
		if err != nil {
			return Statement{}, err
		}
		resource.Clauses = append(resource.Clauses, clause)
		if p.Punct(")") {
			break
		}
		if !p.Punct(",") {
			return Statement{}, p.Fail("expected , or ) in the resource definition")
		}
	}
	return Statement{Name: name, Entity: chschema.WorkloadEntity{Resource: resource}}, nil
}

func (p *parser) resourceClause() (chschema.ResourceClause, error) {
	var clause chschema.ResourceClause
	switch {
	case p.Keyword("READ"):
		clause.Access = chschema.DiskRead
	case p.Keyword("WRITE"):
		clause.Access = chschema.DiskWrite
	case p.PeekKeyword("MASTER"), p.PeekKeyword("WORKER"):
		return clause, fmt.Errorf("%w: a CPU resource (MASTER THREAD, WORKER THREAD) schedules threads, not disk I/O, and Ptah models disk resources only", ErrUnsupportedForm)
	case p.PeekKeyword("QUERY"):
		return clause, fmt.Errorf("%w: a query slot resource (QUERY) is not modeled; Ptah models disk resources only", ErrUnsupportedForm)
	case p.PeekKeyword("MEMORY"):
		return clause, fmt.Errorf("%w: a memory resource (MEMORY RESERVATION) is not modeled; Ptah models disk resources only", ErrUnsupportedForm)
	default:
		return clause, p.Fail("expected READ or WRITE in the resource definition")
	}
	if p.Keyword("ANY") {
		if !p.Keyword("DISK") {
			return clause, p.Fail("expected DISK after ANY")
		}
		return clause, nil
	}
	if !p.Keyword("DISK") {
		return clause, p.Fail("expected DISK or ANY DISK")
	}
	disk, err := p.Name()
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
	if p.Keyword("IN") {
		if workload.Parent, err = p.Name(); err != nil {
			return nil, err
		}
	}
	if p.Keyword("SETTINGS") {
		for {
			setting, err := p.setting()
			if err != nil {
				return nil, err
			}
			workload.Settings = append(workload.Settings, setting)
			if !p.Punct(",") {
				break
			}
		}
	}
	return workload, nil
}

func (p *parser) setting() (chschema.WorkloadSetting, error) {
	token := p.Current()
	if token.Kind != chddl.Word {
		return chschema.WorkloadSetting{}, p.Fail("expected a setting name")
	}
	p.Skip(1)
	setting := chschema.WorkloadSetting{Name: token.Text}
	if !p.Punct("=") {
		return setting, p.Fail("expected = after setting " + setting.Name)
	}
	negative := p.Punct("-")
	value := p.Current()
	switch {
	case value.Kind == chddl.Number:
		setting.Value = value.Text
		if negative {
			setting.Value = "-" + value.Text
		}
	case value.Kind == chddl.String && !negative:
		setting.Value = value.Text
	default:
		return setting, p.Fail("expected a number or a string as the value of setting " + setting.Name)
	}
	p.Skip(1)
	if p.Keyword("FOR") {
		resource, err := p.Name()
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
func Quote(name string) string { return chddl.Quote(name, reserved) }

// reserved are the words [Quote] writes in backticks. The server reads each
// of them bare as a name too, measured on 26.11.9, but quoted it cannot be
// taken for the clause the word starts.
var reserved = map[string]bool{
	"CREATE": true, "RESOURCE": true, "WORKLOAD": true, "IN": true, "SETTINGS": true, "FOR": true,
	"ON": true, "IF": true, "OR": true, "READ": true, "WRITE": true, "DISK": true, "ANY": true,
}

// parser reads the grammar of this package from the tokens of a statement.
type parser struct{ *chddl.Reader }
