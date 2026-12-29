// Package sqllint provides a parser-backed linter for standalone SQL files.
package sqllint

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/lintext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/routineext"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/sqlext"
	"ptah.run/core/sqlutil"
	"ptah.run/dialect/clickhouse/chresolve"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/lintnames"
	"ptah.run/internal/parser"
	routinesyntax "ptah.run/internal/routineext"
	"ptah.run/internal/servertarget"
	"ptah.run/internal/sourcepos"
	"ptah.run/migration/risk"
)

const (
	RuleParseError             = "correctness/syntax-error"
	RuleUnsupportedStatement   = "coverage/unsupported-statement"
	RuleTableWithoutPrimaryKey = "design/no-primary-key"
	RuleUnsupportedCapability  = "capability/missing"
	// RuleDynamicSQL marks a routine body that builds SQL at run time, which is
	// where static analysis of that routine stops.
	RuleDynamicSQL = "coverage/dynamic-sql"
	// RuleStatementsNotAnalyzed names the statement kinds a file carried that
	// no rule examined.
	//
	// It is not [RuleUnsupportedStatement], and the difference is the whole
	// reason it exists. coverage/unsupported-statement says the PARSER does not model a statement, at
	// error severity; the kinds this reports are modeled exactly as intended --
	// `CREATE POLICY` has a test asserting it lints clean -- and simply have no
	// rule looking at them. Reporting them as unsupported would make coverage/unsupported-statement's
	// own message untrue.
	RuleStatementsNotAnalyzed = "coverage/unanalyzed-statements"
)

// Severity is the level a finding carries, on the one scale every Ptah
// producer expresses findings on.
//
// An alias rather than a second declaration: the three values here were already
// spelled exactly as [risk] spells them, so a reader of `ptah sql lint --format
// json` saw the shared vocabulary while the code did not (stokaro/ptah#2395).
// `ptah sql lint` reports on three of the five; the config file is what rejects
// the other two, at load time.
type Severity = risk.Severity

const (
	SeverityInfo    = risk.Info
	SeverityWarning = risk.Warning
	SeverityError   = risk.Error
)

type Source struct {
	Name  string
	SQL   string
	lines *sourcepos.Lines
}

func (s Source) locate(offset int) (line, column int) {
	if s.lines == nil {
		return sourcepos.Locate(s.SQL, offset)
	}
	return s.lines.Locate(offset)
}

type Options struct {
	Dialect       string
	Version       string
	Capabilities  capability.Capabilities
	Rules         []Rule
	DisabledRules []string
	// Severities overrides a rule's default severity, keyed by rule name.
	//
	// It is a plain map rather than the policy type so that this package stays
	// out of migration/lint: the command reads the file and passes the answer.
	// An entry for a rule the linter does not report is an error, because a
	// severity nobody applies is a policy the operator believes is in force.
	Severities map[string]Severity

	// Schema is the schema state the analyzed SQL is read against, or nil when
	// the caller has none.
	//
	// Everything above is about the statement in front of the linter. This is
	// the one input that is not: a CREATE INDEX names a table and columns that
	// exist somewhere else, and without the schema the linter can only say the
	// statement parses. A rule that reads it declares so through
	// [Rule.NeedsSchema], because the failure mode of a missing schema is
	// silence -- the rule runs, resolves nothing, reports less, and the run
	// exits 0 (stokaro/ptah#1270, criterion 7).
	Schema *schemamodel.Database

	// SQL are the owners whose syntax a file may carry beside the shared
	// grammar, usually the engine runtime's, so a SQLite file's CREATE VIRTUAL
	// TABLE is read as the SQLite owner reads it. A set nobody selected is
	// refused with sqlext.ErrUnselected; sqlext.None reads the shared grammar
	// alone.
	SQL sqlext.Set

	// Bodies reads the routine bodies the file defines, in their engine's
	// language: the engine runtime answers it. A file whose routines need
	// reading is refused without one, because [RuleDynamicSQL] would
	// otherwise report nothing, and a routine that composes SQL would read as
	// one that does not.
	Bodies Bodies

	// Owner splits and judges every source in place of this package's own
	// reading, when an executable provider serves the dialect: the provider
	// owns its engine's SQL, as it owns every other service of that engine.
	// The rules then read the statement facts of its split (see
	// [lintext.FactStatementKind]), and SQL and Bodies are not read. A split
	// that does not judge statement kinds is refused.
	Owner lintext.Splitter
}

// Bodies reads routine bodies through the owner of the target's routine body
// reader (ptah.run/core/routineext).
type Bodies interface {
	ReadRoutineBodies(ctx context.Context, request routineext.ReadRequest) (routineext.ReadResult, error)
}

type Finding struct {
	// Rule is the rule's name, `category/name`, such as
	// `design/no-primary-key`: its identity and the spelling a --disable
	// selector uses.
	Rule         string   `json:"rule"`
	Title        string   `json:"title"`
	Severity     Severity `json:"severity"`
	File         string   `json:"file,omitempty"`
	Line         int      `json:"line,omitempty"`
	Column       int      `json:"column,omitempty"`
	Dialect      string   `json:"dialect,omitempty"`
	Message      string   `json:"message"`
	Rationale    string   `json:"rationale,omitempty"`
	SuggestedFix string   `json:"suggested_fix,omitempty"`
}

type Rule interface {
	ID() string
	CheckStatement(ctx Context, stmt ast.Node) []Finding
}

type Context struct {
	Source       Source
	Dialect      string
	Version      string
	Capabilities capability.Capabilities
	// Schema is what names in the statement are resolved against, nil when the
	// run supplied none.
	Schema *schemamodel.Database
	// fileTables are the tables this same file declares, which is where an
	// index usually finds its table without any schema being supplied at all.
	fileTables map[string]map[string]bool
	statement  sourceStatement
	// bodies are the owner's readings of the routine bodies the file
	// defines, by the node that defines each.
	bodies map[ast.Node]routineext.Reading
	// namesJudged are the nodes whose declared names naming/identifier-too-long and naming/identifier-collision
	// judged, which is every node that declares a name on a dialect whose
	// server cuts long names, and none elsewhere.
	namesJudged map[ast.Node]bool
}

func DefaultRules() []Rule {
	return []Rule{
		unsupportedRoutineRule{},
		tablePrimaryKeyRule{},
		createIndexCapabilityRule{},
		dynamicSQLRule{},
		indexColumnRule{},
	}
}

// LintSource lints every statement of one file. The routine bodies the file
// defines are read in one call to opts.Bodies, before any rule runs, and a
// source opts.Owner splits is read from its split alone.
func LintSource(ctx context.Context, source Source, opts Options) ([]Finding, error) {
	if opts.Owner == nil && !opts.SQL.Selected() {
		return nil, sqlext.ErrUnselected
	}
	if err := refuseUnknownSelectors(opts.DisabledRules); err != nil {
		return nil, err
	}
	if err := refuseUnsilenceable(opts.DisabledRules); err != nil {
		return nil, err
	}
	if err := validateSeverities(opts.Severities); err != nil {
		return nil, err
	}
	caps, err := effectiveCapabilities(opts)
	if err != nil {
		return nil, err
	}
	lines := sourcepos.NewLines(source.SQL)
	source.lines = &lines
	if opts.Owner != nil {
		findings, err := lintOwned(ctx, source, opts, caps)
		if err != nil {
			return nil, err
		}
		return finish(findings, opts), nil
	}
	var items []sourceItem
	for _, statement := range splitSourceStatements(source, opts.Dialect) {
		keyword, keywordOffset := firstKeyword(statement.sql, opts.Dialect)
		if keywordOffset < 0 {
			continue
		}
		if parser.SkipsUnread(keyword, opts.Dialect) {
			items = append(items, sourceItem{statement: statement,
				findings: []Finding{unsupportedStatementFinding(source, statement, opts, keyword, keywordOffset)}})
			continue
		}
		items = append(items, parseSourceStatement(source, statement, opts, caps, keyword))
	}
	bodies, err := readRoutineBodies(ctx, items, opts)
	if err != nil {
		return nil, err
	}

	var findings []Finding
	if misread := misreadSourceFinding(source, opts); misread != nil {
		findings = append(findings, *misread)
	}
	var unanalyzedKinds []string
	fileTables := declaredTablesIn(source, opts, caps)
	nameFindings, namesJudged := storedNameFindings(source, items, opts)
	for i, item := range items {
		if item.findings != nil {
			findings = append(findings, item.findings...)
			findings = append(findings, item.bodyFindings(source, bodies, opts)...)
			continue
		}
		statementFindings, unanalyzed := lintParsedStatement(source, item, fileTables, bodies, namesJudged, opts, caps)
		findings = append(findings, statementFindings...)
		if nameFindings != nil {
			findings = append(findings, nameFindings[i]...)
		}
		unanalyzedKinds = appendUnanalyzed(unanalyzedKinds, unanalyzed)
		unanalyzedKinds = appendUnanalyzed(unanalyzedKinds, nodelessStatement(item))
	}
	if len(unanalyzedKinds) > 0 {
		findings = append(findings, statementsNotAnalyzedFinding(source, opts, unanalyzedKinds))
	}
	findings = append(findings, batchFlowFindings(source, opts)...)
	return finish(findings, opts), nil
}

// finish drops the findings of disabled rules and applies the policy's
// severities.
func finish(findings []Finding, opts Options) []Finding {
	return applySeverities(keepEnabled(findings, opts.DisabledRules), opts.Severities)
}

// applySeverities replaces the severity of every finding a policy names.
func applySeverities(findings []Finding, severities map[string]Severity) []Finding {
	if len(severities) == 0 {
		return findings
	}
	for i := range findings {
		if severity, ok := severities[findings[i].Rule]; ok {
			findings[i].Severity = severity
		}
	}
	return findings
}

// validateSeverities refuses a policy this linter could not honor.
//
// Two refusals, and both are about a policy that would read as being in force
// while doing nothing or the wrong thing.
//
// A rule the linter does not report cannot be configured: an operator who wrote
// it believes a rule is set to warning, and silence would leave them believing
// it. That is the same failure `--disable` had before it refused.
//
// The parse-path rules cannot be lowered below error, for the reason they
// cannot be disabled: only error decides the exit code, so a file the parser
// could not read would pass (stokaro/ptah#1270).
func validateSeverities(severities map[string]Severity) error {
	for name, severity := range severities {
		if lintnames.IsCode(name) {
			return lintnames.RefuseCode(name)
		}
		if !slices.Contains(CatalogIDs(), name) {
			return fmt.Errorf(
				"severity set for %s, which `ptah sql lint` does not report; "+
					"it reports %s", name, strings.Join(CatalogIDs(), ", "))
		}
		if slices.Contains(unsilenceableRules, name) && severity != SeverityError {
			return fmt.Errorf(
				"severity for %s set to %s: it reports that the file could not be analyzed, "+
					"and only error decides the exit code, so lowering it lets an unread file pass",
				name, severity)
		}
	}
	return nil
}

// appendUnanalyzed adds kinds not already recorded, keeping first-seen order so
// the finding reads in the order the file does.
func appendUnanalyzed(seen, kinds []string) []string {
	for _, kind := range kinds {
		if !slices.Contains(seen, kind) {
			seen = append(seen, kind)
		}
	}
	return seen
}

// statementsNotAnalyzedFinding is the one line a file gets when it carried
// statements no rule examined.
//
// It is ONE finding rather than one per statement, and that is a decision. A
// migration is mostly statements this linter has no rule for, so per-statement
// findings would outnumber the real ones several times over and bury them --
// the failure mode of a rule meant to make incompleteness visible is being
// ignored.
//
// Info severity, for the same reason [RuleDynamicSQL] is: nothing is wrong with
// the file. What is incomplete is the analysis, and saying so is the point --
// before this, a file of views, policies and ALTER TABLEs linted clean and
// exited 0, which reads as "checked and fine" rather than "not checked"
// (stokaro/ptah#1270).
func statementsNotAnalyzedFinding(source Source, opts Options, kinds []string) Finding {
	return Finding{
		Rule:     RuleStatementsNotAnalyzed,
		Title:    "Statements no rule analyzed",
		Severity: SeverityInfo,
		File:     source.Name,
		Line:     1,
		Column:   1,
		Dialect:  opts.Dialect,
		Message:  fmt.Sprintf("no rule examined %s in this file", strings.Join(kinds, ", ")),
		Rationale: "A statement kind no rule looks at is reported so a clean result " +
			"means the file was analyzed rather than skipped.",
	}
}

// keepEnabled drops the findings a --disable selector covers.
//
// The per-rule check inside [lintParsedStatement] cannot answer for the whole
// command: correctness/syntax-error and coverage/unsupported-statement are produced by the parse path, which runs before
// any rule object exists, so a selector naming either was accepted and silently
// ignored -- `ptah sql lint --disable correctness/syntax-error` still reported correctness/syntax-error and still
// exited 1. Filtering once, where every finding this function returns passes
// through, is what makes the flag mean the same thing for every identifier the
// linter can report.
func keepEnabled(findings []Finding, disabled []string) []Finding {
	if len(disabled) == 0 {
		return findings
	}
	kept := make([]Finding, 0, len(findings))
	for _, finding := range findings {
		if ruleDisabled(finding.Rule, disabled) {
			continue
		}
		kept = append(kept, finding)
	}
	return kept
}

// effectiveCapabilities resolves once per source rather than once per
// statement, and refuses a version string that names no server instead of
// planning with the dialect default under that version's name.
func effectiveCapabilities(opts Options) (capability.Capabilities, error) {
	if opts.Capabilities.Len() != 0 {
		return opts.Capabilities, nil
	}
	target, err := servertarget.Resolve(opts.Dialect, opts.Version)
	if err != nil {
		return capability.Capabilities{}, err
	}
	return target.Capabilities, nil
}

type sourceStatement struct {
	sql    string
	offset int
}

func splitSourceStatements(source Source, dialect string) []sourceStatement {
	statements := sqlutil.SplitSQLStatementsForDialect(source.SQL, dialect)
	out := make([]sourceStatement, 0, len(statements))
	cursor := 0
	for _, statement := range statements {
		offset := cursor
		if idx := strings.Index(source.SQL[cursor:], statement); idx >= 0 {
			offset = cursor + idx
		}
		out = append(out, sourceStatement{sql: statement, offset: offset})
		cursor = min(offset+len(statement), len(source.SQL))
	}
	return out
}

func unsupportedStatementFinding(source Source, statement sourceStatement, opts Options, keyword string, keywordOffset int) Finding {
	line, column := source.locate(statement.offset + keywordOffset)
	return Finding{
		Rule:      RuleUnsupportedStatement,
		Title:     "Unsupported SQL statement",
		Severity:  SeverityError,
		File:      source.Name,
		Line:      line,
		Column:    column,
		Dialect:   opts.Dialect,
		Message:   fmt.Sprintf("ptah sql lint does not lint %s statements yet", keyword),
		Rationale: "Unsupported SQL is reported explicitly so the file cannot be mistaken for a clean lint result.",
	}
}

// sourceItem is one statement of a file: the findings it ends with before any
// rule runs, or the nodes it parsed into, with the word it opens with.
type sourceItem struct {
	statement sourceStatement
	// A rejected declaration can still have a readable body. Keep it
	// separate from nodes so no rule treats the declaration as valid.
	rejected *ast.RoutineNode
	findings []Finding
	nodes    []ast.Node
	keyword  string
}

// parseSourceStatement parses one statement, or reports why it could not.
func parseSourceStatement(source Source, statement sourceStatement, opts Options, caps capability.Capabilities, keyword string) sourceItem {
	stmtList, err := parser.NewParser(statementParserSQL(statement.sql), parserOptions(opts, caps)...).Parse()
	if err != nil {
		item := sourceItem{statement: statement, findings: []Finding{parseErrorFinding(source, statement, opts, err)}}
		if header, ok := errors.AsType[*routinesyntax.HeaderError](err); ok {
			item.rejected = header.Routine
		}
		return item
	}
	return sourceItem{statement: statement, nodes: stmtList.Statements, keyword: keyword}
}

// bodyFindings reports runtime SQL inside an otherwise refused routine.
func (item sourceItem) bodyFindings(source Source, bodies map[ast.Node]routineext.Reading, opts Options) []Finding {
	if item.rejected == nil || ruleDisabled(RuleDynamicSQL, opts.DisabledRules) {
		return nil
	}
	for _, rule := range effectiveRules(opts) {
		if rule.ID() == RuleDynamicSQL {
			return rule.CheckStatement(Context{Source: source, statement: item.statement, Dialect: opts.Dialect, Version: opts.Version, bodies: bodies}, item.rejected)
		}
	}
	return nil
}

// nodelessStatement names a statement the parser read and that gave no rule a node to
// look at, such as a TRUNCATE. A batch separator is no statement.
func nodelessStatement(item sourceItem) []string {
	if len(item.nodes) > 0 || item.keyword == "" || item.keyword == "GO" {
		return nil
	}
	return []string{item.keyword}
}

// readRoutineBodies asks the owner of the run's dialect to read every routine
// body the file defines, in one call, and returns each reading by the node that
// defines the routine. A dialect whose owner reads no bodies returns none.
func readRoutineBodies(ctx context.Context, items []sourceItem, opts Options) (map[ast.Node]routineext.Reading, error) {
	var nodes []ast.Node
	var request routineext.ReadRequest
	for _, item := range items {
		candidates := item.nodes
		if item.rejected != nil {
			candidates = []ast.Node{item.rejected}
		}
		for _, node := range candidates {
			if body, ok := routineBodyOf(node); ok {
				nodes = append(nodes, node)
				request.Bodies = append(request.Bodies, body)
			}
		}
	}
	if len(nodes) == 0 {
		return nil, nil
	}
	if opts.Bodies == nil {
		return nil, errors.New("sql lint reads the routine bodies the file defines and was given no routine body reader")
	}
	request.Target = opts.Dialect
	result, err := opts.Bodies.ReadRoutineBodies(ctx, request)
	if errors.Is(err, ptaherr.ErrUnsupportedDialect) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the routine bodies: %w", err)
	}
	readings := make(map[ast.Node]routineext.Reading, len(nodes))
	for i, node := range nodes {
		readings[node] = result.Bodies[i]
	}
	return readings, nil
}

// routineBodyOf is the body of a routine a node defines, in the language of
// the node's dialect.
//
// A routine of the quoted-body grammar arrives as one of two node kinds, and
// the difference is not about what was parsed. A PROCEDURE becomes a
// RoutineNode carrying its body; a FUNCTION becomes a CreateFunctionNode, and
// `Parser.attachPostgresFunctionBody` fills its RoutineBody. Reading only the
// first node type left every function unexamined while looking like a parser
// limitation. A routine of every other routine grammar is a RoutineNode.
func routineBodyOf(node ast.Node) (routineext.Body, bool) {
	switch node := node.(type) {
	case *ast.RoutineNode:
		return routineext.Body{Kind: string(node.Kind), Language: node.Language, SQL: node.Body.SQL}, true
	case *ast.CreateFunctionNode:
		if node.RoutineBody == nil {
			return routineext.Body{}, false
		}
		return routineext.Body{Kind: node.Kind, Language: node.Language, SQL: node.Body}, true
	}
	return routineext.Body{}, false
}

// lintParsedStatement runs every enabled rule over the nodes one statement
// parsed into.
func lintParsedStatement(
	source Source,
	item sourceItem,
	fileTables map[string]map[string]bool,
	bodies map[ast.Node]routineext.Reading,
	namesJudged map[ast.Node]bool,
	opts Options,
	caps capability.Capabilities,
) ([]Finding, []string) {
	ctx := Context{
		Source:       source,
		statement:    item.statement,
		Dialect:      opts.Dialect,
		Version:      opts.Version,
		Capabilities: caps,
		Schema:       opts.Schema,
		fileTables:   fileTables,
		bodies:       bodies,
		namesJudged:  namesJudged,
	}
	findings := make([]Finding, 0)
	var unanalyzed []string
	for _, stmt := range item.nodes {
		for _, rule := range effectiveRules(opts) {
			if ruleDisabled(rule.ID(), opts.DisabledRules) {
				continue
			}
			findings = append(findings, rule.CheckStatement(ctx, stmt)...)
		}
		if label, ok := unanalyzedStatementLabel(ctx, stmt); ok {
			unanalyzed = append(unanalyzed, label)
		}
	}
	return findings, unanalyzed
}

// unanalyzedStatementLabel names a statement no rule looks at, and reports
// whether there is one.
//
// It asks the classification questions rather than watching for findings, and
// deliberately ignores --disable. A statement's kind is what decides whether
// this linter has anything to say about it; silencing the rule that says so
// must not manufacture a different complaint about the same statement.
func unanalyzedStatementLabel(ctx Context, stmt ast.Node) (string, bool) {
	if _, analyzed := analyzedStatementKinds[reflect.TypeOf(stmt)]; analyzed || ctx.namesJudged[stmt] {
		return "", false
	}
	// A kind the unsupported rule already names is reported by coverage/unsupported-statement, whose
	// message is about the parser rather than about analysis.
	if len((unsupportedRoutineRule{}).CheckStatement(ctx, stmt)) > 0 {
		return "", false
	}
	if _, owned := stmt.(*ast.ExtensionStatement); owned {
		return extensionStatementLabel(ctx.statement.sql, ctx.Dialect), true
	}
	if drop, ok := stmt.(*ast.DropFunctionNode); ok && drop.IsProcedure() {
		return "DROP PROCEDURE", true
	}
	return statementLabel(stmt), true
}

// extensionStatementLabel uses the statement's opening words, since the
// host node names the ownership boundary rather than the SQL statement.
func extensionStatementLabel(source, dialect string) string {
	first, offset := firstKeyword(source, dialect)
	second, _ := firstKeyword(source[max(offset, 0)+len(first):], dialect)
	return strings.TrimSpace(first + " " + second)
}

func parserOptions(opts Options, caps capability.Capabilities) []parser.Option {
	// Every text parsed here is one statement the splitter cut.
	parseOpts := []parser.Option{parser.WithSQL(opts.SQL), parser.WithSingleBatch()}
	if opts.Dialect != "" {
		parseOpts = append(parseOpts, parser.WithDialect(opts.Dialect))
	}
	if caps.Len() != 0 {
		parseOpts = append(parseOpts, parser.WithCapabilities(caps))
	}
	return parseOpts
}

func statementParserSQL(sql string) string {
	if strings.HasSuffix(strings.TrimSpace(sql), ";") {
		return sql
	}
	return sql + ";"
}

func effectiveRules(opts Options) []Rule {
	if opts.Rules != nil {
		return opts.Rules
	}
	return DefaultRules()
}

// unsilenceableRules report that the file could not be analyzed rather than an
// opinion about what it says.
var unsilenceableRules = []string{RuleParseError, RuleUnsupportedStatement}

// refuseUnsilenceable rejects a --disable selector that would hide the fact
// that nothing was analyzed.
//
// The history is why this refuses rather than ignores. A selector naming
// correctness/syntax-error or coverage/unsupported-statement was once accepted and silently dropped -- the finding was
// still reported and the run still exited 1 -- and that was fixed on the
// principle that "a flag that is accepted and does nothing is worse than a flag
// that refuses" (internal/sqllint/disable_test.go). Making it work opened the
// other hole: `ptah sql lint --disable correctness/syntax-error` over a file the parser cannot
// read reports nothing and exits 0, which is the file passing.
//
// #1270 asks for the opposite in those words: "Parse/analysis incompleteness is
// visible to the user." So the third option is the right one -- neither ignored
// nor obeyed, but refused, with the reason.
//
// Categories are checked too: `--disable correctness` covers it by its
// category.
func refuseUnsilenceable(disabled []string) error {
	for _, item := range disabled {
		for _, rule := range unsilenceableRules {
			if !ruleDisabled(rule, []string{item}) {
				continue
			}
			return fmt.Errorf(
				"--disable %s covers %s, which reports that the file could not be analyzed; "+
					"it cannot be disabled, because a run that analyzed nothing must not report clean",
				item, rule)
		}
	}
	return nil
}

// refuseUnknownSelectors rejects a --disable selector that names no rule this
// linter reports, by the validation `migrations lint` applies: a rule name or
// category the linter holds. A word spelled as a rule code is refused as every
// native selector is. Matched against nothing, a selector would read as a rule
// turned off.
func refuseUnknownSelectors(disabled []string) error {
	known := lintnames.NewSet("SQL lint", CatalogIDs())
	for _, item := range disabled {
		if err := known.ValidateSelector(strings.TrimSpace(item)); err != nil {
			return fmt.Errorf("--disable %w", err)
		}
	}
	return nil
}

// ruleDisabled reports whether a selector in disabled selects the rule: its
// name or its category, by [lintnames.Selects].
func ruleDisabled(ruleID string, disabled []string) bool {
	return slices.ContainsFunc(disabled, func(item string) bool {
		return lintnames.Selects(strings.TrimSpace(item), ruleID)
	})
}

// firstKeyword returns the word a statement opens with and where it stands. A
// statement that opens with anything else has no keyword and an offset, and the parser
// answers for it. One that holds only comments has neither, and a negative offset.
//
// The statement is read by the dialect's lexical rules, as the splitter that
// cut it read the file: by the SQL standard's, a PostgreSQL comment that holds
// a comment ends at the first */, and its text reads as the statement's first
// word (stokaro/ptah#5586). A query in leading parentheses is still an
// unread SELECT or WITH statement; the outer parentheses are not a SQL error.
func firstKeyword(statement, dialect string) (keyword string, offset int) {
	l := lexer.NewLexerWithOptions(statement, dialectlexer.Options(dialect))
	opening := -1
	for {
		token := l.NextToken()
		switch token.Type {
		case lexer.TokenEOF:
			return "", -1
		case lexer.TokenWhitespace, lexer.TokenComment:
			continue
		case lexer.TokenIdentifier:
			word := strings.ToUpper(token.Value)
			if opening >= 0 && word != "SELECT" && word != "WITH" {
				return "", opening
			}
			return word, token.Start
		default:
			if token.Type == lexer.TokenOperator && token.Value == "(" {
				if opening < 0 {
					opening = token.Start
				}
				continue
			}
			return "", token.Start
		}
	}
}

// misreadSourceFinding is the parse error of a source that `migrations up`
// refuses because its split holds other statements than its author wrote, and
// nil for any other source. Such a source ends inside a block comment on a
// dialect whose block comments nest, holds a line comment with a carriage
// return no line feed follows on a dialect whose line comments end at a line
// feed ([sqlutil.VerifyCommentsEnd]), or leaves untold where the body of a SQL
// Server routine ends ([sqlutil.VerifyRoutineBodiesEnd]). The split reads the
// statements in the comment as comment text, and the declaration after the
// routine as part of it, so without the finding the source would be reported
// clean.
func misreadSourceFinding(source Source, opts Options) *Finding {
	position, ok := errors.AsType[*sqlutil.PositionError](errors.Join(
		sqlutil.VerifyCommentsEnd(source.SQL, opts.Dialect),
		sqlutil.VerifyRoutineBodiesEnd(source.SQL, opts.Dialect),
	))
	if !ok {
		return nil
	}
	rationale := "The statements in the comment are comment text to the server, so no rule read them."
	if errors.Is(position, sqlutil.ErrAmbiguousRoutineBody) {
		rationale = "The rules read the declaration as part of the routine, as the server does."
	}
	return &Finding{
		Rule:      RuleParseError,
		Title:     "SQL parse error",
		Severity:  SeverityError,
		File:      source.Name,
		Line:      position.Line,
		Column:    position.Column,
		Dialect:   opts.Dialect,
		Message:   position.Error(),
		Rationale: rationale,
	}
}

// parseErrorFinding reports a statement the parser refused. The parser read the
// statement alone, so the offset it states counts from the statement's start, and
// the line and column it names would count from there too. The finding names the
// file's, and its message is the reason without them.
func parseErrorFinding(source Source, statement sourceStatement, opts Options, err error) Finding {
	offset, message := statement.offset, err.Error()
	if at, ok := errors.AsType[*ptaherr.ParseError](err); ok {
		offset, message = offset+at.Offset, at.Err.Error()
	}
	line, column := source.locate(offset)
	finding := Finding{
		Rule:      RuleParseError,
		Title:     "SQL parse error",
		Severity:  SeverityError,
		File:      source.Name,
		Line:      line,
		Column:    column,
		Dialect:   opts.Dialect,
		Message:   message,
		Rationale: "The SQL parser could not build an AST, so no rule can safely treat this statement as clean.",
	}
	if unknown, ok := errors.AsType[*parser.UnknownStatementError](err); ok {
		finding.Message = "no engine Ptah reads has this statement: " + unknown.Head
		return finding
	}
	// A temporary object is refused by a schema read, and a server runs the
	// statement, so it is not a syntax error.
	_, temporary := errors.AsType[*parser.TemporaryObjectError](err)
	if temporary || errors.Is(err, ptaherr.ErrUnsupportedFeature) || strings.Contains(strings.ToLower(err.Error()), "unsupported") {
		finding.Rule = RuleUnsupportedStatement
		finding.Title = "Unsupported SQL statement"
		finding.Message = "the SQL parser does not read this statement, which a server may still accept: " + message
		finding.Rationale = "The parser holds no grammar for this, and past a statement's opening words it cannot " +
			"tell SQL it does not model from a mistake. Nothing checked the statement, so the file is not reported clean."
	}
	return finding
}

type tablePrimaryKeyRule struct{}

func (tablePrimaryKeyRule) ID() string {
	return RuleTableWithoutPrimaryKey
}

func (tablePrimaryKeyRule) CheckStatement(ctx Context, stmt ast.Node) []Finding {
	table, ok := stmt.(*ast.CreateTableNode)
	if !ok {
		return nil
	}
	if table.SelectBody != "" || createTableHasPrimaryKey(table) {
		return nil
	}
	// A table a facet defines has no key list of its own to read: a partition holds
	// a copy of each key of its parent, and this statement cannot say what they are.
	if _, defined := schemaext.DefiningKind(table.Facets); defined {
		return nil
	}
	rationale := "Tables without primary keys are harder to reference, replicate, and migrate safely."
	fix := "Add a column-level PRIMARY KEY or a table-level PRIMARY KEY constraint."
	if described, ok := platform.Lookup(ctx.Dialect); ok && described.Lint.MergeTreeKeys {
		engine := table.Options["ENGINE"]
		if engine != "" && !chresolve.IsMergeTree(engine) || hasSortingKey(table.Options) {
			return nil
		}
		rationale = "A MergeTree table with an empty primary key cannot use its primary index to skip ranges of rows."
		fix = "Choose a nonempty ORDER BY expression. A PRIMARY KEY clause can select a prefix of that sorting key."
	}
	line, column := ctx.LineColumn(table.Name)
	return []Finding{{
		Rule:         RuleTableWithoutPrimaryKey,
		Title:        "Table has no primary key",
		Severity:     SeverityWarning,
		File:         ctx.Source.Name,
		Line:         line,
		Column:       column,
		Dialect:      ctx.Dialect,
		Message:      fmt.Sprintf("table %q has no primary key", table.Name),
		Rationale:    rationale,
		SuggestedFix: fix,
	}}
}

// MergeTree inherits its primary key from ORDER BY only when the
// statement omits PRIMARY KEY. An explicit empty key remains empty.
func hasSortingKey(options map[string]string) bool {
	key, explicit := options["PRIMARY_KEY"]
	if !explicit {
		key = options["ORDER_BY"]
	}
	compact := strings.Join(strings.Fields(key), "")
	return compact != "" && compact != "()" && !strings.EqualFold(compact, "tuple()")
}

func createTableHasPrimaryKey(table *ast.CreateTableNode) bool {
	for _, column := range table.Columns {
		if column.Primary {
			return true
		}
	}
	for _, constraint := range table.Constraints {
		if constraint.Type == ast.PrimaryKeyConstraint {
			return true
		}
	}
	return false
}

type unsupportedRoutineRule struct{}

func (unsupportedRoutineRule) ID() string {
	return RuleUnsupportedStatement
}

func (unsupportedRoutineRule) CheckStatement(ctx Context, stmt ast.Node) []Finding {
	switch node := stmt.(type) {
	case *ast.RawSQLNode:
		keyword, keywordOffset := firstKeyword(node.SQL, ctx.Dialect)
		if keyword == "" {
			keyword = "raw SQL"
		}
		return []Finding{ctx.unsupportedModeledSQLFinding(keyword, keywordOffset)}
	case *ast.RoutineNode:
		return []Finding{ctx.unsupportedModeledSQLFinding("CREATE "+strings.ToUpper(string(node.Kind)), 0)}
	case *ast.OpaqueRoutineNode:
		return []Finding{ctx.unsupportedModeledSQLFinding("CREATE "+strings.ToUpper(string(node.Kind)), 0)}
	case *ast.DoBlockNode:
		return []Finding{ctx.unsupportedModeledSQLFinding("DO", 0)}
	case *ast.CreateFunctionNode:
		return []Finding{ctx.unsupportedModeledSQLFinding("CREATE FUNCTION", 0)}
	case *ast.CreateTriggerNode:
		return []Finding{ctx.unsupportedModeledSQLFinding("CREATE TRIGGER", 0)}
	default:
		return nil
	}
}

// analyzedStatementKinds are the statement kinds a rule in this package
// examines on every dialect. Beside the nodes whose names naming/identifier-too-long and naming/identifier-collision
// judged, which depend on the dialect (Context.namesJudged), it is the only way
// a statement reaches the end of a lint run without being reported, and the
// direction is the whole point: a node kind added to core/ast joins the
// reported set by default rather than the silent one.
//
// It was the other way around, behind a `default: return nil`, and the cost was
// measured rather than argued. On postgres, `ptah sql lint` answered
// CREATE VIEW, CREATE MATERIALIZED VIEW, CREATE POLICY, CREATE SEQUENCE,
// CREATE TYPE, ALTER TABLE and DROP TABLE with no findings and exit 0 -- seven
// statement kinds reported as a clean file when no rule had looked at them.
// #1270 asks for the opposite in those words: "No supported code object is
// silently skipped and reported as clean when analysis was incomplete."
var analyzedStatementKinds = map[reflect.Type]struct{}{
	// tablePrimaryKeyRule.
	reflect.TypeFor[*ast.CreateTableNode](): {},
	// createIndexCapabilityRule.
	reflect.TypeFor[*ast.IndexNode](): {},
}

// statementLabel names a statement kind the way SQL spells it, from the node
// type core/ast gives it.
//
// It is derived rather than mapped because a hand-written map is the thing it
// would exist to guard: a node kind added without a map entry would report an
// empty label, which reads as a finding about nothing. Consecutive capitals
// stay together, so AlterTableEnableRLSNode is ALTER TABLE ENABLE RLS and not
// ALTER TABLE ENABLE R L S.
// statementLabelOverrides name the statement kinds whose node type is not what
// SQL calls them. They are the exceptions the derivation cannot see: a
// `CREATE TYPE ... AS ENUM` parses to an EnumNode, and reporting that Ptah
// "does not model ENUM statements" names a keyword no author wrote.
var statementLabelOverrides = map[string]string{
	"EnumNode":          "CREATE TYPE",
	"ObjectCommentNode": "COMMENT ON",
}

func statementLabel(stmt ast.Node) string {
	name := reflect.TypeOf(stmt).String()
	if index := strings.LastIndex(name, "."); index >= 0 {
		name = name[index+1:]
	}
	return statementLabelForName(name)
}

// statementLabelForName is [statementLabel] over the type's bare name, so the
// guard that reads core/ast from disk can ask about a node type without
// constructing one.
func statementLabelForName(name string) string {
	if override, ok := statementLabelOverrides[name]; ok {
		return override
	}
	name = strings.TrimSuffix(name, "Node")
	if name == "" {
		return "this statement"
	}

	var words []string
	var current []rune
	runes := []rune(name)
	for i, r := range runes {
		startsWord := i > 0 && r >= 'A' && r <= 'Z' &&
			(runes[i-1] < 'A' || runes[i-1] > 'Z' ||
				(i+1 < len(runes) && runes[i+1] >= 'a' && runes[i+1] <= 'z'))
		if startsWord && len(current) > 0 {
			words = append(words, string(current))
			current = current[:0]
		}
		current = append(current, r)
	}
	if len(current) > 0 {
		words = append(words, string(current))
	}
	return strings.ToUpper(strings.Join(words, " "))
}

// flattenRoutineStatements walks a body and everything its control
// statements carry.
//
// The boundary this rule reports does not care how deeply the dynamic
// statement sits: a routine that composes SQL inside a condition is the
// ordinary shape, since a condition is usually what the composition is for.
// Before the body model carried nesting, an EXECUTE at the top of a body
// reported coverage/dynamic-sql and the same EXECUTE inside IF or LOOP reported nothing
// (stokaro/ptah#2393).
func flattenRoutineStatements(statements []routineext.Statement) []routineext.Statement {
	flat := make([]routineext.Statement, 0, len(statements))
	for _, statement := range statements {
		flat = append(flat, statement)
		flat = append(flat, flattenRoutineStatements(statement.Statements)...)
	}
	return flat
}

// readRoutineLabel names the routine a node whose body was read defines, for
// a finding: its kind in lowercase, then its name.
func readRoutineLabel(stmt ast.Node) string {
	switch node := stmt.(type) {
	case *ast.RoutineNode:
		return routineLabel(string(node.Kind), node.Name)
	case *ast.CreateFunctionNode:
		kind := node.Kind
		if kind == "" {
			kind = "function"
		}
		return fmt.Sprintf("%s %s", kind, node.Name)
	}
	return ""
}

// routineLabel names a routine by its kind in lowercase and its name.
func routineLabel(kind, name string) string {
	return fmt.Sprintf("%s %s", strings.ToLower(kind), name)
}

// dynamicSQLRule reports where a routine builds SQL at run time.
//
// The owner of the dialect's routine bodies says which statements compose SQL
// at run time -- PL/pgSQL's EXECUTE is one -- so "analysis stops here" is
// decidable from what the owner hands over, with no parsing here.
//
// It is the boundary #1270 asks to surface in its own words -- "does dynamic
// SQL introduce an analysis boundary that should be surfaced?" -- and it is
// INFO rather than a warning because a routine that composes SQL is doing
// something legitimate. What the finding reports is the limit of what any later
// rule can claim about that routine, not a defect in it.
//
// One finding per dynamic statement rather than one per routine: each is a
// separate place the analysis stops, and each gets its own position.
type dynamicSQLRule struct{}

func (dynamicSQLRule) ID() string {
	return RuleDynamicSQL
}

func (dynamicSQLRule) CheckStatement(ctx Context, stmt ast.Node) []Finding {
	reading, read := ctx.bodies[stmt]
	if !read {
		return nil
	}
	label := readRoutineLabel(stmt)

	var findings []Finding
	for _, statement := range flattenRoutineStatements(reading.Statements) {
		if statement.Kind != routineext.StatementDynamic {
			continue
		}
		// The statement carries no offset of its own -- it is a kind and its
		// raw text -- so the text is what locates it. A body running the same
		// EXECUTE twice reports the first position twice, which is a worse
		// position rather than a wrong claim.
		line, column := ctx.LineColumn(statement.SQL)
		findings = append(findings, Finding{
			Rule:      RuleDynamicSQL,
			Title:     "Dynamic SQL limits static analysis",
			Severity:  SeverityInfo,
			File:      ctx.Source.Name,
			Line:      line,
			Column:    column,
			Dialect:   ctx.Dialect,
			Message:   dynamicMessage(label, statement.Label),
			Rationale: "The statement text is not known until the routine runs, so nothing here can resolve what it reads or writes.",
		})
	}
	return findings
}

// dynamicMessage names the routine and, when the reader labeled it, the
// statement that composes SQL. The label is optional in the contract.
func dynamicMessage(routine, statement string) string {
	if statement == "" {
		return fmt.Sprintf("%s builds SQL at run time", routine)
	}
	return fmt.Sprintf("%s builds SQL at run time with %s", routine, strings.ToUpper(statement))
}

func (c Context) unsupportedModeledSQLFinding(label string, offset int) Finding {
	if offset < 0 {
		offset = 0
	}
	line, column := c.Source.locate(c.statement.offset + offset)
	return Finding{
		Rule:      RuleUnsupportedStatement,
		Title:     "Unsupported SQL statement",
		Severity:  SeverityError,
		File:      c.Source.Name,
		Line:      line,
		Column:    column,
		Dialect:   c.Dialect,
		Message:   fmt.Sprintf("ptah sql lint does not model %s statements yet", label),
		Rationale: "This statement uses a routine or raw SQL sub-language that the SQL linter does not analyze yet.",
	}
}

type createIndexCapabilityRule struct{}

func (createIndexCapabilityRule) ID() string {
	return RuleUnsupportedCapability
}

func (createIndexCapabilityRule) CheckStatement(ctx Context, stmt ast.Node) []Finding {
	index, ok := stmt.(*ast.IndexNode)
	if !ok {
		return nil
	}
	if !index.Concurrently || ctx.Capabilities.Has(capability.CreateIndexConcurrently) {
		return nil
	}
	line, column := ctx.LineColumn(index.Name)
	return []Finding{{
		Rule:     RuleUnsupportedCapability,
		Title:    "Statement requires unsupported capability",
		Severity: SeverityError,
		File:     ctx.Source.Name,
		Line:     line,
		Column:   column,
		Dialect:  ctx.Dialect,
		// The key is read off the constant the gate above tested. A retyped
		// literal is a second spelling of the same identifier, free to drift
		// from the one Capabilities.Has answers for, and the finding would
		// then name a capability no preset carries.
		Message:   fmt.Sprintf("CREATE INDEX CONCURRENTLY requires target capability %s, unavailable on this target", capability.CreateIndexConcurrently),
		Rationale: "Capability-aware lint rules catch SQL that is valid for one PostgreSQL-family target but not for another.",
	}}
}

func (c Context) LineColumn(needle string) (line, column int) {
	pos := c.statement.offset
	if idx := strings.Index(c.statement.sql, needle); idx >= 0 {
		pos += idx
	}
	return c.Source.locate(pos)
}
