package lint

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/routineext"
	"ptah.run/internal/lintkit"
	"ptah.run/internal/parser"
	"ptah.run/internal/routinecomplexity"
	"ptah.run/internal/routineidentity"
)

// A routine's complexity is a project's limit to set, so the four rules in
// this file carry no threshold of their own: they read the limits the project
// configures, the `complexity` section of .ptah-lint.yaml, and stay silent
// without it. What they measure is defined once, in
// ptah.run/internal/routinecomplexity, over the statements the engine's owner
// splits a body into.
//
// A routine the migration defines for the first time is reported when a
// measure is above its limit. A routine an earlier migration of the directory
// already defined is reported only when a measure above its limit grew: a
// routine that was already over the limit, and stayed as complex or became
// simpler, is the existing code's business, not this migration's. The earlier
// definition is the last one the directory writes for the routine before this
// statement, in the order the migrator runs the files.

// ComplexityConfig is the `complexity` section of .ptah-lint.yaml: the most
// each measure of a routine body may reach. A measure above its limit is
// reported by the rule named for it; a measure without a limit is not checked.
// A section that sets no limit is refused, because it would read as a policy
// enforced.
type ComplexityConfig struct {
	// ControlFlow limits complexity/control-flow: one plus the conditions
	// the body's IF, ELSIF, CASE WHEN, loop and exception handlers test.
	ControlFlow *int `yaml:"control-flow,omitempty"`
	// NestingDepth limits complexity/nesting-depth: how many
	// condition-testing control statements one statement sits inside.
	NestingDepth *int `yaml:"nesting-depth,omitempty"`
	// StatementCount limits complexity/statement-count: the statements of
	// the body wherever they are nested.
	StatementCount *int `yaml:"statement-count,omitempty"`
	// ParameterCount limits complexity/parameter-count: the parameters the
	// routine declares.
	ParameterCount *int `yaml:"parameter-count,omitempty"`
}

// complexityMetric is one measure a limit applies to.
type complexityMetric struct {
	// rule is the rule that reports the measure, and key its limit's key in
	// the configuration.
	rule, key string
	// noun names the measure in a finding.
	noun string
	// title is the rule's title.
	title string
	// minimum is the smallest limit the configuration accepts.
	minimum int
	// limit reads the measure's limit from a configuration, nil when unset.
	limit func(*ComplexityConfig) *int
	// value reads the measure of a measured routine.
	value func(routineMeasure) int
}

// complexityMetrics are the measures, in rule order.
var complexityMetrics = []complexityMetric{
	{
		rule: "complexity/control-flow", key: "control-flow", noun: "control-flow complexity",
		title: "routine control flow above the configured limit", minimum: 1,
		limit: func(c *ComplexityConfig) *int { return c.ControlFlow },
		value: func(m routineMeasure) int { return m.measure.ControlFlow },
	},
	{
		rule: "complexity/nesting-depth", key: "nesting-depth", noun: "nesting depth",
		title: "routine nesting above the configured limit",
		limit: func(c *ComplexityConfig) *int { return c.NestingDepth },
		value: func(m routineMeasure) int { return m.measure.NestingDepth },
	},
	{
		rule: "complexity/statement-count", key: "statement-count", noun: "statement count",
		title: "routine statement count above the configured limit",
		limit: func(c *ComplexityConfig) *int { return c.StatementCount },
		value: func(m routineMeasure) int { return m.measure.Statements },
	},
	{
		rule: "complexity/parameter-count", key: "parameter-count", noun: "parameter count",
		title: "routine parameter count above the configured limit",
		limit: func(c *ComplexityConfig) *int { return c.ParameterCount },
		value: func(m routineMeasure) int { return m.parameters },
	},
}

// unmeasuredRoutineRule is the note that keeps a routine the measures could
// not read from passing as a simple one.
const unmeasuredRoutineRule = "coverage/unmeasured-routine"

// complexityRuleNames are the rules that run only under a configured
// `complexity` section.
var complexityRuleNames = append(metricRuleNames(), unmeasuredRoutineRule)

func metricRuleNames() []string {
	names := make([]string, 0, len(complexityMetrics))
	for _, metric := range complexityMetrics {
		names = append(names, metric.rule)
	}
	return names
}

// complexityRuleSelected reports whether a rule may run under opts: every
// rule but the complexity rules, which run only when the policy sets limits.
// Without this the routine body input they declare would be named as unmet on
// a run that never asked for them.
func complexityRuleSelected(name string, opts Options) bool {
	return opts.Complexity != nil || !slices.Contains(complexityRuleNames, name)
}

// validateComplexityConfig refuses a section that sets no limit and a limit
// below its measure's smallest value.
func validateComplexityConfig(config *ComplexityConfig) error {
	if config == nil {
		return nil
	}
	set := false
	for _, metric := range complexityMetrics {
		limit := metric.limit(config)
		if limit == nil {
			continue
		}
		set = true
		if *limit < metric.minimum {
			return fmt.Errorf("complexity.%s: the limit %d is below %d, the smallest value the measure takes",
				metric.key, *limit, metric.minimum)
		}
	}
	if !set {
		return errors.New("complexity: no limit is set, so the section would check nothing")
	}
	return nil
}

// routineMeasure is what one statement that defines a routine measures, and
// what the directory's earlier definition of the routine measured.
type routineMeasure struct {
	// statement is the defining statement's index in its file.
	statement int
	// kind and name say which routine it is, as a message names it.
	kind, name string
	// key identifies the routine across the directory.
	key objectidentity.Key
	// file is the path of the file that holds the statement.
	file string
	// measure and parameters are what it measures, when unmeasured is
	// empty.
	measure    routinecomplexity.Measure
	parameters int
	// unmeasured says why the body was not measured, empty when it was.
	unmeasured string
	// previous is the directory's last definition of the routine before
	// this one, nil when this statement defines it first.
	previous *routineMeasure
}

// routineBodyReader is the routine body reader a [Runtime] may also serve, as
// *ptah.run/engine.Runtime does. Without one every body is reported as
// unmeasured.
type routineBodyReader interface {
	ReadRoutineBodies(ctx context.Context, request routineext.ReadRequest) (routineext.ReadResult, error)
}

// measureRoutines measures every routine an up file defines and links each to
// the directory's earlier definition of the same routine. It reads nothing
// when the policy sets no limit, and nothing without a dialect, which the
// rules report as an unmet routine body input instead.
func measureRoutines(ctx context.Context, runtime Runtime, files []File, opts Options) error {
	if opts.Complexity == nil || strings.TrimSpace(opts.Dialect) == "" {
		return nil
	}
	reader, _ := runtime.(routineBodyReader)
	latest := make(map[objectidentity.Key]*routineMeasure)
	for _, index := range executionOrder(files) {
		file := &files[index]
		measures, err := measureFile(ctx, reader, file, opts.Dialect)
		if err != nil {
			return fmt.Errorf("%s: %w", file.Path, err)
		}
		for i := range measures {
			measure := &measures[i]
			if measure.key == (objectidentity.Key{}) {
				continue
			}
			measure.previous = latest[measure.key]
			latest[measure.key] = measure
		}
		file.routines = measures
	}
	return nil
}

// executionOrder returns the indexes of the up files in the order the migrator
// runs them: versions in order, then the repeatable migrations by name.
func executionOrder(files []File) []int {
	var order []int
	for i := range files {
		if files[i].IsUp {
			order = append(order, i)
		}
	}
	slices.SortStableFunc(order, func(a, b int) int {
		left, right := &files[a], &files[b]
		if left.Repeatable != right.Repeatable {
			if left.Repeatable {
				return 1
			}
			return -1
		}
		return cmp.Or(cmp.Compare(left.Version, right.Version), cmp.Compare(left.Name, right.Name))
	})
	return order
}

// routineHeader is what the parser read of a routine a statement defines.
type routineHeader struct {
	kind, name, parameters, language, body string
}

// measureFile measures the routines one file defines, asking the owner to read
// every body of the file in one call.
func measureFile(ctx context.Context, reader routineBodyReader, file *File, dialect string) ([]routineMeasure, error) {
	var measures []routineMeasure
	var bodies []routineext.Body
	var pending []int
	for index := range file.Statements {
		statement := &file.Statements[index]
		if name, inline := inlineTriggerName(statement); inline {
			measures = append(measures, routineMeasure{statement: index, kind: "trigger", name: name, file: file.Path,
				unmeasured: routinecomplexity.ErrUnmeasured.Error() + ": a trigger body written inside CREATE TRIGGER is not measured"})
			continue
		}
		kind, defines := lintkit.RoutineDefinitionKind(statement.Words)
		if !defines {
			continue
		}
		sql := statement.SQL
		// The ALTER definition carries the same body as CREATE. The parser
		// reads CREATE as a definition and ALTER as a change to an object.
		if lintkit.HasWordPrefix(statement.Words, "ALTER") && strings.HasPrefix(strings.ToUpper(sql), "ALTER") {
			sql = "CREATE" + sql[len("ALTER"):]
		}
		header, read := parseRoutineHeader(sql, dialect)
		if !read {
			measures = append(measures, routineMeasure{statement: index, kind: kind, name: nameAfter(statement, kind),
				file: file.Path, unmeasured: routinecomplexity.ErrUnmeasured.Error() + ": the SQL parser could not read the statement"})
			continue
		}
		measures = append(measures, routineMeasure{
			statement:  index,
			kind:       header.kind,
			name:       header.name,
			key:        routineKey(header, dialect),
			file:       file.Path,
			parameters: routinecomplexity.Parameters(header.parameters, dialect),
		})
		bodies = append(bodies, routineext.Body{Kind: header.kind, Language: header.language, SQL: header.body})
		pending = append(pending, len(measures)-1)
	}
	if len(bodies) == 0 {
		return measures, nil
	}
	readings, unread, err := readBodies(ctx, reader, dialect, bodies)
	if err != nil {
		return nil, err
	}
	for i, at := range pending {
		measure := &measures[at]
		if unread != "" {
			measure.unmeasured = unread
			continue
		}
		measured, err := routinecomplexity.Body(readings[i])
		if err != nil {
			measure.unmeasured = err.Error()
			if readings[i].Unsplit && bodies[i].Language != "" {
				measure.unmeasured += " (LANGUAGE " + bodies[i].Language + ")"
			}
			continue
		}
		measure.measure = measured
	}
	return measures, nil
}

// readBodies asks the owner of dialect to read bodies. A runtime without a
// body reader, and a dialect no reader serves, return the reason every body is
// unmeasured rather than an error; any other failure is an error.
func readBodies(ctx context.Context, reader routineBodyReader, dialect string, bodies []routineext.Body) ([]routineext.Reading, string, error) {
	unserved := routinecomplexity.ErrUnmeasured.Error() + ": no routine body reader serves " + dialect
	if reader == nil {
		return nil, unserved, nil
	}
	result, err := reader.ReadRoutineBodies(ctx, routineext.ReadRequest{Target: dialect, Bodies: bodies})
	if errors.Is(err, ptaherr.ErrUnsupportedDialect) {
		return nil, unserved, nil
	}
	if err != nil {
		return nil, "", fmt.Errorf("read routine bodies: %w", err)
	}
	return result.Bodies, "", nil
}

// parseRoutineHeader reads the routine sql defines with dialect's grammar.
func parseRoutineHeader(sql, dialect string) (routineHeader, bool) {
	list, err := parser.NewParser(sql, parser.WithDialect(dialect), parser.WithSingleBatch()).Parse()
	if err != nil || list == nil {
		return routineHeader{}, false
	}
	for _, node := range list.Statements {
		switch routine := node.(type) {
		case *ast.CreateFunctionNode:
			kind := "function"
			if strings.EqualFold(routine.Kind, "procedure") {
				kind = "procedure"
			}
			return routineHeader{kind: kind, name: routine.Name, parameters: routine.Parameters,
				language: strings.ToLower(routine.Language), body: routine.Body}, true
		case *ast.RoutineNode:
			language := cmp.Or(routine.Language, routine.Body.Language)
			return routineHeader{kind: string(routine.Kind), name: routine.Name, parameters: routine.Parameters,
				language: strings.ToLower(language), body: routine.Body.SQL}, true
		}
	}
	return routineHeader{}, false
}

// Match overloads by input types. Changing a parameter name, default or
// mode spelling does not create another routine.
func routineKey(header routineHeader, dialect string) objectidentity.Key {
	b := objectidentity.NewBuilder(identifier.ForDialect(dialect))
	parameters := ""
	if described, ok := platform.Lookup(dialect); ok && described.Comparison.RoutineOverloads {
		parameters = header.parameters
	}
	return routineidentity.Subject(b, header.kind, header.name, parameters).Key()
}

// inlineTriggerName reports a CREATE TRIGGER statement whose body is written
// inside it, as MySQL, MariaDB, SQL Server and SQLite write one, with the name
// the statement gives the trigger. A PostgreSQL trigger runs a function with
// EXECUTE FUNCTION or EXECUTE PROCEDURE and holds no body; the function is
// measured where it is defined.
func inlineTriggerName(statement *Statement) (string, bool) {
	words := statement.Words
	nameAt, kind := lintkit.CreatedObjectKind(words)
	if kind != "TRIGGER" || nameAt >= len(words) {
		return "", false
	}
	for i := nameAt; i+1 < len(words); i++ {
		if words[i] == "EXECUTE" && (words[i+1] == "FUNCTION" || words[i+1] == "PROCEDURE") {
			return "", false
		}
	}
	return nameAfter(statement, "trigger"), true
}

// nameAfter returns the name a CREATE statement gives the object of kind, as
// the statement spells it: the qualified name after the kind's keyword and any
// IF NOT EXISTS. It is for a message, so a statement that names nothing says
// so.
func nameAfter(statement *Statement, kind string) string {
	words := statement.Words
	name := slices.Index(words, strings.ToUpper(kind)) + 1
	if name == 0 || name >= len(words) {
		return "defined here"
	}
	if lintkit.HasWordPrefix(words[name:], "IF", "NOT", "EXISTS") {
		name += 3
	}
	if name >= len(words) {
		return "defined here"
	}
	end := name + 1
	for end+1 < len(words) && words[end] == "." {
		end += 2
	}
	spelled := words
	if len(statement.sourceWords) == len(words) {
		spelled = statement.sourceWords
	}
	return strings.Join(spelled[name:min(end, len(words))], "")
}

// complexityRules are the four measure rules and the note for a routine they
// could not measure.
func complexityRules() []Rule {
	rules := make([]Rule, 0, len(complexityMetrics)+1)
	for _, metric := range complexityMetrics {
		rules = append(rules, complexityRule(metric))
	}
	return append(rules, unmeasuredRoutine())
}

func complexityRule(metric complexityMetric) Rule {
	return Rule{
		Name:      metric.rule,
		wholeFile: true,
		Title:     metric.title,
		Severity:  SeverityWarning,
		Input:     InputRoutineBody,
		CheckFile: func(file *File) []Finding {
			if file.complexity == nil {
				return nil
			}
			limit := metric.limit(file.complexity)
			if limit == nil {
				return nil
			}
			var findings []Finding
			for _, routine := range file.routines {
				if routine.unmeasured != "" {
					continue
				}
				value := metric.value(routine)
				if value <= *limit {
					continue
				}
				previous := routine.previous
				if previous != nil && previous.unmeasured == "" && metric.value(*previous) >= value {
					continue
				}
				message := fmt.Sprintf("%s %s has %s %d, above the limit of %d; %s",
					routine.kind, routine.name, metric.noun, value, *limit, previousClause(metric, previous))
				findings = append(findings, Finding{
					Rule:     metric.rule,
					Title:    metric.title,
					Severity: SeverityWarning,
					File:     file.Path,
					Line:     file.Statements[routine.statement].Line,
					Message:  message,
					Context:  statementFindingContext(routine.statement),
				})
			}
			return findings
		},
	}
}

// previousClause says what the directory's earlier definition of the routine
// measured, or that there is none.
func previousClause(metric complexityMetric, previous *routineMeasure) string {
	switch {
	case previous == nil:
		return "no earlier migration defines the routine"
	case previous.unmeasured != "":
		return "its previous definition in " + previous.file + " was not measured"
	default:
		return fmt.Sprintf("its previous definition in %s had %d", previous.file, metric.value(*previous))
	}
}

func unmeasuredRoutine() Rule {
	const title = "routine not measured for complexity"
	return Rule{
		Name:      unmeasuredRoutineRule,
		wholeFile: true,
		Title:     title,
		Severity:  SeverityInfo,
		Input:     InputRoutineBody,
		CheckFile: func(file *File) []Finding {
			var findings []Finding
			for _, routine := range file.routines {
				if routine.unmeasured == "" {
					continue
				}
				findings = append(findings, Finding{
					Rule:     unmeasuredRoutineRule,
					Title:    title,
					Severity: SeverityInfo,
					File:     file.Path,
					Line:     file.Statements[routine.statement].Line,
					Message: fmt.Sprintf("%s %s: %s, so no complexity limit was checked and a clean result says nothing about it",
						routine.kind, routine.name, routine.unmeasured),
					Context: statementFindingContext(routine.statement),
				})
			}
			return findings
		},
	}
}
