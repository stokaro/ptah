package lint

import (
	"context"
	"slices"

	"ptah.run/core/lintext"
	"ptah.run/internal/lintscan"
)

// carrier is what a statement runs beside its own words: the statements of a
// DO block, the one an EXPLAIN ANALYZE explains, the text of an EXEC
// ([lintscan.Carried]).
type carrier struct {
	statements []carriedStatement
	// unread says what of the carrier nothing read, and is empty where all of
	// it was read.
	unread string
	// expressions are the words of the conditions and calls it evaluates.
	expressions []string
}

// carriedStatement is one statement of a carrier, on its own line of the file.
type carriedStatement struct {
	Statement
	contract lintext.Statement
}

// readCarrier reads what statement runs, and returns nil where it runs nothing
// beside its own words. attached is statement as a rule reads it: a directive
// above the carrier covers the statements in it, and directive reads one above
// a statement in the body. branches is the highest number a branch of the file
// has so far, and the new highest is returned.
func readCarrier(
	mode lintscan.Mode,
	statement lintext.Statement,
	attached Statement,
	branches int,
	directive func(comment string) ([]noLintTarget, error),
) (*carrier, int, error) {
	read, ok := mode.Carries(statement)
	if !ok {
		return nil, branches, nil
	}
	carried := &carrier{unread: read.Unread, expressions: read.Expressions}
	placed, highest := read.Within(statement.Branches, branches)
	for _, inner := range placed {
		stmt, err := placeCarried(inner, statement, attached, directive)
		if err != nil {
			return nil, branches, err
		}
		carried.statements = append(carried.statements, *stmt)
	}
	return carried, highest, nil
}

// readInside reads what attached, the form of statement a rule reads, holds
// beside its own words: what it carries, and its text as a session with another
// string syntax reads it. branches is as [readCarrier] takes and returns it.
func readInside(
	mode lintscan.Mode,
	statement lintext.Statement,
	attached *Statement,
	branches int,
	directive func(comment string) ([]noLintTarget, error),
) (int, error) {
	carried, branches, err := readCarrier(mode, statement, *attached, branches, directive)
	if err != nil {
		return branches, err
	}
	attached.carrier = carried
	reread, ok := mode.Reread(statement)
	if !ok {
		return branches, nil
	}
	attached.reread, err = placeCarried(lintscan.CarriedStatement{Statement: reread, Partial: true}, statement, *attached, directive)
	return branches, err
}

// placeCarried is inner on its line of the file, under the directives of
// attached, the statement that holds it.
func placeCarried(
	inner lintscan.CarriedStatement,
	statement lintext.Statement,
	attached Statement,
	directive func(comment string) ([]noLintTarget, error),
) (*carriedStatement, error) {
	contract := inner.Statement
	contract.Line += statement.Line - 1
	stmt, err := hostStatement(contract, attached.Index, attached.Target, directive)
	if err != nil {
		return nil, err
	}
	stmt.Span = attached.Span
	stmt.suppressedRules = slices.Concat(attached.suppressedRules, stmt.suppressedRules)
	stmt.carried, stmt.partial = true, inner.Partial
	return &carriedStatement{Statement: stmt, contract: contract}, nil
}

// inside are the statements the expansion of the file places behind s.
func (s *Statement) inside() []carriedStatement {
	var inside []carriedStatement
	if s.carrier != nil {
		inside = s.carrier.statements
	}
	if s.reread != nil {
		inside = append(slices.Clone(inside), *s.reread)
	}
	return inside
}

// highestBranch is the highest number a branch of statements has.
func highestBranch(statements []lintext.Statement) int {
	highest := 0
	for _, statement := range statements {
		for _, branch := range statement.Branches {
			highest = max(highest, branch.ID)
		}
	}
	return highest
}

// expansion is a file with the statements its carriers run placed behind each
// carrier, so a rule judges a DROP in a DO block as it judges one beside it:
// against the tables the file made, the starting state, and the statements
// before and after.
type expansion struct {
	file File
	// hosts are, for each statement of file, the index in the original of the
	// statement itself or of its carrier, and places the reverse for the
	// statements of the original.
	hosts  []int
	places []int
	// observed reports that the statements placed behind a carrier state what
	// it was observed to change ([Options.Observed]).
	observed bool
}

// expandedFile returns the expansion of file, or nil where no statement of it
// carries another.
func expandedFile(file *File) *expansion {
	inner := 0
	for i := range file.Statements {
		inner += len(file.Statements[i].inside())
	}
	if inner == 0 {
		return nil
	}
	size := len(file.Statements) + inner
	expanded := &expansion{file: *file, hosts: make([]int, 0, size), places: make([]int, 0, len(file.Statements))}
	expanded.file.Statements = make([]Statement, 0, size)
	expanded.file.contract = make([]lintext.Statement, 0, size)
	place := func(stmt Statement, contract lintext.Statement, host int) {
		stmt.Index = len(expanded.hosts)
		expanded.file.Statements = append(expanded.file.Statements, stmt)
		expanded.file.contract = append(expanded.file.contract, contract)
		expanded.hosts = append(expanded.hosts, host)
	}
	for i := range file.Statements {
		expanded.places = append(expanded.places, len(expanded.hosts))
		place(file.Statements[i], file.contract[i], i)
		for _, inner := range file.Statements[i].inside() {
			expanded.observed = expanded.observed || inner.observed
			place(inner.Statement, inner.contract, i)
		}
	}
	return expanded
}

// changesOfHosts gives the original of the expansion the schema changes of its
// own statements, read from those of the expansion.
func (e *expansion) changesOfHosts(file *File, changes fileChanges) {
	own := func(index int) bool { return e.places[e.hosts[index]] == index }
	for _, change := range changes.counted {
		if own(change.StatementIndex) {
			change.StatementIndex = e.hosts[change.StatementIndex]
			file.Changes = append(file.Changes, change)
		}
	}
	file.scopeExcluded = make(map[int]bool)
	for index := range changes.excluded {
		if own(index) {
			file.scopeExcluded[e.hosts[index]] = true
		}
	}
	for _, index := range changes.decided {
		if own(index) {
			file.stateDecided = append(file.stateDecided, e.hosts[index])
		}
	}
	for _, change := range changes.all {
		if own(change.StatementIndex) {
			change.StatementIndex = e.hosts[change.StatementIndex]
			file.changed = append(file.changed, change)
		}
	}
}

// analyzed is the file the rules judge: its expansion, or the file itself
// where no statement of it carries another.
func (f *File) analyzed() *File {
	if f.expanded != nil {
		return &f.expanded.file
	}
	return f
}

// analyzedFiles is [File.analyzed] of each file.
func analyzedFiles(files []File) []File {
	analyzed := make([]File, len(files))
	for i := range files {
		analyzed[i] = *files[i].analyzed()
	}
	return analyzed
}

// fileFindings are the findings of rules about file, in the reviewed schemas.
//
// A rule that reads the text of the file, or that an engine's owner checks,
// reads the file as it is, once ([File.forOwners]). Every other rule reads the expansion, once as
// well: a run costs what the statements of the file cost, in a DO block or
// outside one, and never a pass over the file for each of them. A finding on a
// statement in a carrier names the carrier's index in the file, with the line
// of the statement.
func fileFindings(ctx context.Context, file *File, opts Options, rules []Rule, scope schemaScope) []Finding {
	expanded := file.expanded
	if expanded == nil {
		return scope.keepFindings(file.scopeExcluded, runRules(ctx, file, opts, rules))
	}
	var whole, each []Rule
	for _, rule := range rules {
		if rule.wholeFile || rule.owned && !expanded.observed {
			whole = append(whole, rule)
		} else {
			each = append(each, rule)
		}
	}
	findings := renumbered(collectFindings(ctx, file, opts, whole), expanded.places)
	judged := collectFindings(ctx, &expanded.file, opts, each)
	reported := make(map[reportedOn]bool)
	for _, finding := range judged {
		if finding.Context != nil {
			reported[reportedOn{rule: finding.Rule, index: finding.Context.StatementIndex}] = true
		}
	}
	for _, finding := range judged {
		if !expanded.file.approximate(finding) && !expanded.repeats(finding, reported) {
			findings = append(findings, finding)
		}
	}
	findings = applyFindingPolicy(dropSubsumedFindings(findings, rules), opts)
	return renumbered(scope.keepFindings(expanded.file.scopeExcluded, findings), expanded.hosts)
}

// renumbered moves each finding from the statement at an index to the one at
// indexes[index]. A context may be shared with the rule that made it, so it is
// copied.
func renumbered(findings []Finding, indexes []int) []Finding {
	for i := range findings {
		if findings[i].Context != nil {
			place := *findings[i].Context
			place.StatementIndex = indexes[place.StatementIndex]
			findings[i].Context = &place
		}
	}
	return findings
}

// reportedOn is a rule that reports the statement at index.
type reportedOn struct {
	rule  string
	index int
}

// repeats reports a finding on a statement whose words are known in part where
// the same rule reports the statement that holds it: a second reading of a
// statement finds what the first found.
func (e *expansion) repeats(finding Finding, reported map[reportedOn]bool) bool {
	if finding.Context == nil || !e.file.Statements[finding.Context.StatementIndex].partial {
		return false
	}
	host := e.places[e.hosts[finding.Context.StatementIndex]]
	return reported[reportedOn{rule: finding.Rule, index: host}]
}

// approximate reports a finding on a statement whose words are known in part,
// from a rule that does not report a loss: what the unknown part says would
// decide it.
func (f *File) approximate(finding Finding) bool {
	return finding.Context != nil && f.Statements[finding.Context.StatementIndex].partial &&
		!slices.Contains(DefaultGateRules, finding.Rule)
}

// conditional reports a statement the server may not run although the file
// does: one in a branch, and one in a DO block, whose exception handler may
// pass over its failure. A drop there of an object that is not there drops
// nothing, as one written IF EXISTS does.
func (s *Statement) conditional() bool {
	return (s.carried || len(s.branches) > 0) && !s.partial && !s.observed
}
