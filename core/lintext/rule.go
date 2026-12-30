// Package lintext is the contract between migration lint and the engine
// owners that contribute to it: the rules an owner publishes, as data, the
// statement splitting of the owner's dialect, and the batched check that
// reports an owner's findings. A host reads every published rule without
// running one, so a catalog and its generated documentation enumerate them,
// and calls an owner once per lint run, never once per statement, so an owner
// may run in another process.
//
// The contract carries no Go closure. An in-process owner may keep its checks
// as Go functions behind [Checks]; a remote one answers the same requests
// over its transport.
//
// # Statement effects
//
// A rule shared by every dialect sometimes turns on something only one
// dialect's owner can recognize: that DROP TOPIC loses messages, that YQL's
// ADD INDEX ... GLOBAL UNIQUE builds a unique index over existing rows, that
// four statements are a table rebuild rather than a drop. The owner reports
// these as data, an [Effect] on the [Statement] its splitter returns, and
// lists in [SplitResult.Judged] the facts it judged for every statement, so a
// host reads the fact instead of naming the dialect.
//
// The facts serve hosts other than lint. [FactSafetyEffect] is the owner's
// judgment of a statement only it recognizes, which ptah.run/migration/safety
// takes in place of reading the statement's words: the splitter of a plan's
// target judges the plan's statements, and every annotator judges those of a
// migration that names no target. [FactStatementKind],
// [FactMissingPrimaryKey] and [FactRequiredCapability] let a linter with no
// grammar for a dialect read what each statement is from the owner's split.
//
// A run that names no target is split by the host's dialect-blind scanner, so
// no owner splits it. The host then asks every owner that registers an
// [Annotator] for the facts of that split, in one call per run, with the
// sources it split. That annotation is best-effort: an owner may decline a
// statement its own lexing would split differently, and a host reports a
// declined statement as unjudged rather than treating it as safe.
//
// # Baseline rules
//
// Some rules cannot judge a statement from its text. Renaming a column says
// nothing about the type the retired name carried, and an index build says
// nothing about whether its table is partitioned. A rule that needs the
// schema state a migration version starts from declares
// [InputBaselineSchema], or [InputBaselineRefinement] when the text alone
// supports a finding that the state refines. A host serves such a rule in two
// calls of [Service.CheckMigrations] over the same files and rule names.
//
// The first call carries no [CheckRequest.Baseline]. The owner reports what
// the text supports, and lists in [CheckResult.BaselineSubjects], per rule and
// file, the statements it would judge further with the state that file's
// version starts from. It lists them on every call, whatever the request
// carries, because the host reads them each time to decide what the run still
// lacks. A rule that lists nothing costs the host nothing.
//
// The host keeps the subjects it can act on: those on an up file the run
// lints, that carries a version, where the run enables the rule, and on a
// statement in a schema the run reviews. Each file it keeps names a version
// the host reads. With a dev database, the host replays the migration
// directory on it in version order and, just before it applies each of those
// versions, reads the schemas the run reviews. [Baseline] describes the rows
// for columns, indexes, hypertables, dependents, objects and constraints, and
// how DefaultSchema and SearchPath resolve names.
//
// The host calls again with the state it read. The second answer replaces the
// first, so the owner reports every finding again. A version in [Baseline.Reads]
// with no rows starts from an empty schema. Rows also establish a read even
// when the version is unlisted. Only a version with neither a read nor rows
// has unknown state and is judged as on the first call. A
// host may call more than twice for one run, for instance again with a server
// version the dev database reported, and keeps the last answer. Without a dev
// database it makes no second call: it keeps the first answer and reports
// each kept subject's rule and file as an input the run did not supply, so a
// thinner report never reads as a clean one.
package lintext

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

// ErrInvalid marks a malformed rule, request or reply: a rule that does not
// validate, a split that does not cover its source, a finding naming a rule
// or a statement the request did not hold. A host refuses such a reply rather
// than read part of it.
var ErrInvalid = errors.New("invalid lint contract value")

// Severity is how urgent a rule's findings are. A host may override it per
// rule from its configuration.
type Severity string

const (
	// Info findings are reported and never gate.
	Info Severity = "info"
	// Warning findings deserve review before a production rollout.
	Warning Severity = "warning"
	// Error findings block by default.
	Error Severity = "error"
)

// Input names what a rule reads besides the statement text. The empty value
// is the text alone.
type Input string

const (
	// InputStatementText reads the migration SQL and nothing else.
	InputStatementText Input = ""
	// InputRoutineBody also reads the parsed body of a routine a statement
	// defines, which [Statement.Routine] carries.
	InputRoutineBody Input = "routine-body"
	// InputBaselineSchema also reads the schema state a version starts from,
	// which a host supplies in [CheckRequest.Baseline] for the statements the
	// rule names in [CheckResult.BaselineSubjects].
	InputBaselineSchema Input = "baseline-schema"
	// InputBaselineRefinement reports from the text alone and refines the
	// report with the schema state where a run supplies it, asked for the
	// way [InputBaselineSchema] asks.
	InputBaselineRefinement Input = "baseline-refinement"
)

// ReadsBaseline reports whether a rule with this input reads the schema state
// a version starts from, as its subject or as a refinement of the text.
func (i Input) ReadsBaseline() bool {
	return i == InputBaselineSchema || i == InputBaselineRefinement
}

// Rule describes one rule an owner checks, as data a host reads without
// running it.
type Rule struct {
	// Name is the stable identifier a finding carries, `category/name`, such
	// as `locking/add-foreign-key`: two lowercase segments joined by a slash,
	// each of letters and digits joined by single hyphens. Several owners may
	// publish one name, each for targets no other owner of the name judges and
	// at one severity: the name stands for one hazard, and each owner checks
	// it for its own engine.
	Name string `json:"name"`
	// Title is the rule's short name in reports.
	Title string `json:"title"`
	// Severity is the default urgency of the rule's findings.
	Severity Severity `json:"severity"`
	// Targets are the canonical names of the targets the rule judges, at
	// least one. A run that names a target sends the rule only when it is
	// one of them; a run that names none sends every rule.
	Targets []string `json:"targets"`
	// AppliesToDown extends a statement rule to the rollback half of a
	// migration. A rule describing a forward change leaves it false.
	AppliesToDown bool `json:"applies_to_down,omitempty"`
	// Input is what the rule reads besides the text.
	Input Input `json:"input,omitempty"`
	// Subsumes names rules whose finding on the same statement this rule's
	// finding replaces.
	Subsumes []string `json:"subsumes,omitempty"`
}

// Validate reports a rule a host cannot publish: a name outside the
// grammar, no title, an unknown severity or input, no target, a blank or
// repeated target, or a rule that subsumes itself. Each failure wraps
// [ErrInvalid].
func (r Rule) Validate() error {
	if !CanonicalName(r.Name) {
		return fmt.Errorf("%w: rule name %q must be a category and a rule joined by a slash, such as locking/add-foreign-key: "+
			"lowercase letters and digits joined by single hyphens",
			ErrInvalid, r.Name)
	}
	if strings.TrimSpace(r.Title) == "" {
		return fmt.Errorf("%w: rule %s has no title", ErrInvalid, r.Name)
	}
	switch r.Severity {
	case Info, Warning, Error:
	default:
		return fmt.Errorf("%w: rule %s has unknown severity %q", ErrInvalid, r.Name, r.Severity)
	}
	switch r.Input {
	case InputStatementText, InputRoutineBody, InputBaselineSchema, InputBaselineRefinement:
	default:
		return fmt.Errorf("%w: rule %s has unknown input %q", ErrInvalid, r.Name, r.Input)
	}
	if len(r.Targets) == 0 {
		return fmt.Errorf("%w: rule %s names no target", ErrInvalid, r.Name)
	}
	for i, target := range r.Targets {
		if strings.TrimSpace(target) == "" || slices.Contains(r.Targets[:i], target) {
			return fmt.Errorf("%w: rule %s names a blank or repeated target", ErrInvalid, r.Name)
		}
	}
	if slices.Contains(r.Subsumes, r.Name) {
		return fmt.Errorf("%w: rule %s subsumes itself", ErrInvalid, r.Name)
	}
	return nil
}

// Clone returns a rule that shares no slice with r.
func (r Rule) Clone() Rule {
	r.Targets = slices.Clone(r.Targets)
	r.Subsumes = slices.Clone(r.Subsumes)
	return r
}

// Judges reports whether the rule judges target. Every rule judges a run
// that names no target.
func (r Rule) Judges(target string) bool {
	return target == "" || slices.Contains(r.Targets, target)
}

// CanonicalName reports whether name follows the rule-name grammar: two
// segments joined by one slash, each starting with a lowercase ASCII letter
// and holding lowercase letters and digits joined by single hyphens.
func CanonicalName(name string) bool {
	category, rule, found := strings.Cut(name, "/")
	return found && canonicalSegment(category) && canonicalSegment(rule)
}

func canonicalSegment(segment string) bool {
	if segment == "" || segment[0] < 'a' || segment[0] > 'z' {
		return false
	}
	previousHyphen := false
	for index := range len(segment) {
		value := segment[index]
		switch {
		case value >= 'a' && value <= 'z', value >= '0' && value <= '9':
			previousHyphen = false
		case value == '-' && !previousHyphen && index < len(segment)-1:
			previousHyphen = true
		default:
			return false
		}
	}
	return true
}
