package atlasscript

import (
	"strings"
	"time"
)

// Trace holds the outcomes of executed steps. Bound queries and unmasked
// driver values never enter the report.
type Trace struct {
	Conditions, Asserts, Checks []Verdict
	Execs                       []Statement
	Queries                     []Section
	Iterations                  []Iteration
	Outputs, Messages           []string
}

// Verdict records a condition or assertion and whether it passed.
type Verdict struct {
	Name   string
	Passed bool
	Error  string
}

// Statement records a write without its parameter values.
type Statement struct {
	Name, SQL    string
	AffectedRows int64
	Start, End   time.Time
	Error        string
}

// Iteration records a completed loop body.
type Iteration struct {
	Index, Size int
	Took        time.Duration
}

// Section is the rendered product of a visible query.
type Section struct {
	Index int
	Out   string
}

func (t *Trace) recordQuery(result Result, step Step) {
	if t == nil || step.Kind != StepQuery {
		return
	}
	var b strings.Builder
	if err := writeResult(&b, result, step.format); err == nil {
		t.Queries = append(t.Queries, Section{Index: len(t.Queries), Out: b.String()})
	}
}

func (t *Trace) verdict(step Step, err error) {
	if t == nil {
		return
	}
	outcome := Verdict{Name: step.Name, Passed: err == nil}
	if err != nil {
		outcome.Error = err.Error()
	}
	switch step.Kind {
	case StepCondition:
		t.Conditions = append(t.Conditions, outcome)
	case StepAssert:
		t.Asserts = append(t.Asserts, outcome)
	case StepCheck:
		t.Checks = append(t.Checks, outcome)
	}
}
