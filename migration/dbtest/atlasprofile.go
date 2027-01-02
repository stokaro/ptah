package dbtest

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/zclconf/go-cty/cty"
)

// The metrics an `expect "profile"` block can bound here. Each one reads the
// same measurement as a limit of [ProfileLimits].
const (
	atlasMetricRewrites = "db.table.rewrites"
	atlasMetricLockTime = "db.lock.time"
)

// atlasProfiledSteps are the steps that take `profile` and `expect "profile"`.
var atlasProfiledSteps = map[string]bool{"exec": true, "catch": true, "migrate": true}

// atlasStepProfile reads what a step asks of profiling: its `profile` attribute
// and its `expect "profile"` blocks.
//
// A step marked with `profile = true`, and a step with an expectation, is
// measured on every run. An expectation that only a profiled run checked would
// pass on every other one and say nothing.
func atlasStepProfile(step *hclsyntax.Block, scope atlasScope, translated *Step) error {
	attr := step.Body.Attributes["profile"]
	marked, err := atlasCaseBool(attr, "profile", scope.ctx, scope.filename)
	if err != nil {
		return err
	}
	translated.Profile = marked
	var limits *ProfileLimits
	if marked {
		limits = &ProfileLimits{}
	}
	for _, block := range step.Body.Blocks {
		if block.Type != "expect" {
			continue
		}
		if attr != nil && !marked {
			return fmt.Errorf("%s:%d: a step with profile = false is not measured, and cannot have an `expect` block",
				scope.filename, block.TypeRange.Start.Line)
		}
		if len(block.Labels) != 1 || block.Labels[0] != "profile" {
			return fmt.Errorf("%s:%d: an `expect` in a step needs one label, \"profile\", got %q",
				scope.filename, block.TypeRange.Start.Line, block.Labels)
		}
		stepLimits, err := atlasExpectation(block, scope, "use")
		if err != nil {
			return err
		}
		limits = limits.merge(stepLimits)
	}
	translated.ProfileLimits = limits
	return nil
}

// atlasExpectations reads the top-level `expect "profile" "name"` blocks, which
// a step names in `use`.
func atlasExpectations(body *hclsyntax.Body, scope atlasScope) (map[string]*ProfileLimits, error) {
	sets := make(map[string]*ProfileLimits)
	for _, block := range body.Blocks {
		if block.Type != "expect" {
			continue
		}
		line := block.TypeRange.Start.Line
		if len(block.Labels) != 2 || block.Labels[0] != "profile" {
			return nil, fmt.Errorf("%s:%d: a top-level `expect` needs two labels, \"profile\" and its name, got %q",
				scope.filename, line, block.Labels)
		}
		name := block.Labels[1]
		if sets[name] != nil {
			return nil, fmt.Errorf("%s:%d: `expect \"profile\" %q` is declared twice", scope.filename, line, name)
		}
		limits, err := atlasExpectation(block, scope)
		if err != nil {
			return nil, err
		}
		sets[name] = limits
	}
	return sets, nil
}

// atlasExpectation translates one `expect "profile"` block into the limits it
// sets. attributes are the ones the block takes: a step's block takes `use`, and
// a top-level set takes none.
func atlasExpectation(block *hclsyntax.Block, scope atlasScope, attributes ...string) (*ProfileLimits, error) {
	line := block.TypeRange.Start.Line
	if err := atlasRejectUnknownAttrs(block, scope.filename, attributes...); err != nil {
		return nil, err
	}
	var limits *ProfileLimits
	if attr := block.Body.Attributes["use"]; attr != nil {
		used, err := atlasReferences(attr, scope, "expect", "profile")
		if err != nil {
			return nil, err
		}
		for _, name := range used {
			set := scope.expectations[name]
			if set == nil {
				return nil, fmt.Errorf("%s:%d: no `expect \"profile\" %q` block is declared in this file",
					scope.filename, attr.NameRange.Start.Line, name)
			}
			limits = limits.merge(set)
		}
	}
	for _, metric := range block.Body.Blocks {
		if metric.Type != "metric" {
			return nil, fmt.Errorf("%s:%d: unsupported block %q inside `expect`: want `metric`",
				scope.filename, metric.TypeRange.Start.Line, metric.Type)
		}
		bound, err := atlasMetric(metric, scope)
		if err != nil {
			return nil, err
		}
		limits = limits.merge(bound)
	}
	if limits == nil {
		return nil, fmt.Errorf("%s:%d: an `expect` needs at least one `metric`, of its own or from `use`", scope.filename, line)
	}
	return limits, nil
}

// atlasMetric translates one `metric` block. A metric Ptah does not limit is
// refused by name: a bound nothing checks would pass.
func atlasMetric(block *hclsyntax.Block, scope atlasScope) (*ProfileLimits, error) {
	line := block.TypeRange.Start.Line
	if len(block.Labels) != 1 {
		return nil, fmt.Errorf("%s:%d: `metric` needs one label, its name, got %q", scope.filename, line, block.Labels)
	}
	if err := atlasRejectNested(block, scope.filename); err != nil {
		return nil, err
	}
	name := block.Labels[0]
	switch name {
	case atlasMetricRewrites:
		return atlasRewriteBound(block, scope)
	case atlasMetricLockTime:
		return atlasLockTimeBound(block, scope)
	default:
		return nil, fmt.Errorf("%s:%d: Ptah has no limit for metric %q: want %q or %q",
			scope.filename, line, name, atlasMetricLockTime, atlasMetricRewrites)
	}
}

// atlasRewriteBound reads a bound on table rewrites. Ptah can require that there
// is none, and every spelling of that one bound is accepted.
func atlasRewriteBound(block *hclsyntax.Block, scope atlasScope) (*ProfileLimits, error) {
	if err := atlasMetricAttributes(block, scope, "eq", "le", "lt"); err != nil {
		return nil, err
	}
	for name, none := range map[string]int64{"eq": 0, "le": 0, "lt": 1} {
		attr := block.Body.Attributes[name]
		if attr == nil {
			continue
		}
		value, diags := attr.Expr.Value(scope.ctx)
		if diags.HasErrors() {
			return nil, fmt.Errorf("%s:%d: %s: %s", scope.filename, attr.NameRange.Start.Line, name, diags.Error())
		}
		if value.IsNull() || value.Type() != cty.Number || !value.RawEquals(cty.NumberIntVal(none)) {
			return nil, fmt.Errorf("%s:%d: Ptah can only require that no table is rewritten: write eq = 0",
				scope.filename, attr.NameRange.Start.Line)
		}
	}
	return &ProfileLimits{FailOnRewrite: true}, nil
}

// atlasLockTimeBound reads a bound on how long a lock blocks traffic. A lock that
// blocks reads also blocks writes, so the bound without a label, and the one on
// write-blocking locks, are both [ProfileLimits.MaxBlocking].
func atlasLockTimeBound(block *hclsyntax.Block, scope atlasScope) (*ProfileLimits, error) {
	if err := atlasMetricAttributes(block, scope, "le", "eq", "blocks"); err != nil {
		return nil, err
	}
	if attr := block.Body.Attributes["blocks"]; attr != nil {
		blocks := hcl.ExprAsKeyword(attr.Expr)
		if blocks == "" {
			text, _, err := atlasOptionalString(block, "blocks", scope)
			if err != nil {
				return nil, err
			}
			blocks = text
		}
		if blocks != "WRITES" {
			return nil, fmt.Errorf("%s:%d: Ptah limits the locks that block writes, and not blocks = %s alone: "+
				"write blocks = WRITES, or leave the label out", scope.filename, attr.NameRange.Start.Line, blocks)
		}
	}
	var limit *time.Duration
	for _, name := range []string{"le", "eq"} {
		attr := block.Body.Attributes[name]
		if attr == nil {
			continue
		}
		bound, err := atlasDuration(attr, name, scope)
		if err != nil {
			return nil, err
		}
		if name == "eq" && bound != 0 {
			return nil, fmt.Errorf("%s:%d: a lock time is bounded from above: write le, or eq = 0 for no blocking lock",
				scope.filename, attr.NameRange.Start.Line)
		}
		if limit == nil || bound < *limit {
			limit = &bound
		}
	}
	return &ProfileLimits{MaxBlocking: limit}, nil
}

// atlasMetricAttributes checks the attributes of a metric: the named ones are
// supported, and one of the comparisons among them is set. An operator or a label
// Ptah cannot honor is refused by name.
func atlasMetricAttributes(block *hclsyntax.Block, scope atlasScope, supported ...string) error {
	line := block.TypeRange.Start.Line
	compares := false
	names := make([]string, 0, len(block.Body.Attributes))
	for name := range block.Body.Attributes {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		if !slices.Contains(supported, name) {
			return fmt.Errorf("%s:%d: Ptah cannot check metric %q with %q: want %s",
				scope.filename, line, block.Labels[0], name, strings.Join(supported, ", "))
		}
		compares = compares || name != "blocks"
	}
	if !compares {
		return fmt.Errorf("%s:%d: metric %q sets no bound: want %s",
			scope.filename, line, block.Labels[0], strings.Join(supported, ", "))
	}
	return nil
}

// atlasDuration reads a duration with its unit, or a bare zero.
func atlasDuration(attr *hclsyntax.Attribute, name string, scope atlasScope) (time.Duration, error) {
	value, diags := attr.Expr.Value(scope.ctx)
	if diags.HasErrors() {
		return 0, fmt.Errorf("%s:%d: %s: %s", scope.filename, attr.NameRange.Start.Line, name, diags.Error())
	}
	if value.RawEquals(cty.Zero) {
		return 0, nil
	}
	if value.IsNull() || value.Type() != cty.String {
		return 0, fmt.Errorf("%s:%d: %s must be a duration with a unit, such as \"5s\"", scope.filename, attr.NameRange.Start.Line, name)
	}
	duration, err := time.ParseDuration(value.AsString())
	if err != nil || duration < 0 {
		return 0, fmt.Errorf("%s:%d: %s must be a duration of zero or more with a unit, such as \"5s\", got %q",
			scope.filename, attr.NameRange.Start.Line, name, value.AsString())
	}
	return duration, nil
}

// atlasReferences reads the block names an attribute refers to, written as one
// reference or a list of them: `expect.profile.online`. They name blocks of the
// file rather than values, so they are read and not evaluated.
func atlasReferences(attr *hclsyntax.Attribute, scope atlasScope, prefix ...string) ([]string, error) {
	expressions := []hclsyntax.Expression{attr.Expr}
	if tuple, isList := attr.Expr.(*hclsyntax.TupleConsExpr); isList {
		expressions = tuple.Exprs
	}
	names := make([]string, 0, len(expressions))
	for _, expression := range expressions {
		path := atlasReferencePath(expression)
		if len(path) != len(prefix)+1 || !slices.Equal(path[:len(prefix)], prefix) {
			return nil, fmt.Errorf("%s:%d: %s must name a block of this file as %s.<name>",
				scope.filename, attr.NameRange.Start.Line, attr.Name, strings.Join(prefix, "."))
		}
		names = append(names, path[len(prefix)])
	}
	return names, nil
}

// atlasReferencePath is the dotted path an expression writes, or nil when it is
// not one.
func atlasReferencePath(expression hcl.Expression) []string {
	traversal, diags := hcl.AbsTraversalForExpr(expression)
	if diags.HasErrors() {
		return nil
	}
	path := []string{traversal.RootName()}
	for _, part := range traversal[1:] {
		named, isName := part.(hcl.TraverseAttr)
		if !isName {
			return nil
		}
		path = append(path, named.Name)
	}
	return path
}
