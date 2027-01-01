package projectconfig

import (
	"slices"
	"strconv"
	"strings"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/zclconf/go-cty/cty"
)

// SecurityScan holds the settings an atlas.hcl `security` block gives the
// vulnerability scan of live databases:
//
//	security {
//	  min_severity = ELEVATED
//	  fail_on      = HIGH
//	  cve {
//	    min_severity = HIGH
//	    ignore       = ["CVE-2026-18022"]
//	  }
//	}
//
// The block may stand at the top of the file, in an env, or in both. The env's
// block takes each attribute it does not set from the top-level one.
//
// A level is kept as the file writes it, NORMAL, ELEVATED, HIGH or CRITICAL as
// a bare identifier or a string, and an empty level is one the file does not
// set. The loader does not refuse another string: the block concerns one
// command, and the command that reads it does.
type SecurityScan struct {
	// MinSeverity is the lowest level every check reports.
	MinSeverity string
	// FailOn is the lowest level of a finding that fails the scan.
	FailOn string
	// CVEMinSeverity is the lowest level the `cve` check reports. The higher of
	// it and MinSeverity applies.
	CVEMinSeverity string
	// Ignore lists the advisory IDs the `cve` check leaves out. IgnoreSet says
	// the block set the list, so that an empty list in an env replaces the
	// top-level one.
	Ignore    []string
	IgnoreSet bool
	// Filename and Line locate the block, the env's where both exist, for a
	// diagnostic about it.
	Filename string
	Line     int
}

// Origin names where the block was written, as `atlas.hcl security at
// <file>:<line>`.
func (s SecurityScan) Origin() string {
	return "atlas.hcl security at " + s.Filename + ":" + strconv.Itoa(s.Line)
}

// securityLevelNames are the identifiers a severity attribute may name.
var securityLevelNames = []string{"NORMAL", "ELEVATED", "HIGH", "CRITICAL"}

// parseSecurity reads a `security` block, at the top of the file or in an env.
// Two constructs inside it have no effect and are reported as ignored: the
// `timeout` of the `cve` check, which bounds a request Ptah does not make, and
// `notify`, whose body is not evaluated because it reads names that exist only
// after a scan.
func (p atlasParser) parseSecurity(block *hclsyntax.Block, cfg *Config) error {
	const scope = "env.security"
	if len(block.Labels) > 0 || cfg.SecurityScan != nil {
		return unsupportedBlock(block)
	}
	scan := SecurityScan{Filename: block.TypeRange.Filename, Line: block.TypeRange.Start.Line}
	for _, name := range sortedAttributeNames(block.Body.Attributes) {
		attr := block.Body.Attributes[name]
		var err error
		switch name {
		case "min_severity":
			scan.MinSeverity, err = p.identifierAttr(name, attr, securityLevelNames)
		case "fail_on":
			scan.FailOn, err = p.identifierAttr(name, attr, securityLevelNames)
		default:
			err = p.tolerateUnknownAttr(scope, name, attr)
		}
		if err != nil {
			return err
		}
	}
	for index, nested := range block.Body.Blocks {
		switch nested.Type {
		case "cve":
			if slices.ContainsFunc(block.Body.Blocks[:index], func(earlier *hclsyntax.Block) bool { return earlier.Type == nested.Type }) {
				return unsupportedBlock(nested)
			}
			if err := p.parseSecurityCVE(nested, &scan); err != nil {
				return err
			}
		case "notify":
			p.noteIgnored("block", nested.Type, ignoredConstructPath(scope, nested.Type), nested.TypeRange, cty.NilVal)
		default:
			if err := p.tolerateUnknownBlock(scope, nested); err != nil {
				return err
			}
		}
	}
	cfg.SecurityScan = &scan
	return nil
}

func (p atlasParser) parseSecurityCVE(block *hclsyntax.Block, scan *SecurityScan) error {
	const scope = "env.security.cve"
	if len(block.Labels) > 0 {
		return unsupportedBlock(block)
	}
	for _, name := range sortedAttributeNames(block.Body.Attributes) {
		attr := block.Body.Attributes[name]
		var err error
		switch name {
		case "min_severity":
			scan.CVEMinSeverity, err = p.identifierAttr(name, attr, securityLevelNames)
		case "ignore":
			scan.Ignore, err = p.stringListAttr(name, attr)
			scan.IgnoreSet = true
		default:
			err = p.tolerateUnknownAttr(scope, name, attr)
		}
		if err != nil {
			return err
		}
	}
	for _, nested := range block.Body.Blocks {
		if err := p.tolerateUnknownBlock(scope, nested); err != nil {
			return err
		}
	}
	return nil
}

// identifierAttr evaluates attr with each of names in scope as a variable that
// holds its own name, so the bare identifiers, a string and an expression that
// chooses between them, such as `atlas.env == "prod" ? HIGH : CRITICAL`, all
// read. Another bare name is an unknown variable, as HCL reports one. The
// string is returned as written, whether or not it is one of names.
func (p atlasParser) identifierAttr(name string, attr *hclsyntax.Attribute, names []string) (string, error) {
	variables := make(map[string]cty.Value, len(names))
	for _, identifier := range names {
		variables[identifier] = cty.StringVal(identifier)
	}
	ctx := &hcl.EvalContext{Variables: variables}
	if p.ctx != nil {
		ctx = p.ctx.NewChild()
		ctx.Variables = variables
	}
	value, diags := attr.Expr.Value(ctx)
	if diags.HasErrors() {
		return "", p.evaluationFailed(name, attr, diags)
	}
	if value.IsNull() || !value.IsKnown() || value.Type() != cty.String {
		return "", wrongValueType(name, attr, joinedAlternatives(names))
	}
	return value.AsString(), nil
}

// joinedAlternatives is "A, B or C" for names, which holds two or more: the form
// a refusal lists the accepted values in.
func joinedAlternatives(names []string) string {
	last := len(names) - 1
	return strings.Join(names[:last], ", ") + " or " + names[last]
}

// mergeSecurityScan puts override over base, attribute by attribute.
func mergeSecurityScan(base, override *SecurityScan) *SecurityScan {
	if override == nil {
		return base.clone()
	}
	merged := override.clone()
	if base == nil {
		return merged
	}
	for _, level := range []struct {
		target *string
		base   string
	}{
		{target: &merged.MinSeverity, base: base.MinSeverity},
		{target: &merged.FailOn, base: base.FailOn},
		{target: &merged.CVEMinSeverity, base: base.CVEMinSeverity},
	} {
		if *level.target == "" {
			*level.target = level.base
		}
	}
	if !merged.IgnoreSet {
		merged.Ignore, merged.IgnoreSet = slices.Clone(base.Ignore), base.IgnoreSet
	}
	return merged
}

func (s *SecurityScan) clone() *SecurityScan {
	if s == nil {
		return nil
	}
	cloned := *s
	cloned.Ignore = slices.Clone(s.Ignore)
	return &cloned
}
