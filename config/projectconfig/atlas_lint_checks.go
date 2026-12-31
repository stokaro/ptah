package projectconfig

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/hashicorp/hcl/v2/hclwrite"
	"github.com/zclconf/go-cty/cty"
)

func selectedLintPolicy(name string) bool { return name == "check" || name == "statement" }

func (p atlasParser) selectedLintBlocks(parent *hclsyntax.Block, cfg *Config) error {
	seen := make(map[string]bool)
	for _, block := range parent.Body.Blocks {
		if !selectedLintPolicy(block.Type) {
			continue
		}
		if p.strictLint {
			return unsupportedBlock(block)
		}
		key := block.Type + "." + strings.Join(block.Labels, ".")
		if seen[key] {
			return fmt.Errorf("duplicate lint %s at %s", key, block.TypeRange)
		}
		seen[key] = true
		cfg.presence.mark(fieldLintAnalyzers)
		if block.Type == "check" {
			if err := p.lintCheck(block, cfg); err != nil {
				return err
			}
			continue
		}
		if err := p.lintStatement(block, cfg); err != nil {
			return err
		}
	}
	return nil
}

func (p atlasParser) lintCheck(block *hclsyntax.Block, cfg *Config) error {
	if len(block.Labels) != 1 || len(block.Body.Blocks) != 0 {
		return unsupportedBlock(block)
	}
	if p.resolveLintCheck == nil {
		return fmt.Errorf("lint check %q at %s requires the Atlas compatibility adapter. Use native rule names in .ptah-lint.yaml", block.Labels[0], block.TypeRange)
	}
	rules := p.resolveLintCheck(block.Labels[0])
	if len(rules) == 0 {
		return fmt.Errorf("unknown lint check %q at %s", block.Labels[0], block.TypeRange)
	}
	for _, name := range sortedAttributeNames(block.Body.Attributes) {
		attr := block.Body.Attributes[name]
		switch name {
		case "error":
			if err := p.parseLintAnalyzerAttr("check", attr, cfg, rules); err != nil {
				return err
			}
		case "skip":
			skip, err := p.boolAttr(name, attr)
			if err != nil {
				return err
			}
			if skip {
				cfg.Lint.DisabledRules = append(cfg.Lint.DisabledRules, rules...)
				cfg.presence.mark(fieldLintDisabledRules)
			}
		default:
			return unsupportedAttr(name, attr)
		}
	}
	return nil
}

func (p atlasParser) lintStatement(block *hclsyntax.Block, cfg *Config) error {
	if len(block.Labels) > 0 {
		return unsupportedBlock(block)
	}
	severity := "warning"
	for name, attr := range attributesInSourceOrder(block.Body.Attributes) {
		if name != "error" {
			return unsupportedAttr(name, attr)
		}
		fail, err := p.boolAttr(name, attr)
		if err != nil {
			return err
		}
		if fail {
			severity = "error"
		}
	}
	// Each denial runs as a normal declared rule. Exclude every earlier
	// match, including earlier denials, so a statement has a single outcome.
	var exclusions string
	const maxExpansion = 1 << 20
	remaining := maxExpansion
	for i, entry := range block.Body.Blocks {
		pattern, message, err := p.statementEntry(entry)
		if err != nil {
			return err
		}
		literal := string(hclwrite.TokensForValue(cty.StringVal(pattern)).Bytes())
		term := "length(regexall(" + literal + ", statement.sql))"
		remaining -= len(term) + len(exclusions)
		if remaining < 0 || i >= 256 {
			return fmt.Errorf("lint statement policy at %s exceeds expression limits", block.TypeRange)
		}
		if entry.Type == "deny" {
			name := fmt.Sprintf("design/statement-%d", i+1)
			if _, exists := cfg.Lint.RuleConfigs[name]; exists {
				return fmt.Errorf("statement policy conflicts with lint rule %s", name)
			}
			setLintRuleConfig(cfg, name, LintRuleConfig{Match: term + " > 0" + exclusions, Severity: severity, Message: message, Title: entry.Labels[0]})
		}
		exclusions += " && " + term + " == 0"
	}
	return nil
}

func (p atlasParser) statementEntry(entry *hclsyntax.Block) (pattern, message string, err error) {
	if (entry.Type != "allow" && entry.Type != "deny") || len(entry.Labels) != 1 || len(entry.Body.Blocks) != 0 || entry.Body.Attributes["match"] == nil {
		return "", "", unsupportedBlock(entry)
	}
	message = "statement denied by " + entry.Labels[0]

	for _, name := range sortedAttributeNames(entry.Body.Attributes) {
		attr := entry.Body.Attributes[name]
		value, err := p.stringAttr(name, attr)
		if err != nil {
			return "", "", err
		}
		switch name {
		case "match":
			pattern = value
		case "message":
			message = value
		default:
			return "", "", unsupportedAttr(name, attr)
		}
	}
	if _, err := regexp.Compile(pattern); err != nil {
		return "", "", fmt.Errorf("statement %s at %s: %w", entry.Labels[0], entry.TypeRange, err)
	}
	return pattern, message, nil
}
