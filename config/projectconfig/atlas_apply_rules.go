package projectconfig

import (
	"fmt"
	"regexp"
	"time"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/zclconf/go-cty/cty"
	"github.com/zclconf/go-cty/cty/function"
)

// TransactionSQL runs in declaration order on the transaction's connection.
type TransactionSQL struct {
	AfterBegin   []string `yaml:"after_begin"`
	BeforeCommit []string `yaml:"before_commit"`
}

// Statements returns the configured hooks, if any.
func (t *TransactionSQL) Statements() (afterBegin, beforeCommit []string) {
	if t == nil {
		return nil, nil
	}
	return t.AfterBegin, t.BeforeCommit
}

func (p atlasParser) transactionHook(block *hclsyntax.Block, cfg *Config) error {
	if len(block.Labels) == 0 || block.Labels[0] != "sql" {
		return p.tolerateUnknownBlock("env", block)
	}
	if p.strictLint || len(block.Labels) > 2 || len(block.Body.Attributes) != 0 || len(block.Body.Blocks) != 1 {
		return unsupportedBlock(block)
	}
	tx := block.Body.Blocks[0]
	if tx.Type != "transaction" || len(tx.Labels) != 0 || len(tx.Body.Blocks) != 0 {
		return unsupportedBlock(tx)
	}
	if cfg.Transaction == nil {
		cfg.Transaction = &TransactionSQL{}
	}
	for _, key := range sortedAttributeNames(tx.Body.Attributes) {
		attr := tx.Body.Attributes[key]
		values, err := p.stringListAttr(key, attr)
		if err != nil {
			return err
		}
		switch key {
		case "after_begin":
			cfg.Transaction.AfterBegin = append(cfg.Transaction.AfterBegin, values...)
		case "before_commit":
			cfg.Transaction.BeforeCommit = append(cfg.Transaction.BeforeCommit, values...)
		default:
			return unsupportedAttr(key, attr)
		}
	}
	return nil
}

// Rules retain their expression and lexical scope. Only the matching
// command can supply self, once it knows the locked plan.
type applyRule struct {
	command, name, action string
	condition, message    *hclsyntax.Attribute
	parent                *hcl.EvalContext
}

func applyRuleKind(name string) bool { return name == "allow" || name == "deny" }

func (p atlasParser) addApplyRule(cfg *Config, command string, block *hclsyntax.Block) error {
	if p.strictLint || len(block.Labels) > 1 || len(block.Body.Blocks) != 0 {
		return unsupportedBlock(block)
	}
	name := block.Type
	if len(block.Labels) == 1 {
		name = block.Labels[0]
	}
	for key, attr := range attributesInSourceOrder(block.Body.Attributes) {
		if key != "condition" && key != "message" {
			return unsupportedAttr(key, attr)
		}
	}
	cfg.applyRules = append(cfg.applyRules, applyRule{command: command, name: name, action: block.Type, condition: block.Body.Attributes["condition"], message: block.Body.Attributes["message"], parent: p.ctx})
	return nil
}

// MigrationCheck returns a guard over the selected migration files and SQL.
func (c Config) MigrationCheck() func([]string, []string) error {
	for _, r := range c.applyRules {
		if r.command == migrateApplyCheckLabel {
			return func(files, statements []string) error { return c.checkApply(migrateApplyCheckLabel, files, statements) }
		}
	}
	return nil
}

// SchemaCheck evaluates the planned SQL before executing or previewing it.
// A nil list denotes an opaque operation whose SQL cannot be checked.
func (c Config) SchemaCheck(statements []string) error {
	return c.checkApply("schema_apply", nil, statements)
}

func (c Config) checkApply(command string, files, statements []string) error {
	for _, rule := range c.applyRules {
		if rule.command != command {
			continue
		}
		if err := rule.evaluate(files, statements); err != nil {
			return fmt.Errorf("%s %s %q: %w", command, rule.action, rule.name, err)
		}
	}
	return nil
}

func (r applyRule) evaluate(files, statements []string) error {
	if statements == nil {
		return fmt.Errorf("cannot evaluate a plan with non-SQL operations")
	}
	if r.condition == nil {
		return fmt.Errorf("condition is required")
	}
	ctx := r.parent.NewChild()
	ctx.Variables = map[string]cty.Value{"self": cty.ObjectVal(map[string]cty.Value{"planned_migration": cty.ObjectVal(map[string]cty.Value{
		"files": ctyStringList(files), "statements": ctyStringList(statements),
	})})}
	ctx.Functions = checkFunctions()
	condition, diags := r.condition.Expr.Value(ctx)
	if diags.HasErrors() {
		return fmt.Errorf("cannot evaluate condition at %s: %s", r.condition.NameRange, diags[0].Summary)
	}
	if !condition.IsKnown() || condition.IsNull() || condition.Type() != cty.Bool {
		return fmt.Errorf("condition must be a boolean")
	}
	if condition.True() == (r.action == "allow") {
		return nil
	}
	if r.message == nil {
		return fmt.Errorf("deployment refused by project policy")
	}
	message, diags := r.message.Expr.Value(ctx)
	if diags.HasErrors() || !message.IsKnown() || message.IsNull() || message.Type() != cty.String {
		return fmt.Errorf("cannot evaluate message at %s", r.message.NameRange)
	}
	return fmt.Errorf("%s", message.AsString())
}

func checkFunctions() map[string]function.Function {
	now := time.Now().UTC().Format(time.RFC3339)
	return map[string]function.Function{
		"timestamp": function.New(&function.Spec{Type: function.StaticReturnType(cty.String), Impl: func([]cty.Value, cty.Type) (cty.Value, error) { return cty.StringVal(now), nil }}),
		"regexmatch": function.New(&function.Spec{
			Params: []function.Parameter{{Name: "pattern", Type: cty.String}, {Name: "value", Type: cty.String}},
			Type:   function.StaticReturnType(cty.Bool),
			Impl: func(args []cty.Value, _ cty.Type) (cty.Value, error) {
				hit, err := regexp.MatchString(args[0].AsString(), args[1].AsString())
				return cty.BoolVal(hit), err
			}}),
		"anytrue": function.New(&function.Spec{Params: []function.Parameter{{Name: "values", Type: cty.DynamicPseudoType}}, Type: function.StaticReturnType(cty.Bool), Impl: func(args []cty.Value, _ cty.Type) (cty.Value, error) {
			if !args[0].CanIterateElements() {
				return cty.NilVal, fmt.Errorf("expected a collection of booleans")
			}
			hit := false
			for it := args[0].ElementIterator(); it.Next(); {
				_, v := it.Element()
				if !v.IsKnown() || v.IsNull() || v.Type() != cty.Bool {
					return cty.NilVal, fmt.Errorf("expected a collection of booleans")
				}
				hit = hit || v.True()
			}
			return cty.BoolVal(hit), nil
		}}),
	}
}
