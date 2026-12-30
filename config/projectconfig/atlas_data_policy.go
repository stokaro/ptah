package projectconfig

import (
	"context"
	"fmt"

	"github.com/hashicorp/hcl/v2/hclsyntax"

	"ptah.run/internal/rowpolicy"
)

// WithSchemaData selects the project's row comparison policy for schema
// apply. A command without an env uses the modes of individual declarations.
func (c Config) WithSchemaData(ctx context.Context) context.Context {
	return rowpolicy.With(ctx, c.dataPolicy)
}

func (p atlasParser) parseDataPolicy(block *hclsyntax.Block, cfg *Config) error {
	if p.strictLint || len(block.Labels) > 0 || len(block.Body.Blocks) > 0 {
		return unsupportedBlock(block)
	}
	var policy rowpolicy.Policy
	for _, name := range sortedAttributeNames(block.Body.Attributes) {
		attr := block.Body.Attributes[name]
		var err error
		switch name {
		case "mode":
			if traversal, ok := attr.Expr.(*hclsyntax.ScopeTraversalExpr); ok && len(traversal.Traversal) == 1 {
				policy.Mode = traversal.Traversal.RootName()
			} else {
				policy.Mode, err = p.stringAttr(name, attr)
			}
		case "max_rows":
			policy.MaxRows, err = p.intAttr(name, attr)
			if err == nil && policy.MaxRows <= 0 {
				return fmt.Errorf("data max_rows must be positive at %s", attr.Range())
			}
		case "include":
			policy.Include, err = p.stringListAttr(name, attr)
			if err == nil && len(policy.Include) == 0 {
				return fmt.Errorf("data include must not be empty at %s", attr.Range())
			}
		default:
			return unsupportedAttr("data."+name, attr)
		}
		if err != nil {
			return err
		}
	}
	if err := policy.Validate(); err != nil {
		return fmt.Errorf("data at %s: %w", block.TypeRange, err)
	}
	cfg.dataPolicy = policy
	return nil
}
