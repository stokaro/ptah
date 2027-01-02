package atlashcl

import (
	"errors"
	"fmt"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/zclconf/go-cty/cty"
)

// VariableTypes describes constraints accepted by both schema and project files.
const VariableTypes = "bool, int, number, string, list, map, set, object and tuple"

// VariableType reads a type constraint without evaluating arbitrary expressions.
func VariableType(expr hclsyntax.Expression) (cty.Type, bool) {
	if name, ok := rootTraversalName(expr); ok {
		typ, found := variableTypeKeywords[name]
		return typ, found
	}
	call, ok := expr.(*hclsyntax.FunctionCallExpr)
	if !ok || len(call.Args) != 1 || call.ExpandFinal {
		return cty.NilType, false
	}
	arg := call.Args[0]
	switch call.Name {
	case "object":
		return objectType(arg)
	case "tuple":
		tuple, ok := arg.(*hclsyntax.TupleConsExpr)
		if !ok {
			return cty.NilType, false
		}
		types := make([]cty.Type, 0, len(tuple.Exprs))
		for _, item := range tuple.Exprs {
			typ, ok := VariableType(item)
			if !ok {
				return cty.NilType, false
			}
			types = append(types, typ)
		}
		return cty.Tuple(types), true
	}
	ctor, ok := variableTypeConstructors[call.Name]
	if !ok {
		return cty.NilType, false
	}
	element, ok := VariableType(arg)
	if !ok {
		return cty.NilType, false
	}
	return ctor(element), true
}

func objectType(arg hclsyntax.Expression) (cty.Type, bool) {
	obj, ok := arg.(*hclsyntax.ObjectConsExpr)
	if !ok {
		return cty.NilType, false
	}
	types := make(map[string]cty.Type, len(obj.Items))
	for _, item := range obj.Items {
		k, diags := item.KeyExpr.Value(nil)
		if diags.HasErrors() || k.IsNull() || !k.IsKnown() || k.Type() != cty.String {
			return cty.NilType, false
		}
		if _, duplicate := types[k.AsString()]; duplicate {
			return cty.NilType, false
		}
		typ, ok := VariableType(item.ValueExpr)
		if !ok {
			return cty.NilType, false
		}
		types[k.AsString()] = typ
	}
	return cty.Object(types), true
}

// ValidateVariables runs each condition after all defaults and overrides are bound.
// The project parser can withhold messages derived from sensitive variables.
func ValidateVariables(ctx *hcl.EvalContext, blocks []*hclsyntax.Block, sensitive func(hcl.Expression) (string, bool)) error {
	for _, variable := range blocks {
		if variable.Type != variableBlockType {
			continue
		}
		for _, rule := range variable.Body.Blocks {
			if err := validateVariable(ctx, rule, sensitive); err != nil {
				return refusalReading(rule.TypeRange, fmt.Errorf("variable %q validation: %w", variable.Labels[0], err),
					fmt.Sprintf("variable %q validation at %s: %v", variable.Labels[0], rule.TypeRange, err))
			}
		}
	}
	return nil
}

func validateVariable(ctx *hcl.EvalContext, rule *hclsyntax.Block, sensitive func(hcl.Expression) (string, bool)) error {
	attrs := rule.Body.Attributes
	condition, message := attrs["condition"], attrs["error_message"]
	if rule.Type != "validation" || len(rule.Labels) != 0 || len(rule.Body.Blocks) != 0 || condition == nil || message == nil || len(attrs) != 2 {
		return fmt.Errorf("expected a validation block with condition and error_message")
	}
	value, diags := condition.Expr.Value(ctx)
	if diags.HasErrors() || value.Type() != cty.Bool || value.IsNull() || !value.IsKnown() {
		return fmt.Errorf("condition must evaluate to a boolean")
	}
	if value.True() {
		return nil
	}
	if sensitive != nil {
		if _, hidden := sensitive(message.Expr); hidden {
			return fmt.Errorf("(sensitive value)")
		}
	}
	text, diags := message.Expr.Value(ctx)
	if diags.HasErrors() || text.Type() != cty.String || text.IsNull() || !text.IsKnown() || text.AsString() == "" {
		return fmt.Errorf("error_message must evaluate to a nonempty string")
	}
	return errors.New(text.AsString())
}
