package atlasscript

import (
	"fmt"
	"slices"

	"github.com/hashicorp/hcl/v2/hclsyntax"

	"ptah.run/internal/datamask"
)

// Check every setting before interpreting any script. An ignored assertion or
// mask lets a command succeed without the protection the operator requested.
func validateSettings(body *hclsyntax.Body, kind string) error {
	var attrs []string
	var nested []string
	switch kind {
	case "document":
		nested = []string{"mask", "script", "variable", "locals"}
	case "variable", "locals":
		return nil
	case "script", "do":
		nested = []string{"query", "exec", "output", "condition", "do", "http", "assert", "check", "log", "break", "continue"}
		if kind == "script" {
			nested = append(nested, "iterator", "policy", "mask")
			attrs = []string{"description"}
		}
	case "policy", "schedule", "ramp", "stage":
		attrs, nested = policyFields(kind)
	case "assert":
		attrs = []string{"sql", "args", "error_message"}
	case "check":
		attrs = []string{"sql", "args", "match", "output", "format"}
	case "break", "continue":
		attrs = []string{"sql", "args", "expr", "message"}
	case "rows":
		return validateNoBlocks(body)
	case "iterator":
		attrs = []string{"from", "to", "step"}
		nested = []string{"cursor", "batch", "init", "next"}
	case "cursor", "batch":
		// Every attribute names a column. parseColumns checks its type.
	case "init", "next", "condition":
		attrs = []string{"sql", "args"}
	case "exec":
		attrs = []string{"sql", "args", "expect_rows"}
	case "query":
		attrs = []string{"sql", "args", "use", "format"}
		nested = []string{"mask", "rows"}
	case "output", "log":
		attrs = []string{"message"}
	case "mask":
		attrs = []string{"method", "token", "salt", "match", "with", "keep_right", "keep_left", "columns"}
	case "http":
		return &ParseError{Range: body.SrcRange, Message: "http blocks are not read yet"}
	}
	if err := validateAttributes(body, kind, attrs); err != nil {
		return err
	}
	return validateNestedSettings(body, kind, nested)
}

func policyFields(kind string) (attrs, blocks []string) {
	switch kind {
	case "policy":
		return nil, []string{"schedule", "ramp"}
	case "schedule":
		return []string{"every", "timeout", "limit"}, nil
	case "ramp":
		return nil, []string{"stage"}
	case "stage":
		return []string{"size", "iterations"}, nil
	default:
		return nil, nil
	}
}

func validateNestedSettings(body *hclsyntax.Body, kind string, nested []string) error {
	seen := make(map[string]bool)
	for _, block := range body.Blocks {
		if !slices.Contains(nested, block.Type) {
			return &ParseError{Range: block.DefRange(), Message: fmt.Sprintf("unsupported block %q in %s", block.Type, kind)}
		}
		if (kind == "iterator" || kind == "policy" || block.Type == "policy" || block.Type == "rows") && seen[block.Type] {
			return &ParseError{Range: block.DefRange(), Message: fmt.Sprintf("duplicate %s block in %s", block.Type, kind)}
		}
		seen[block.Type] = true
		if err := validateSettings(block.Body, block.Type); err != nil {
			return err
		}
	}
	return nil
}

func validateAttributes(body *hclsyntax.Body, kind string, attrs []string) error {
	if kind == "cursor" || kind == "batch" {
		return nil
	}
	for _, name := range attributeNamesInSourceOrder(body) {
		if !slices.Contains(attrs, name) {
			return &ParseError{Range: body.Attributes[name].SrcRange, Message: fmt.Sprintf("unsupported attribute %q in %s", name, kind)}
		}
	}
	return nil
}

// Conditions outside do have no cursor. Keep them separate so that a batch
// changing the guarded rows cannot stop the remaining batches.
func parseLoopBody(body *hclsyntax.Body, masks map[string]datamask.Mask, shape pageShape) (guards, steps []Step, err error) {
	for _, block := range body.Blocks {
		switch block.Type {
		case "iterator", "policy", "mask":
			continue
		case "condition":
			if steps != nil {
				return nil, nil, &ParseError{Range: block.DefRange(), Message: "a loop condition must precede do"}
			}
			guard, err := parseStep(block, masks, scopeConstant, pageShape{bindings: shape.bindings})
			if err != nil {
				return nil, nil, err
			}
			guards = append(guards, guard)
		case "assert", "check":
			if steps == nil {
				return nil, nil, &ParseError{Range: block.DefRange(), Message: "a loop assertion belongs after do"}
			}
		case "do":
			if steps != nil {
				return nil, nil, &ParseError{Range: block.DefRange(), Message: "a loop takes one do block"}
			}
			batch, err := parseSteps(block.Body, masks, scopeBody, shape)
			if err != nil {
				return nil, nil, err
			}
			steps = batch
		default:
			return nil, nil, &ParseError{Range: block.DefRange(), Message: fmt.Sprintf("a loop runs %s only inside do", block.Type)}
		}
	}
	return guards, steps, nil
}
