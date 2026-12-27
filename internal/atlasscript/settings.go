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
		nested = []string{"mask", "script"}
	case "script", "do":
		nested = []string{"query", "exec", "output", "condition", "do", "http"}
		if kind == "script" {
			nested = append(nested, "iterator")
		}
	case "iterator":
		nested = []string{"cursor", "batch", "init", "next"}
	case "cursor", "batch":
		// Every attribute names a column. parseColumns checks its type.
	case "init", "next", "condition":
		attrs = []string{"sql", "args"}
	case "exec":
		attrs = []string{"sql", "args", "expect_rows"}
	case "query":
		attrs = []string{"sql", "args", "use"}
		nested = []string{"mask"}
	case "output":
		attrs = []string{"message"}
	case "mask":
		attrs = []string{"method", "token", "salt", "match", "with", "keep_right", "columns"}
	case "http":
		return &ParseError{Range: body.SrcRange, Message: "http blocks are not read yet"}
	}
	if err := validateAttributes(body, kind, attrs); err != nil {
		return err
	}
	seen := make(map[string]bool)
	for _, block := range body.Blocks {
		if !slices.Contains(nested, block.Type) {
			return &ParseError{Range: block.DefRange(), Message: fmt.Sprintf("unsupported block %q in %s", block.Type, kind)}
		}
		if kind == "iterator" && seen[block.Type] {
			return &ParseError{Range: block.DefRange(), Message: fmt.Sprintf("duplicate %s block in iterator", block.Type)}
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
		case "iterator":
			continue
		case "condition":
			if steps != nil {
				return nil, nil, &ParseError{Range: block.DefRange(), Message: "a loop condition must precede do"}
			}
			guard, err := parseStep(block, masks, scopeConstant, pageShape{})
			if err != nil {
				return nil, nil, err
			}
			guards = append(guards, guard)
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
