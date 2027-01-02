package hcldiag

import (
	"fmt"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/zclconf/go-cty/cty"

	"ptah.run/core/ptaherr"
	"ptah.run/internal/docrefusal"
)

const (
	maxDepth  = 256
	maxLocals = 4 << 20
)

// CheckNesting counts delimiters before entering HCL's recursive parser.
// HCL's lexer distinguishes template expressions from quoted delimiter text.
func CheckNesting(data []byte, filename string) error {
	tokens, _ := hclsyntax.LexConfig(data, filename, hcl.InitialPos)
	depth := 0
	for _, token := range tokens {
		switch token.Type {
		case hclsyntax.TokenOBrace, hclsyntax.TokenOBrack, hclsyntax.TokenOParen,
			hclsyntax.TokenTemplateInterp, hclsyntax.TokenTemplateControl:
			depth++
		case hclsyntax.TokenCBrace, hclsyntax.TokenCBrack, hclsyntax.TokenCParen, hclsyntax.TokenTemplateSeqEnd:
			depth = max(0, depth-1)
		}
		if depth > maxDepth {
			reason := fmt.Errorf("HCL nesting exceeds limit of %d levels", maxDepth)
			return docrefusal.At(parseErrorAt(token.Range, reason), fmt.Sprintf("%s: %v", token.Range, reason))
		}
	}
	return nil
}

// parseErrorAt is reason at the start of source.
func parseErrorAt(source hcl.Range, reason error) ptaherr.ParseError {
	return ptaherr.ParseError{File: source.Filename, Line: source.Start.Line, Column: source.Start.Column, Offset: source.Start.Byte, Err: reason}
}

// LocalsBudget accounts for retained values across all locals blocks in one document.
// Every element costs space even when it contains an empty string.
type LocalsBudget int

// LimitError locates a value that would exhaust the document budget.
// Its diagnostic never includes the value or evaluates another expression.
type LimitError struct{ source hcl.Range }

func (e *LimitError) Error() string {
	return fmt.Sprintf("%s: %v", e.source, ErrLocalsLimit)
}

// ErrLocalsLimit is the reason of a [LimitError].
var ErrLocalsLimit = fmt.Errorf("HCL locals exceed the size limit of %d bytes", maxLocals)

// Add charges a local before it can feed another evaluation.
func (b *LocalsBudget) Add(value cty.Value, position hcl.Range) error {
	if !b.count(value, 0) {
		return &LimitError{position}
	}
	return nil
}

func (b *LocalsBudget) count(value cty.Value, depth int) bool {
	*b += 32
	if *b > maxLocals || depth > maxDepth {
		return false
	}
	if !value.IsKnown() || value.IsNull() {
		return true
	}
	value, _ = value.Unmark()
	switch {
	case value.Type() == cty.String:
		*b += LocalsBudget(len(value.AsString()))
	case value.CanIterateElements():
		it := value.ElementIterator()
		for it.Next() {
			key, element := it.Element()
			if key.Type() == cty.String {
				*b += LocalsBudget(len(key.AsString()))
			}
			if !b.count(element, depth+1) {
				return false
			}
		}
	}
	return *b <= maxLocals
}
