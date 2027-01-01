package atlashcl

import (
	"bytes"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/zclconf/go-cty/cty"
	"github.com/zclconf/go-cty/cty/function"
	"golang.org/x/text/unicode/norm"
)

// The evaluator holds every string as a cty value, and cty writes a string in
// Unicode NFC. An `e` followed by U+0301 becomes U+00E9, so a table read under
// the evaluated name is another table to the database, and an apply drops the
// one that the document names.
//
// The document is therefore evaluated with the characters that NFC would
// change written as escapes, which NFC leaves alone, and [textOf] turns them
// back when a value leaves the evaluator.

// escapeMark opens an escape: the mark, and the character it stands for as
// escapeDigits hexadecimal digits. The mark is a noncharacter, which Unicode
// reserves for the internal use of a program. A document that holds it is
// escaped too.
const (
	escapeMark   = '\uFDD0'
	escapeDigits = 6
)

// textOf is the text of an evaluated string, as the document spells it. Every
// string that leaves the evaluator goes through it.
func textOf(value cty.Value) string { return unescapeText(value.AsString()) }

// exactString is the evaluated form of text that [textOf] turns back into the
// same text.
func exactString(text string) cty.Value { return cty.StringVal(escapeText(text)) }

// exactValue is value with every string and key in it in the form of
// [exactString]. The strings of a value another evaluator produced are plain
// text.
func exactValue(value cty.Value) cty.Value {
	exact, err := withTexts(value, escapeText)
	if err != nil {
		return value
	}
	return exact
}

// escapeText writes the characters of text that NFC would change as escapes.
func escapeText(text string) string {
	var escaped strings.Builder
	for len(text) > 0 {
		end := norm.NFC.NextBoundaryInString(text, true)
		segment := text[:end]
		text = text[end:]
		if startsCharacter(segment) && norm.NFC.IsNormalString(segment) && !strings.ContainsRune(segment, escapeMark) {
			escaped.WriteString(segment)
			continue
		}
		for at, char := range segment {
			written := string(char)
			if at == 0 && startsCharacter(written) && norm.NFC.IsNormalString(written) && char != escapeMark {
				escaped.WriteRune(char)
				continue
			}
			fmt.Fprintf(&escaped, "%c%0*x", escapeMark, escapeDigits, char)
		}
	}
	return escaped.String()
}

// startsCharacter reports whether text does not combine with what a template
// writes in front of it.
func startsCharacter(text string) bool { return norm.NFC.PropertiesString(text).BoundaryBefore() }

// unescapeText turns the escapes of [escapeText] back into their characters.
func unescapeText(text string) string {
	var plain strings.Builder
	for {
		before, after, found := strings.Cut(text, string(escapeMark))
		plain.WriteString(before)
		if !found {
			return plain.String()
		}
		char, err := strconv.ParseInt(after[:min(escapeDigits, len(after))], 16, 32)
		if err != nil {
			plain.WriteRune(escapeMark)
			text = after
			continue
		}
		plain.WriteRune(rune(char))
		text = after[escapeDigits:]
	}
}

// keepDocumentText rewrites the strings node holds, which was parsed from
// source, so that [textOf] gives them as source spells them.
func keepDocumentText(node hclsyntax.Node, source []byte) {
	if isPlainASCII(source) {
		return
	}
	_ = hclsyntax.VisitAll(node, func(node hclsyntax.Node) hcl.Diagnostics {
		switch node := node.(type) {
		case *hclsyntax.LiteralValueExpr:
			node.Val = literalAsWritten(node.Val, node.SrcRange.SliceBytes(source))
		case *hclsyntax.ScopeTraversalExpr:
			keepTraversalText(node.Traversal, source)
		case *hclsyntax.RelativeTraversalExpr:
			keepTraversalText(node.Traversal, source)
		case *hclsyntax.ObjectConsKeyExpr:
			keepObjectKeyText(node)
		}
		return nil
	})
}

// isPlainASCII reports whether every string of source is in ASCII, which NFC
// leaves as it is: source has no other character, and writes none as `\u` or
// `\U`.
func isPlainASCII(source []byte) bool {
	other := bytes.ContainsFunc(source, func(char rune) bool { return char >= utf8.RuneSelf })
	return !other && !bytes.Contains(source, []byte(`\u`)) && !bytes.Contains(source, []byte(`\U`))
}

// keepTraversalText keeps the names written as an index, as in
// `column["name"]`. The range of such a step includes the brackets.
func keepTraversalText(traversal hcl.Traversal, source []byte) {
	for i, step := range traversal {
		index, ok := step.(hcl.TraverseIndex)
		if !ok {
			continue
		}
		written := bytes.TrimSpace(bytes.Trim(index.SrcRange.SliceBytes(source), "[]"))
		written = bytes.TrimSuffix(bytes.TrimPrefix(written, []byte(`"`)), []byte(`"`))
		index.Key = literalAsWritten(index.Key, written)
		traversal[i] = index
	}
}

// keepObjectKeyText keeps an object key written as a bare identifier. The
// evaluator turns the identifier into a string itself, so the key becomes the
// quoted spelling of the same name.
func keepObjectKeyText(key *hclsyntax.ObjectConsKeyExpr) {
	name := hcl.ExprAsKeyword(key.Wrapped)
	if name == "" || key.ForceNonLiteral || escapeText(name) == name {
		return
	}
	span := key.Wrapped.Range()
	key.Wrapped = &hclsyntax.TemplateExpr{
		Parts:    []hclsyntax.Expression{&hclsyntax.LiteralValueExpr{Val: exactString(name), SrcRange: span}},
		SrcRange: span,
	}
}

// literalAsWritten is value with the text that written spells, where written
// is the source of a string literal without its quotes. A value that is no
// string is returned as it is.
func literalAsWritten(value cty.Value, written []byte) cty.Value {
	if !value.IsKnown() || value.IsNull() || value.Type() != cty.String {
		return value
	}
	// A quoted literal and a heredoc read a backslash differently, and only
	// one of the readings gives the text the parser found.
	for _, kind := range []hclsyntax.TokenType{hclsyntax.TokenQuotedLit, hclsyntax.TokenStringLit} {
		text, diags := hclsyntax.ParseStringLiteralToken(hclsyntax.Token{Type: kind, Bytes: written})
		if diags.HasErrors() {
			continue
		}
		if kept, ok := withoutTrimmedSpace(text, value.AsString()); ok {
			return exactString(kept)
		}
	}
	return value
}

// withoutTrimmedSpace returns text without the white space the parser took out
// of it, and reports whether the rest is value but for its Unicode form. The
// parser takes out the indentation of a `<<-` heredoc and the space beside a
// `~` marker, and nothing else.
func withoutTrimmedSpace(text, value string) (string, bool) {
	var kept strings.Builder
	for len(text) > 0 {
		end := norm.NFC.NextBoundaryInString(text, true)
		segment := text[:end]
		text = text[end:]
		if rest, found := strings.CutPrefix(value, norm.NFC.String(segment)); found {
			kept.WriteString(segment)
			value = rest
			continue
		}
		if first, _ := utf8.DecodeRuneInString(segment); !unicode.IsSpace(first) {
			return "", false
		}
	}
	return kept.String(), value == ""
}

// parseExpression parses text that a document holds as an expression.
func parseExpression(text, filename string) (hclsyntax.Expression, hcl.Diagnostics) {
	expr, diags := hclsyntax.ParseExpression([]byte(text), filename, hcl.InitialPos)
	if !diags.HasErrors() {
		keepDocumentText(expr, []byte(text))
	}
	return expr, diags
}

// documentFunctions are the [schemaFunctions] for a document whose strings
// hold escapes. `can` and `try` take an expression and hand its value on, and
// so does `print`, which writes the value as well.
func documentFunctions(printLine func(string)) map[string]function.Function {
	fns := schemaFunctions(func(line string) { printLine(unescapeText(line)) })
	for name, fn := range fns {
		if !slices.Contains([]string{"can", "print", "try"}, name) {
			fns[name] = keepArgumentText(fn)
		}
	}
	return fns
}

// keepArgumentText is fn for arguments that hold escapes. A function that
// moves text, as `join` does, returns the escapes and so keeps the characters.
// One that reads the characters, as `urlescape` does, has to see the text, and
// what it returns is in NFC. Which of the two a call is shows in the results:
// the first kind returns the same text for both forms of the arguments.
func keepArgumentText(fn function.Function) function.Function {
	call := func(args []cty.Value) (cty.Value, error) {
		texts := make([]cty.Value, len(args))
		for i, arg := range args {
			texts[i] = composed(arg)
		}
		result, err := fn.Call(texts)
		if err != nil {
			return result, err
		}
		if kept, err := fn.Call(args); err == nil && composed(kept).RawEquals(result) {
			return kept, nil
		}
		return result, nil
	}
	return function.New(&function.Spec{
		Description: fn.Description(),
		Params:      fn.Params(),
		VarParam:    fn.VarParam(),
		Type: func(args []cty.Value) (cty.Type, error) {
			// The keys of an object are a part of its type.
			result, err := call(args)
			return result.Type(), err
		},
		Impl: func(args []cty.Value, _ cty.Type) (cty.Value, error) {
			return call(args)
		},
	})
}

// composed is value with its text in NFC instead of escapes, in the strings
// and the keys it holds.
func composed(value cty.Value) cty.Value {
	text, err := withTexts(value, unescapeText)
	if err != nil {
		return value
	}
	return text
}

// withTexts is value with rewrite applied to the strings and the keys it holds.
func withTexts(value cty.Value, rewrite func(string) string) (cty.Value, error) {
	return cty.Transform(value, func(_ cty.Path, value cty.Value) (cty.Value, error) {
		kind := value.Type()
		switch {
		case !value.IsKnown() || value.IsNull() || value.IsMarked():
			return value, nil
		case kind == cty.String:
			return cty.StringVal(rewrite(value.AsString())), nil
		case kind.IsMapType() && value.LengthInt() > 0:
			return cty.MapVal(withKeys(value, rewrite)), nil
		case kind.IsObjectType():
			return cty.ObjectVal(withKeys(value, rewrite)), nil
		default:
			return value, nil
		}
	})
}

func withKeys(value cty.Value, rewrite func(string) string) map[string]cty.Value {
	items := make(map[string]cty.Value)
	for key, item := range value.AsValueMap() {
		items[rewrite(key)] = item
	}
	return items
}
