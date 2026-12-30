// Package ptahls implements the Ptah annotation language server.
package ptahls

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"ptah.run/internal/annotationmeta"
	"ptah.run/internal/annotationparse"
)

// DiagnosticSeverity follows the LSP DiagnosticSeverity values.
type DiagnosticSeverity int

const (
	DiagnosticSeverityError DiagnosticSeverity = 1
)

// Diagnostic describes an editor diagnostic.
type Diagnostic struct {
	Range    annotationparse.Range
	Severity DiagnosticSeverity
	Code     string
	Message  string
	Source   string
}

// Completion describes one annotation attribute completion.
type Completion struct {
	Label         string
	Detail        string
	Documentation string
}

// Analyze returns diagnostics for Ptah annotations in text. catalog decides
// which directives and attributes are known, the selected owners' among them.
func Analyze(catalog annotationmeta.Catalog, text string) []Diagnostic {
	var diagnostics []Diagnostic
	for _, annotation := range annotationparse.Scan(catalog, text) {
		if !annotation.Known {
			diagnostics = append(diagnostics, Diagnostic{
				Range:    annotation.DirectiveRange,
				Severity: DiagnosticSeverityError,
				Code:     "PTAH001",
				Message:  fmt.Sprintf("unknown Ptah annotation directive %q", annotation.Directive),
				Source:   "ptah",
			})
			continue
		}
		diagnostics = append(diagnostics, analyzeAnnotation(catalog, annotation)...)
	}
	return diagnostics
}

// Hover returns Markdown documentation for the annotation at pos.
func Hover(catalog annotationmeta.Catalog, text string, pos annotationparse.Position) (string, bool) {
	for _, annotation := range annotationparse.Scan(catalog, text) {
		if annotation.Line != pos.Line || !annotation.Known {
			continue
		}
		if !contains(annotation.CommentRange, pos) {
			continue
		}
		spec, _ := catalog.Lookup(annotation.Directive)
		return annotationmeta.Markdown(spec), true
	}
	return "", false
}

// Complete returns attribute completions for the annotation at pos.
func Complete(catalog annotationmeta.Catalog, text string, pos annotationparse.Position) []Completion {
	for _, annotation := range annotationparse.Scan(catalog, text) {
		if annotation.Line != pos.Line || !annotation.Known {
			continue
		}
		if !contains(annotation.CommentRange, pos) {
			continue
		}
		if pos.Character <= annotation.DirectiveRange.End.Character || inOpenValue(annotation, pos) {
			return nil
		}
		for _, attr := range annotation.Attributes {
			if contains(attr.ValueRange, pos) {
				return nil
			}
		}
		spec, _ := catalog.Lookup(annotation.Directive)
		used := make(map[string]bool, len(annotation.Attributes))
		for _, attr := range annotation.Attributes {
			used[attr.Name] = true
		}
		out := make([]Completion, 0, len(spec.Attributes))
		for _, attr := range spec.Attributes {
			if used[attr.Name] {
				continue
			}
			detail := attr.Value
			if attr.Required {
				detail += ", required"
			}
			if attr.AliasFor != "" {
				detail += ", alias for " + attr.AliasFor
			}
			out = append(out, Completion{
				Label:         attr.Name,
				Detail:        strings.TrimPrefix(detail, ", "),
				Documentation: attr.Description,
			})
		}
		slices.SortFunc(out, func(a, b Completion) int {
			return strings.Compare(a.Label, b.Label)
		})
		return out
	}
	return nil
}

func contains(r annotationparse.Range, pos annotationparse.Position) bool {
	if pos.Line < r.Start.Line || pos.Line > r.End.Line {
		return false
	}
	if pos.Line == r.Start.Line && pos.Character < r.Start.Character {
		return false
	}
	if pos.Line == r.End.Line && pos.Character > r.End.Character {
		return false
	}
	return true
}

func analyzeAnnotation(catalog annotationmeta.Catalog, a annotationparse.Annotation) []Diagnostic {
	var result []Diagnostic
	report := func(code, key, message string) {
		span := a.DirectiveRange
		for _, attribute := range a.Attributes {
			if attribute.Name == key {
				span = attribute.Range
				break
			}
		}
		result = append(result, Diagnostic{Range: span, Severity: DiagnosticSeverityError, Source: "ptah", Code: code, Message: message})
	}
	spec, _ := catalog.Lookup(a.Directive)
	if a.Placement != nil && !annotationmeta.AllowsScope(spec, a.Placement.Scope) {
		report("PTAH004", "", fmt.Sprintf("//%s does not apply at this position", a.Directive))
		return result
	}
	kv, err := annotationparse.NewKeyValueParser(catalog).ParseKeyValueComment(a.Comment)
	if err != nil {
		report("PTAH005", "", err.Error())
		return result
	}
	for _, key := range slices.Sorted(maps.Keys(kv)) {
		if reason, retired := catalog.RetiredAttribute(a.Directive, key); retired {
			report("PTAH005", key, reason)
		} else if !catalog.AllowsAttribute(a.Directive, key) {
			report("PTAH002", key, fmt.Sprintf("unknown attribute %q on //%s", key, a.Directive))
		} else if attr, ok := catalog.Attribute(a.Directive, key); ok && attr.Boolean {
			if _, _, err := annotationparse.BoolAttribute(kv, key); err != nil {
				report("PTAH005", key, err.Error())
			}
		}
	}
	for _, key := range catalog.MissingRequiredAttributes(a.Directive, kv) {
		report("PTAH003", "", fmt.Sprintf("missing required attribute %q on //%s", key, a.Directive))
	}
	return result
}

func inOpenValue(a annotationparse.Annotation, pos annotationparse.Position) bool {
	quoted, escaped := false, false
	for _, ch := range a.Comment[:pos.Character-a.CommentRange.Start.Character] {
		switch {
		case escaped:
			escaped = false
		case ch == '\\' && quoted:
			escaped = true
		case ch == '"':
			quoted = !quoted
		}
	}
	return quoted
}
