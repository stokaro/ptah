// Package annotationparse scans Ptah Go annotation comments with positions.
package annotationparse

import (
	"go/parser"
	"go/token"
	"regexp"
	"strconv"
	"strings"

	"ptah.run/internal/annotationmeta"
)

var attrRe = regexp.MustCompile(`(\w+(?:\.\w+)*)=("(?:\\.|[^"\\])*"|[^\s]+)`)

// Range is a zero-based byte-offset text range.
type Range struct {
	Start Position
	End   Position
}

// Position is a zero-based line and byte-offset position.
type Position struct {
	Line      int
	Character int
}

// Attribute is a parsed annotation attribute with source range.
type Attribute struct {
	Name         string
	Value        string
	DecodedValue string
	Range        Range
	ValueRange   Range
}

// Annotation is a parsed //ptah annotation comment.
type Annotation struct {
	// Placement is nil for a snippet that does not parse as a Go file.
	Placement      *annotationmeta.Placement
	Comment        string
	Line           int
	Directive      string
	DirectiveRange Range
	CommentRange   Range
	Attributes     []Attribute
	Known          bool
}

// Scan returns every Ptah annotation comment found in text. catalog decides
// which directives are known, the selected owners' among them.
func Scan(catalog annotationmeta.Catalog, text string) []Annotation {
	lines := strings.Split(text, "\n")
	out := make([]Annotation, 0)
	files := token.NewFileSet()
	file, err := parser.ParseFile(files, "", text, parser.ParseComments|parser.SkipObjectResolution)
	if err == nil {
		placements := annotationmeta.CommentPlacements(file)
		for _, group := range file.Comments {
			for _, comment := range group.List {
				if !strings.HasPrefix(comment.Text, "//") {
					continue
				}
				pos := files.PositionFor(comment.Slash, false)
				// Mask the source before a trailing comment without shifting
				// byte offsets used by completion and diagnostics.
				line := strings.Repeat(" ", pos.Column-1) + lines[pos.Line-1][pos.Column-1:]
				if a, ok := scanLine(catalog, pos.Line-1, line); ok {
					a.Placement = new(placements[comment])
					out = append(out, a)
				}
			}
		}
		return out
	}
	for lineNo, line := range lines {
		annotation, ok := scanLine(catalog, lineNo, line)
		if ok {
			out = append(out, annotation)
		}
	}
	return out
}

func scanLine(catalog annotationmeta.Catalog, lineNo int, line string) (Annotation, bool) {
	commentStart := strings.Index(line, "//")
	if commentStart < 0 {
		return Annotation{}, false
	}
	if strings.TrimSpace(line[:commentStart]) != "" {
		return Annotation{}, false
	}
	bodyStart := commentStart + len("//")
	for bodyStart < len(line) && (line[bodyStart] == ' ' || line[bodyStart] == '\t') {
		bodyStart++
	}
	if !strings.HasPrefix(line[bodyStart:], "ptah:") {
		return Annotation{}, false
	}

	directive, end := readDirective(catalog, line[bodyStart:])
	annotation := Annotation{Comment: line[commentStart:],
		Line:      lineNo,
		Directive: directive,
		DirectiveRange: Range{
			Start: Position{Line: lineNo, Character: bodyStart},
			End:   Position{Line: lineNo, Character: bodyStart + end},
		},
		CommentRange: Range{
			Start: Position{Line: lineNo, Character: commentStart},
			End:   Position{Line: lineNo, Character: len(line)},
		},
		Attributes: scanAttributes(lineNo, line),
	}
	_, annotation.Known = catalog.Lookup(directive)
	return annotation, true
}

func readDirective(catalog annotationmeta.Catalog, body string) (string, int) {
	best := ""
	for _, directive := range catalog.Directives() {
		name := directive.Name
		if !strings.HasPrefix(body, name) {
			continue
		}
		rest := body[len(name):]
		if rest != "" && rest[0] != ' ' && rest[0] != '\t' {
			continue
		}
		if len(name) > len(best) {
			best = name
		}
	}
	if best != "" {
		return best, len(best)
	}
	end := len(body)
	if i := strings.IndexAny(body, " \t"); i >= 0 {
		end = i
	}
	return body[:end], end
}

// ScanAttributes returns every key="value" attribute on a single line, with
// source ranges, without requiring the line to resolve to a known directive.
// Redaction needs this: it must mask a credential even on a spelling the
// directive recognizer rejects.
func ScanAttributes(line string) []Attribute {
	return scanAttributes(0, line)
}

func scanAttributes(lineNo int, line string) []Attribute {
	matches := attrRe.FindAllStringSubmatchIndex(line, -1)
	attrs := make([]Attribute, 0, len(matches))
	for _, match := range matches {
		nameStart := match[2]
		nameEnd := match[3]
		valueStart := match[4]
		valueEnd := match[5]
		rawValue := line[valueStart:valueEnd]
		attrs = append(attrs, Attribute{
			Name:         line[nameStart:nameEnd],
			Value:        sourceAttributeValue(rawValue),
			DecodedValue: decodeAttributeValue(rawValue),
			Range: Range{
				Start: Position{Line: lineNo, Character: nameStart},
				End:   Position{Line: lineNo, Character: nameEnd},
			},
			ValueRange: Range{
				Start: Position{Line: lineNo, Character: valueStart},
				End:   Position{Line: lineNo, Character: valueEnd},
			},
		})
	}
	return attrs
}

func decodeAttributeValue(value string) string {
	if !strings.HasPrefix(value, `"`) {
		return value
	}
	decoded, err := strconv.Unquote(value)
	if err != nil {
		return sourceAttributeValue(value)
	}
	return decoded
}

func sourceAttributeValue(value string) string {
	return strings.TrimSuffix(strings.TrimPrefix(value, `"`), `"`)
}
