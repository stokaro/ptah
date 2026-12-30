// Package ddlparts renders fragments shared by the built-in SQL dialects.
// Each caller supplies its identifier spelling and supported clauses.
package ddlparts

import (
	"strings"

	"ptah.run/core/ast"
	"ptah.run/engine/builtin/internal/dialects/internal/bufwriter"
	"ptah.run/internal/renderdiag"
	"ptah.run/internal/sqlscript"
)

// Comment writes one comment line, including an empty one.
func Comment(w *bufwriter.Writer, node *ast.CommentNode) error {
	if node.Text == "" {
		w.WriteLine("--")
	} else {
		w.WriteLinef("-- %s", node.Text)
	}
	return nil
}

// CustomSQL adds the table suffix with one separating space.
func CustomSQL(w *bufwriter.Writer, node *ast.CreateTableNode) {
	if suffix := strings.TrimSpace(node.CustomSQL); suffix != "" {
		w.Write(" " + suffix)
	}
}

// DropView renders a single name with an optional existence guard.
func DropView(w *bufwriter.Writer, node *ast.DropViewNode, quote func(string) string) error {
	if node.Comment != "" {
		w.WriteLinef("-- %s", node.Comment)
	}
	guard := ""
	if node.IfExists {
		guard = "IF EXISTS "
	}
	w.WriteLinef("DROP VIEW %s%s;", guard, quote(node.Name))
	return nil
}

// LostOperatorClasses records each omitted operator class once per index.
func LostOperatorClasses(sink *renderdiag.Sink, node *ast.IndexNode) {
	seen := make(map[string]bool)
	record := func(class string) {
		if class != "" && !seen[class] {
			seen[class] = true
			sink.RecordLostProperty(renderdiag.IndexKind, node.Name, renderdiag.OperatorClassProperty, class)
		}
	}
	record(node.Operator)
	for _, part := range node.EffectiveParts() {
		record(part.Operator)
	}
}

// Terminate keeps the terminator outside a trailing line comment.
func Terminate(body string) string {
	text := strings.TrimSpace(body)
	switch {
	case sqlscript.EndsInLineComment(text):
		return text + "\n;"
	case strings.HasSuffix(text, ";"):
		return text
	default:
		return text + ";"
	}
}

// IndexParts renders index keys in declaration order. The separate predicate controls
// the grammar of a descending expression only.
func IndexParts(parts []ast.IndexPart, quote func(string) string, separate func(string) bool) []string {
	result := make([]string, 0, len(parts))
	for _, part := range parts {
		spec := part.Expr
		if spec == "" {
			spec = quote(part.Name)
		} else if part.Desc && separate != nil && !separate(spec) {
			spec = "(" + spec + ")"
		}
		if part.Desc {
			spec += " DESC"
		}
		result = append(result, spec)
	}
	return result
}

// ForeignKey renders the common constraint syntax. A nil column list means
// the reference is inline. The dialect supplies its actions and deferral.
func ForeignKey(name string, columns []string, ref *ast.ForeignKeyRef, quote, qualify func(string) string, tail string) string {
	list := func(names []string) string {
		quoted := make([]string, len(names))
		for i, column := range names {
			quoted[i] = quote(column)
		}
		return strings.Join(quoted, ", ")
	}
	prefix := ""
	if name != "" {
		prefix = "CONSTRAINT " + quote(name) + " "
	}
	if columns != nil {
		prefix += "FOREIGN KEY (" + list(columns) + ") "
	}
	return prefix + "REFERENCES " + qualify(ref.Table) + " (" + list(ref.ReferencedColumns()) + ")" + tail
}

// Actions renders referential actions on engines that accept both forms.
func Actions(ref *ast.ForeignKeyRef) string {
	var text string
	if ref.OnDelete != "" {
		text += " ON DELETE " + ref.OnDelete
	}
	if ref.OnUpdate != "" {
		text += " ON UPDATE " + ref.OnUpdate
	}
	return text
}

// SplitQualified preserves dots inside quoted parts and the original bytes.
// A doubled quote stays inside the same part.
func SplitQualified(name string) []string {
	var parts []string
	start := 0
	var quote byte
	for i := range len(name) {
		ch := name[i]
		switch {
		case quote != 0:
			if ch == quote {
				quote = 0
			}
		case ch == '"' || ch == '`':
			quote = ch
		case ch == '.':
			parts = append(parts, name[start:i])
			start = i + 1
		}
	}
	return append(parts, name[start:])
}
