//go:build !js

package assist

import (
	"regexp"
	"strconv"
	"strings"
	"sync"

	"charm.land/lipgloss/v2"
	"github.com/charmbracelet/x/ansi"
	"github.com/yuin/goldmark"
	"github.com/yuin/goldmark/ast"
	"github.com/yuin/goldmark/text"
)

// Render each complete block at its current width. The terminal keeps
// printed blocks in scrollback, so a resize only affects later blocks.
func renderAnswer(markdown string, width int) []string {
	if strings.TrimSpace(markdown) == "" {
		return nil
	}
	source := []byte(terminalText(markdown))
	doc := goldmark.New().Parser().Parse(text.NewReader(source))
	var blocks []string
	for node := doc.FirstChild(); node != nil; node = node.NextSibling() {
		blocks = append(blocks, renderNode(node, source))
	}
	rendered := ansi.Wrap(strings.Join(blocks, "\n\n"), answerWidth(width), "")
	return append(trimBlank(strings.Split(rendered, "\n")), "")
}

func renderNode(node ast.Node, source []byte) string {
	switch n := node.(type) {
	case *ast.Text:
		value := string(n.Value(source))
		if n.HardLineBreak() || n.SoftLineBreak() {
			return value + "\n"
		}
		return value
	case *ast.String:
		return string(n.Value)
	case *ast.AutoLink:
		return string(n.Label(source))
	case *ast.RawHTML:
		return string(n.Segments.Value(source))
	case *ast.HTMLBlock:
		raw := string(n.Lines().Value(source))
		if n.HasClosure() {
			raw += string(n.ClosureLine.Value(source))
		}
		return strings.TrimSuffix(raw, "\n")
	case *ast.FencedCodeBlock, *ast.CodeBlock:
		return highlightCode(strings.TrimSuffix(string(node.Lines().Value(source)), "\n"))
	case *ast.List:
		return renderList(n, source)
	case *ast.ThematicBreak:
		return "───"
	default:
		return decorateNode(node, renderChildren(node, source))
	}
}

func renderChildren(node ast.Node, source []byte) string {
	var content strings.Builder
	for child := node.FirstChild(); child != nil; child = child.NextSibling() {
		if child.PreviousSibling() != nil && child.Type() == ast.TypeBlock {
			content.WriteByte('\n')
		}
		content.WriteString(renderNode(child, source))
	}
	return content.String()
}

func decorateNode(node ast.Node, content string) string {
	style := lipgloss.NewStyle()
	switch n := node.(type) {
	case *ast.Heading:
		return style.Bold(true).Foreground(accent).Render(content)
	case *ast.Emphasis:
		return style.Bold(n.Level == 2).Italic(n.Level == 1).Render(content)
	case *ast.CodeSpan:
		return style.Foreground(lipgloss.Color("203")).Render(content)
	case *ast.Blockquote:
		return "│ " + strings.ReplaceAll(content, "\n", "\n│ ")
	case *ast.Link:
		return content + " (" + string(n.Destination) + ")"
	case *ast.Image:
		return content + " (" + string(n.Destination) + ")"
	default:
		return content
	}
}

func renderList(list *ast.List, source []byte) string {
	var lines []string
	number := list.Start
	for item := list.FirstChild(); item != nil; item = item.NextSibling() {
		prefix := "• "
		if list.IsOrdered() {
			prefix = strconv.Itoa(number) + ". "
			number++
		}
		lines = append(lines, prefix+strings.ReplaceAll(renderNode(item, source), "\n", "\n  "))
	}
	return strings.Join(lines, "\n")
}

// Code fences often omit a language. Highlight common SQL, Go, and
// configuration tokens without loading a language registry at startup.
var codeTokens = sync.OnceValue(func() *regexp.Regexp {
	return regexp.MustCompile(`(?im)--[^\n]*|//[^\n]*|#[^\n]*|/\*(?s:.*?)\*/|'(?:''|[^'])*'|"(?:\\.|[^"\\])*"|\b(?:[0-9]+(?:\.[0-9]+)?|` +
		`add|alter|as|begin|by|case|commit|const|create|database|default|delete|drop|else|end|false|for|` +
		`foreign|from|func|go|group|if|import|in|index|insert|into|is|join|key|limit|not|null|on|order|package|primary|` +
		`references|return|rollback|schema|select|set|struct|table|then|true|type|unique|update|values|var|view|when|where|with)\b`)
})

func highlightCode(code string) string {
	return codeTokens().ReplaceAllStringFunc(code, func(token string) string {
		color := accent
		switch token[0] {
		case '-', '/', '#':
			color = muted
		case '\'', '"':
			color = lipgloss.Color("114")
		default:
			if token[0] >= '0' && token[0] <= '9' {
				color = amber
			}
		}
		return lipgloss.NewStyle().Foreground(color).Render(token)
	})
}
