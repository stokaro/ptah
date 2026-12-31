//go:build !js

package assist

import (
	"regexp"
	"strconv"
	"strings"
	"sync"

	"charm.land/lipgloss/v2"
	"github.com/charmbracelet/x/ansi"
	"github.com/yuin/goldmark/v2/ast"
	"github.com/yuin/goldmark/v2/parser"
)

// Render each complete block at its current width. The terminal keeps
// printed blocks in scrollback, so a resize only affects later blocks.
func renderAnswer(markdown string, width int) []string {
	if strings.TrimSpace(markdown) == "" {
		return nil
	}
	source := []byte(terminalText(markdown))
	doc := parser.New().Parse(source)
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
		value := n.Value.Str(source)
		if n.HardLineBreak() || n.SoftLineBreak() {
			return value + "\n"
		}
		return value
	case *ast.CodeSpan:
		return codeSpanStyle.Render(n.Value.Value(source))
	case *ast.AutoLink:
		return n.Label.Str(source)
	case *ast.RawHTML:
		return n.Value.Str(source)
	case *ast.HTMLBlock:
		return strings.TrimSuffix(n.Value.Str(source), "\n")
	case *ast.CodeBlock:
		return highlightCode(strings.TrimSuffix(n.Value.Str(source), "\n"))
	case *ast.List:
		return renderList(n, source)
	case *ast.ThematicBreak:
		return "───"
	default:
		return decorateNode(node, renderChildren(node, source), source)
	}
}

func renderChildren(node ast.Node, source []byte) string {
	var content strings.Builder
	for child := node.FirstChild(); child != nil; child = child.NextSibling() {
		if _, block := child.(ast.BlockNode); block && child.PreviousSibling() != nil {
			content.WriteByte('\n')
		}
		content.WriteString(renderNode(child, source))
	}
	return content.String()
}

var codeSpanStyle = lipgloss.NewStyle().Foreground(lipgloss.Color("203"))

func decorateNode(node ast.Node, content string, source []byte) string {
	style := lipgloss.NewStyle()
	switch n := node.(type) {
	case *ast.Heading:
		return style.Bold(true).Foreground(accent).Render(content)
	case *ast.Emphasis:
		return style.Italic(true).Render(content)
	case *ast.Strong:
		return style.Bold(true).Render(content)
	case *ast.Blockquote:
		return "│ " + strings.ReplaceAll(content, "\n", "\n│ ")
	case *ast.Link:
		return content + " (" + n.Destination.Str(source) + ")"
	case *ast.Image:
		return content + " (" + n.Destination.Str(source) + ")"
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
