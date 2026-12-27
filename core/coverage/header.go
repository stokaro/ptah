package coverage

import (
	"iter"
	"strings"
)

// HeaderComments yields trimmed line-comment bodies before the first content.
// A leading UTF-8 BOM, whitespace and ordinary block comments are skipped.
// Common and owned coverage codecs share this boundary so text inside a
// declaration cannot become a directive.
func HeaderComments(document string) iter.Seq[string] {
	return func(yield func(string) bool) {
		rest := strings.TrimPrefix(document, "\ufeff")
		for {
			rest = strings.TrimSpace(rest)
			if strings.HasPrefix(rest, "/*") {
				if strings.HasPrefix(rest, "/*!") || strings.HasPrefix(rest, "/*M!") ||
					strings.HasPrefix(rest, "/*m!") {
					return // A MySQL or MariaDB executable comment is content.
				}
				var ok bool
				rest, ok = afterBlockComment(rest)
				if !ok {
					return
				}
				continue
			}
			line, next, _ := strings.Cut(rest, "\n")
			body, ok := commentBody(line)
			if !ok || !yield(body) {
				return
			}
			rest = next
		}
	}
}

// afterBlockComment skips a complete comment, including nested SQL comments.
func afterBlockComment(text string) (string, bool) {
	depth := 1
	for i := 2; i+1 < len(text); i++ {
		switch text[i : i+2] {
		case "/*":
			depth++
			i++
		case "*/":
			depth--
			if depth == 0 {
				return text[i+2:], true
			}
			i++
		}
	}
	return "", false
}
