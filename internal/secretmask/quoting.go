package secretmask

import (
	"encoding/json"
	"slices"
	"strconv"
	"strings"
)

// quotings is each other spelling a text that quotes secret writes it in: a Go
// string of a `%q`, a JSON string, and an SQL literal that doubles a quote or
// a backslash. A password with a quote in it reaches an error as the program
// that printed it escaped it, and a search for its characters misses that. A
// secret with nothing to escape has none.
func quotings(secret string) []string {
	backslashed := strings.ReplaceAll(secret, `\`, `\\`)
	spelled := []string{
		strings.ReplaceAll(secret, `'`, `''`),
		backslashed,
		strings.ReplaceAll(backslashed, `'`, `\'`),
		strings.ReplaceAll(backslashed, `'`, `''`),
		insideQuotes(strconv.Quote(secret)),
	}
	if encoded, err := json.Marshal(secret); err == nil {
		inner := insideQuotes(string(encoded))
		spelled = append(spelled, inner, strings.ReplaceAll(inner, "/", `\/`), withoutHTMLEscapes(inner))
	}
	slices.Sort(spelled)
	return slices.DeleteFunc(slices.Compact(spelled), func(spelling string) bool { return spelling == secret })
}

// insideQuotes is a quoted string without the quote at each end.
func insideQuotes(quoted string) string {
	return quoted[1 : len(quoted)-1]
}

// withoutHTMLEscapes is inner, the inside of a JSON string encoding/json wrote,
// as an encoder writes it that leaves "<", ">" and "&" alone.
func withoutHTMLEscapes(inner string) string {
	return strings.NewReplacer(`\u003c`, "<", `\u003e`, ">", `\u0026`, "&").Replace(inner)
}
