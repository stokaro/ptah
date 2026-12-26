package secretmask

import (
	"encoding/json"
	"slices"
	"strconv"
	"strings"
)

// quotings is each other spelling a text that quotes secret writes it in: an
// SQL literal that doubles a quote or a backslash, a Go string of a `%q`, a JSON
// string, and one inside the other. A statement that failed holds the literal,
// an error quotes the statement, and a JSON document quotes the error. A search
// for the characters of the password misses each of them. A secret with nothing
// to escape has none.
func quotings(secret string) []string {
	backslashed := strings.ReplaceAll(secret, `\`, `\\`)
	spelled := []string{
		secret,
		strings.ReplaceAll(secret, `'`, `''`),
		strings.ReplaceAll(secret, `"`, `""`),
		backslashed,
		strings.ReplaceAll(backslashed, `'`, `\'`),
		strings.ReplaceAll(backslashed, `'`, `''`),
		strings.ReplaceAll(backslashed, `"`, `\"`),
	}
	// Once for the text that quotes the literal and once for what quotes the text.
	for range 2 {
		for _, spelling := range spelled {
			spelled = append(spelled, programSpellings(spelling)...)
		}
		slices.Sort(spelled)
		spelled = slices.Compact(spelled)
	}
	return slices.DeleteFunc(spelled, func(spelling string) bool { return spelling == secret })
}

// programSpellings is text inside the quotes of a Go string and of a JSON
// string, as the encoders in use write one.
func programSpellings(text string) []string {
	spelled := []string{insideQuotes(strconv.Quote(text))}
	if encoded, err := json.Marshal(text); err == nil {
		inner := insideQuotes(string(encoded))
		spelled = append(spelled, inner, strings.ReplaceAll(inner, "/", `\/`), withoutHTMLEscapes(inner))
	}
	return spelled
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
