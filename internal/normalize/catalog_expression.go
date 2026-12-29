package normalize

import "strings"

// CatalogExpression folds an expression into the spelling a catalog that
// reprints expressions shares with the declaration it was written from:
// identifier quotes (backticks and double quotes) and whitespace dropped,
// ASCII letters lowered, and a parenthesized name reduced to the name. A
// string, as quoting says where one opens and ends, is copied as written. So is
// a double-quoted name that no bare name spells, where quoting says that quotes
// keep its case: "V" and v are then two columns.
func CatalogExpression(expression string, quoting Quoting) string {
	var b strings.Builder
	for i := 0; i < len(expression); i++ {
		ch := expression[i]
		if quoting.OpensString(expression, i) {
			i = copyQuoted(&b, expression, i, quoting)
			continue
		}
		if ch == '"' && quoting.QuotedNamesKeepCase {
			end := quoting.QuotedEnd(expression, i)
			b.WriteString(foldedQuotedName(expression[i : end+1]))
			i = end
			continue
		}
		switch ch {
		case '`', '"', ' ', '\t', '\n', '\r':
			continue
		default:
			if ch >= 'A' && ch <= 'Z' {
				ch += 'a' - 'A'
			}
			b.WriteByte(ch)
		}
	}
	return collapseParenthesizedNames(b.String(), quoting)
}

// RenameFunction replaces each call of the function from in expression with a
// call of to, outside quoted text as quoting reads it: from followed by an
// opening parenthesis, where no identifier character comes before it. The
// names are matched as written, with no case folded.
func RenameFunction(expression, from, to string, quoting Quoting) string {
	from, to = from+"(", to+"("
	var b strings.Builder
	for i := 0; i < len(expression); i++ {
		if expression[i] == '\'' || expression[i] == '"' {
			i = copyQuoted(&b, expression, i, quoting)
			continue
		}
		if strings.HasPrefix(expression[i:], from) && (i == 0 || !isIdentifierByte(expression[i-1])) {
			b.WriteString(to)
			i += len(from) - 1
			continue
		}
		b.WriteByte(expression[i])
	}
	return b.String()
}

// copyQuoted copies the quoted text that opens at value[start] and returns the
// position of its closing quote, or of the last byte when it is not closed.
func copyQuoted(b *strings.Builder, value string, start int, quoting Quoting) int {
	end := quoting.QuotedEnd(value, start)
	b.WriteString(value[start : end+1])
	return end
}

// collapseParenthesizedNames removes the parentheses around a bare name, as in
// `(a)+1`, until none is left. Parentheses after a name are a call's and stay.
func collapseParenthesizedNames(expression string, quoting Quoting) string {
	for {
		next, changed := collapseOneParenthesizedName(expression, quoting)
		if !changed {
			return expression
		}
		expression = next
	}
}

func collapseOneParenthesizedName(expression string, quoting Quoting) (string, bool) {
	for start := 0; start < len(expression); start++ {
		if quoting.OpensString(expression, start) || expression[start] == '"' {
			start = quoting.QuotedEnd(expression, start)
			continue
		}
		if expression[start] != '(' {
			continue
		}
		if start > 0 && isNameExpression(expression[start-1:start]) {
			continue
		}
		end := strings.IndexByte(expression[start+1:], ')')
		if end < 0 {
			return expression, false
		}
		end += start + 1
		inner := expression[start+1 : end]
		if !isNameExpression(inner) && !isQuotedName(inner) {
			continue
		}
		return expression[:start] + inner + expression[end+1:], true
	}
	return expression, false
}

// isNameExpression reports whether expression is a name, qualified or not:
// letters, digits, underscores and dots only.
func isNameExpression(expression string) bool {
	if expression == "" {
		return false
	}
	for i := 0; i < len(expression); i++ {
		ch := expression[i]
		if ch != '_' && ch != '.' &&
			(ch < '0' || ch > '9') &&
			(ch < 'a' || ch > 'z') &&
			(ch < 'A' || ch > 'Z') {
			return false
		}
	}
	return true
}

// isIdentifierByte reports whether ch can be part of an unquoted identifier.
func isIdentifierByte(ch byte) bool {
	return ch == '_' ||
		(ch >= '0' && ch <= '9') ||
		(ch >= 'A' && ch <= 'Z') ||
		(ch >= 'a' && ch <= 'z')
}

// foldedQuotedName is a name in double quotes, on a server whose bare names
// fold to lower case: without the quotes where the bare name is the same one,
// and as written otherwise.
func foldedQuotedName(quoted string) string {
	if !isQuotedName(quoted) {
		return quoted
	}
	name := quoted[1 : len(quoted)-1]
	if isIdentifier(name) && strings.ToLower(name) == name {
		return name
	}
	return quoted
}

// isQuotedName reports whether text is one name in double quotes.
func isQuotedName(text string) bool {
	if len(text) < 3 || text[0] != '"' {
		return false
	}
	end, closed := (Quoting{}).ClosingQuote(text, 0)
	return closed && end == len(text)-1
}
