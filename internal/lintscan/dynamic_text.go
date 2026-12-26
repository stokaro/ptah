package lintscan

import (
	"strconv"
	"strings"

	"ptah.run/internal/lexer"
)

// unknownPart stands for a part of a statement that only the run knows.
const unknownPart = "_"

// UnknownName reports the name of an object that a statement with parts only
// the run knows ([CarriedStatement.Partial]) spells no character of.
func UnknownName(name string) bool { return strings.Trim(name, unknownPart) == "" }

// dynamic reads the text a statement runs, which stands behind the token at
// start and before the one at end. The text is SQL, not the language of the
// block, and may hold several statements. The clauses after the text, such as
// INTO and USING, belong to the statement that runs it.
func (r *blockReader) dynamic(start, end int) {
	last := start + 1
	for ; last < end; last++ {
		if closer := r.closing(last, end); closer > 0 {
			last = closer
			continue
		}
		if r.tokens[last].kind == tokSemicolon || r.wordAt(last, "INTO") || r.wordAt(last, "USING") ||
			r.wordAt(last, "BULK") || r.wordAt(last, "RETURNING") {
			break
		}
	}
	text, whole := r.spelledText(start+1, min(last, end))
	if !whole {
		r.unread(unreadDynamicSQL)
	}
	if !UnknownName(text) {
		r.add(start, Split(text, r.mode), !whole)
	}
}

// spelledText is the text of the string expression from the token at start to
// the one before end: a literal, literals and other operands joined with ||,
// or a function of literals. [unknownPart] stands for an operand the text does
// not spell, and whole is false where the text has one.
func (r *blockReader) spelledText(start, end int) (text string, whole bool) {
	for start < end && r.closing(start, end) == end-1 {
		start, end = start+1, end-1
	}
	return r.joined(start, end, "||")
}

// joined is the text of the operands between separator from the token at start
// to the one before end.
func (r *blockReader) joined(start, end int, separator string) (text string, whole bool) {
	var b strings.Builder
	whole = true
	for start < end {
		operand := r.operandEnd(start, end, separator)
		part, known := r.operandText(start, operand)
		b.WriteString(part)
		whole = whole && known
		start = r.past(operand, len(separator))
	}
	return b.String(), whole
}

// operandEnd is the index of the next separator outside parentheses, or end.
func (r *blockReader) operandEnd(start, end int, separator string) int {
	for at := start; at < end; at++ {
		if closer := r.closing(at, end); closer > 0 {
			at = closer
			continue
		}
		if r.symbolAt(at, separator) {
			return at
		}
	}
	return end
}

// operandText is the text of one operand of a string expression.
func (r *blockReader) operandText(start, end int) (text string, known bool) {
	switch {
	case start >= end:
		return "", true
	case r.closing(start, end) == end-1:
		return r.spelledText(start, end)
	case r.closing(start+1, end) == end-1:
		return r.functionText(start, end)
	case start+1 == end || r.symbolAt(start+1, "::"):
		return r.literalText(start)
	}
	return unknownPart, false
}

// literalText is the text of the string literal at the token at index.
func (r *blockReader) literalText(index int) (string, bool) {
	token := r.tokens[index]
	quoted := r.doubleQuoted && token.kind == tokQuotedIdent && strings.HasPrefix(token.text, `"`)
	if token.kind != tokString && !quoted {
		return unknownPart, false
	}
	if value, ok := lexer.StringValue(token.text, r.mode.lexical); ok {
		return value, true
	}
	return unknownPart, false
}

// functionText is the text a call builds, where the token at start names the
// function and its parenthesis closes before end.
func (r *blockReader) functionText(start, end int) (string, bool) {
	first, last := start+2, end-1
	switch r.tokens[start].upper() {
	case "FORMAT":
		pattern := r.operandEnd(first, last, ",")
		text, known := r.operandText(first, pattern)
		if !known {
			return unknownPart, false
		}
		return formattedText(text, r.arguments(r.past(pattern, 1), last))
	case "CONCAT":
		return r.joined(first, last, ",")
	case "QUOTE_IDENT":
		if text, known := r.operandText(first, last); known {
			return quotedName(text), true
		}
	case "QUOTE_LITERAL":
		if text, known := r.operandText(first, last); known {
			return quotedText(text), true
		}
	}
	return unknownPart, false
}

// formatArgument is one argument of a format.
type formatArgument struct {
	text  string
	known bool
}

// arguments are the comma-separated arguments from the token at start to the
// one before end.
func (r *blockReader) arguments(start, end int) []formatArgument {
	var arguments []formatArgument
	for start < end {
		operand := r.operandEnd(start, end, ",")
		text, known := r.spelledText(start, operand)
		arguments = append(arguments, formatArgument{text: text, known: known})
		start = r.past(operand, 1)
	}
	return arguments
}

// formattedText is the text PostgreSQL's format builds from pattern and
// arguments. A placeholder is a percent sign, a position with a dollar sign,
// flags and a width that may each be left out, and s, I or L. %I writes the
// argument as a name, %L as a literal, and %% is a percent sign. The text has
// [unknownPart] for an argument that is not known.
func formattedText(pattern string, arguments []formatArgument) (text string, whole bool) {
	var b strings.Builder
	whole = true
	next := 0
	for {
		before, after, found := strings.Cut(pattern, "%")
		b.WriteString(before)
		if !found {
			return b.String(), whole
		}
		conversion := strings.TrimLeft(after, "0123456789$-*")
		if conversion == "" {
			return b.String(), whole
		}
		pattern = conversion[1:]
		if conversion[0] == '%' {
			b.WriteByte('%')
			continue
		}
		options := after[:len(after)-len(conversion)]
		if position, _, positioned := strings.Cut(options, "$"); positioned {
			next, _ = strconv.Atoi(position)
			next--
		}
		argument := formatArgument{text: unknownPart}
		// A width that an argument gives moves the arguments on.
		if next >= 0 && next < len(arguments) && !strings.Contains(options, "*") {
			argument = arguments[next]
		}
		next++
		whole = whole && argument.known
		switch {
		case conversion[0] == 'L':
			b.WriteString(quotedText(argument.text))
		case conversion[0] == 'I' && argument.known:
			b.WriteString(quotedName(argument.text))
		default:
			b.WriteString(argument.text)
		}
	}
}

// quotedName writes name as PostgreSQL's quote_ident does: as it stands where
// it is a plain lower-case name, and in double quotes otherwise.
func quotedName(name string) string {
	plain := name != "" && strings.IndexFunc(name, func(r rune) bool {
		return r != '_' && (r < 'a' || r > 'z') && (r < '0' || r > '9')
	}) < 0 && (name[0] < '0' || name[0] > '9')
	if plain {
		return name
	}
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// quotedText writes text as a string literal.
func quotedText(text string) string {
	return "'" + strings.ReplaceAll(text, "'", "''") + "'"
}
