package compare

import (
	"strings"

	"ptah.run/internal/lexer"
)

// ViewSession is the session that applies a plan, as
// [config.CompareOptions.ConnectionCharacterSet] and
// [config.CompareOptions.ConnectionCollation] state it. The zero value is a
// session nobody read.
type ViewSession struct {
	CharacterSet string
	Collation    string
}

// castSession is what a session names in a CAST to CHAR that names no
// character set: its character set, and BINARY after it where the dialect
// writes a binary collation that way
// ([descriptor.Comparison.ViewCastBinaryCollation]). The zero value names
// nothing.
type castSession struct {
	charset string
	binary  bool
}

// castSessionOf is what session names in a CAST to CHAR on dialect. MariaDB
// 12.3 writes BINARY under utf8mb4_bin and utf8mb4_nopad_bin alike, and under
// no collation whose name does not end in _bin.
func castSessionOf(dialect string, session ViewSession) castSession {
	charset := strings.ToLower(session.CharacterSet)
	binary := charset != "" && comparisonOf(dialect).ViewCastBinaryCollation && strings.HasSuffix(strings.ToLower(session.Collation), "_bin")
	return castSession{charset: charset, binary: binary}
}

// names reports whether the tokens from index to before closing are what the
// session names: its character set, and BINARY where it adds one.
func (c castSession) names(tokens []lexer.Token, index, closing int) bool {
	if c.charset == "" || !isWord(tokens, index, c.charset) {
		return false
	}
	if c.binary {
		return isWord(tokens, index+1, "binary") && index+2 == closing
	}
	return index+1 == closing
}

// foldViewCalls reads the calls of a lowered view body whose arguments a
// server that rewrites expressions stores in a spelling of its own, where
// dialect's descriptor states
// [descriptor.Comparison.ViewExpressionsRewritten]; any other dialect gets
// body unchanged. MySQL 26.10 and MariaDB 12.3 store each the same way:
//
//   - SUBSTRING(s FROM 2 FOR 3), SUBSTRING(s, 2, 3) and MID(s, 2, 3) as
//     substr(s,2,3);
//   - POSITION('a' IN s) as locate('a',s);
//   - CONVERT(d, CHAR) as cast(d as char), with the character set of the
//     session that creates the view named: cast(d as char charset utf8mb4)
//     on a session in utf8mb4 and charset latin1 on one in latin1, and on
//     MariaDB `charset latin1 binary` under latin1_bin. A CAST to CHAR is
//     read without what cast names, the session that applies the plan, and
//     CHARACTER SET is read as CHARSET. With no session read, a stored
//     character set is never read away: the plan's session could store
//     another one.
//
// The FROM of EXTRACT(YEAR FROM d) and of TRIM(LEADING 'x' FROM s), which
// both servers keep, is read as a comma, as the FROM of SUBSTRING is: read as
// the FROM of a query, `extract(year from t.d)` names a relation t.d, and the
// qualifier the server adds to the column is never taken off.
//
// It runs before the qualifiers are read, on both bodies.
func foldViewCalls(body, dialect string, cast castSession) string {
	if !comparisonOf(dialect).ViewExpressionsRewritten {
		return body
	}
	body = viewClauseSpellings(body, dialect)
	for range len(body) {
		edits := callPassEdits(viewTokens(body, dialect), cast)
		if len(edits) == 0 {
			break
		}
		body = applyEdits(body, edits)
	}
	return body
}

// callPassEdits answers the edits of one pass of [foldViewCalls] over the
// tokens of a body: those of each call written in another spelling than the
// stored one, where they touch no edit of a call before it. A call whose
// edits do waits for the next pass, as in [expressionEdits].
func callPassEdits(tokens []lexer.Token, cast castSession) []bodyEdit {
	var taken []bodyEdit
	for i := range tokens {
		if !isOperator(tokens, i+1, "(") || isOperator(tokens, i-1, ".") || isWord(tokens, i-1, "as") {
			continue
		}
		closing := matchingParenthesis(tokens, i+1)
		if closing < 0 {
			continue
		}
		if edits := callEdits(tokens, i, closing, cast); len(edits) > 0 {
			taken = takeEdits(taken, edits)
		}
	}
	return taken
}

// callEdits answers the edits that write the call whose name is at index and
// whose argument list closes at closing in its stored spelling, none where it
// is written so.
func callEdits(tokens []lexer.Token, index, closing int, cast castSession) []bodyEdit {
	rename := func(name string) bodyEdit {
		return bodyEdit{start: tokens[index].Start, end: tokens[index].End, text: name}
	}
	switch {
	case isWord(tokens, index, "date"):
		return []bodyEdit{rename("cast"), {start: tokens[closing].Start, end: tokens[closing].Start, text: " as date"}}
	case isWord(tokens, index, "group_concat"):
		return groupConcatDefaults(tokens, index+1, closing)
	case isWord(tokens, index, "substring", "mid"):
		return []bodyEdit{rename("substr")}
	case isWord(tokens, index, "substr", "extract", "trim"):
		return wordsAsCommas(tokens, index+1, closing, "from", "for")
	case isWord(tokens, index, "position"):
		edits := wordsAsCommas(tokens, index+1, closing, "in")
		if len(edits) == 0 {
			return nil
		}
		return append(edits, rename("locate"))
	case isWord(tokens, index, "convert"):
		comma := atLevel(tokens, index+1, closing, func(i int) bool { return isOperator(tokens, i, ",") })
		if comma < 0 || !isWord(tokens, comma+1, "char") {
			return nil
		}
		return []bodyEdit{rename("cast"), {start: tokens[comma].Start, end: tokens[comma].End, text: " as "}}
	case isWord(tokens, index, "cast"):
		return castCharacterSet(tokens, index+1, closing, cast)
	}
	return nil
}

// wordsAsCommas answers the edits that write each of words at the level of
// the parentheses at open and closing as a comma.
func wordsAsCommas(tokens []lexer.Token, open, closing int, words ...string) []bodyEdit {
	var edits []bodyEdit
	depth := 0
	for i := open + 1; i < closing; i++ {
		switch {
		case isOperator(tokens, i, "("):
			depth++
		case isOperator(tokens, i, ")"):
			depth--
		case depth == 0 && isWord(tokens, i, words...):
			edits = append(edits, bodyEdit{start: tokens[i].Start, end: tokens[i].End, text: ","})
		}
	}
	return edits
}

// atLevel is the index of the first token at the level of the parentheses at
// open and closing that match reports, or -1.
func atLevel(tokens []lexer.Token, open, closing int, match func(int) bool) int {
	depth := 0
	for i := open + 1; i < closing; i++ {
		switch {
		case isOperator(tokens, i, "("):
			depth++
		case isOperator(tokens, i, ")"):
			depth--
		case depth == 0 && match(i):
			return i
		}
	}
	return -1
}

// castCharacterSet answers the edits that write the CAST to CHAR whose
// argument list opens at open as the server stores it: CHARACTER SET as
// CHARSET, and what cast names left out.
func castCharacterSet(tokens []lexer.Token, open, closing int, cast castSession) []bodyEdit {
	as := atLevel(tokens, open, closing, func(i int) bool { return isWord(tokens, i, "as") })
	if as < 0 || !isWord(tokens, as+1, "char") {
		return nil
	}
	set := as + 2
	if isOperator(tokens, set, "(") {
		set = matchingParenthesis(tokens, set) + 1
	}
	switch {
	case set <= 0:
		return nil
	case isWord(tokens, set, "character") && isWord(tokens, set+1, "set"):
		return []bodyEdit{{start: tokens[set].Start, end: tokens[set+1].End, text: "charset"}}
	case isWord(tokens, set, "charset") && cast.names(tokens, set+1, closing):
		return []bodyEdit{{start: tokens[set-1].End, end: tokens[closing-1].End, text: ""}}
	}
	return nil
}

// A missing separator and an omitted sort direction have the same meaning
// as the defaults MySQL writes into GROUP_CONCAT.
func groupConcatDefaults(tokens []lexer.Token, open, closing int) []bodyEdit {
	var edits []bodyEdit
	if closing > open+2 && isWord(tokens, closing-2, "separator") && tokens[closing-1].Value == "','" {
		edits = append(edits, bodyEdit{start: tokens[closing-3].End, end: tokens[closing-1].End})
		closing -= 2
	}
	order := atLevel(tokens, open, closing, func(i int) bool { return isWord(tokens, i, "order") && isWord(tokens, i+1, "by") })
	if order >= 0 && isWord(tokens, closing-1, "asc") {
		edits = append(edits, bodyEdit{start: tokens[closing-2].End, end: tokens[closing-1].End})
	}
	return edits
}

func viewClauseSpellings(body, dialect string) string {
	tokens := viewTokens(body, dialect)
	var edits []bodyEdit
	for i, tok := range tokens {
		switch {
		case isWord(tokens, i, "limit") && i+3 < len(tokens) && isWord(tokens, i+2, "offset") && isDigits(tokens[i+1].Value) && isDigits(tokens[i+3].Value):
			edits = append(edits, bodyEdit{start: tokens[i+1].Start, end: tokens[i+3].End, text: tokens[i+3].Value + "," + tokens[i+1].Value})
		case isWord(tokens, i, "exists") && isOperator(tokens, i+1, "("):
			edits = append(edits, bodyEdit{start: tok.End, end: tokens[i+1].Start})
		case isWord(tokens, i, "date", "time", "timestamp") && i+1 < len(tokens) && tokens[i+1].Type == lexer.TokenString:
			edits = append(edits, bodyEdit{start: tok.End, end: tokens[i+1].Start, text: " "})
		case isWord(tokens, i, "where", "having", "on"):
			if edit, ok := bareViewPredicate(body, tokens, i+1); ok {
				edits = append(edits, edit)
			}
		}
	}
	for _, item := range selectExpressions(tokens) {
		if item.alias < 0 && implicitViewAlias(tokens, item.start, item.end) {
			edits = append(edits, bodyEdit{start: tokens[item.end-2].End, end: tokens[item.end-1].Start, text: " as "})
		}
	}
	return applyEdits(body, edits)
}

// Only a column or a complete call followed by a separate name can
// supply an implicit alias here. The last operand of a + b must stay.
func implicitViewAlias(tokens []lexer.Token, start, end int) bool {
	if end-start < 2 || !isName(tokens, end-1) || tokens[end-2].End == tokens[end-1].Start || !bareWord.MatchString(tokens[end-1].Value) {
		return false
	}
	if isWord(tokens, start, "not", "binary", "interval", "distinct", "all", "case") || !isName(tokens, start) {
		return false
	}
	if isOperator(tokens, start+1, "(") && matchingParenthesis(tokens, start+1) == end-2 {
		return true
	}
	return end == start+2 || end == start+4 && isOperator(tokens, start+1, ".") && isName(tokens, start+2)
}

// MySQL tests a bare column for nonzero in a condition. Keep a value
// expression such as SELECT active separate from SELECT 0 <> active.
func bareViewPredicate(body string, tokens []lexer.Token, start int) (bodyEdit, bool) {
	if !isName(tokens, start) || isWord(tokens, start, "true", "false", "null", "not") || !bareWord.MatchString(tokens[start].Value) {
		return bodyEdit{}, false
	}
	end := start + 1
	if isOperator(tokens, end, ".") && isName(tokens, end+1) {
		end += 2
	}
	isTruthTest := isWord(tokens, end, "is") && isWord(tokens, end+1, "true", "false")
	if !endsCondition(tokens, end) && !isTruthTest {
		return bodyEdit{}, false
	}
	from, to := tokens[start].Start, tokens[end-1].End
	return bodyEdit{start: from, end: to, text: "(0 <> " + body[from:to] + ")"}, true
}
