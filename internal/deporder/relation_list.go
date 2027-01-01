package deporder

import "unicode/utf8"

// relationMarks returns, for each comma and opening parenthesis in the code of
// body, whether a name written right after it stands where SQL names a
// relation: after the comma of `FROM a x, b`, `FROM a JOIN b ON a.id = b.id, c`,
// `TRUNCATE a, b`, `INHERITS (a, b)` and `GRANT SELECT ON a, b`, and after the
// parenthesis of `FROM (a JOIN b ON ...)`, as PostgreSQL prints a join, of the
// same further along a FROM list, of `FROM ONLY (a)` and of `INHERITS (a)`. The
// other offsets are false.
//
// It reads the code once, from its start, with one [relationList] for each open
// parenthesis, so a long list costs no more than its length.
func relationMarks(body string, masks sqlMasks) []bool {
	marks := make([]bool, len(body))
	lists := []relationList{{}}
	previous := codeToken{at: -1}
	token, end := nextCode(body, masks, 0)
	for token.at >= 0 {
		next, nextEnd := nextCode(body, masks, end)
		list := &lists[len(lists)-1]
		switch {
		case token.mark == ';':
			*list = relationList{}
		case token.mark == ',':
			marks[token.at] = list.continues()
		case token.mark == '(':
			marks[token.at] = opensRelation(previous.word) || previous.at >= 0 && marks[previous.at]
			lists = append(lists, relationList{open: previous.word == "inherits"})
		case token.mark == ')' && len(lists) > 1:
			lists = lists[:len(lists)-1]
		case token.word == "" || partOfName(body, masks, previous, token.at, end):
		case opensName(previous.word) || previous.at >= 0 && marks[previous.at]:
			// `FROM policy, c`: a word where a relation is named is its name.
		default:
			list.read(token.word, previous.word, next)
		}
		previous, token, end = token, next, nextEnd
	}
	return marks
}

// partOfName reports whether the bare word from start to end is a part of a
// dotted name, as begin is in `a.begin` and policy in `policy.id`, and so no
// keyword. previous is the piece of code in front of it. A literal between a
// word and a dot joins neither: `FROM "a"."b"` holds two strings where a double
// quote opens one.
func partOfName(body string, masks sqlMasks, previous codeToken, start, end int) bool {
	dot := skipCodeSpace(body, masks, end)
	return dot < len(body) && isCodeDot(body, masks, dot) ||
		previous.mark == '.' && skipCodeSpace(body, masks, previous.at+1) == start
}

// opensName reports whether a word after word names a relation, whatever it
// spells. SELECT is no name in `FROM (SELECT a, b ...)`, and reading it as one
// changes nothing: no list is open at the level it starts.
func opensName(word string) bool {
	return word == "from" || word == "join" || word == "using" || word == "only"
}

// opensRelation reports whether a parenthesis after word holds a relation.
func opensRelation(word string) bool {
	switch word {
	case "from", "join", "only", "inherits":
		return true
	default:
		return false
	}
}

// relationList is what the words read so far at one level of parentheses say
// about a comma that follows them.
type relationList struct {
	// open reports that the last word to open a list opened one of relations.
	open bool
	// condition reports that an ON of a join was read since, so an operator
	// belongs to the join's condition and the list goes on after it.
	condition bool
	// expression reports that an operator outside a join's condition was read
	// since: `ALTER TABLE t ADD a int NOT NULL, ADD b int` lists no table.
	expression bool
	// grant reports a GRANT or a REVOKE whose ON was not read yet, which opens
	// the list of what the privileges are on.
	grant bool
}

// continues reports whether a comma here separates relations.
func (l *relationList) continues() bool {
	return l.open && !l.expression
}

// read takes the bare word that stands between previous, a word or empty, and
// next.
func (l *relationList) read(word, previous string, next codeToken) {
	switch {
	case expressionWord(word), word == "from" && previous == "distinct":
		l.expression = l.expression || !l.condition
	case word == "on" && l.grant:
		*l = relationList{open: true}
	case word == "on":
		l.condition = true
	case l.grant && privilegeVerb(word):
	case listOpener(word):
		*l = relationList{open: true}
	case word == "with" && (next.mark == '(' || next.word == "ordinality" || next.word == "time"):
		// The table hint and the WITH ORDINALITY of an item of FROM, and the
		// type `timestamp with time zone`.
	case word == "grant", word == "revoke":
		*l = relationList{grant: true}
	case word == "to" && l.condition && (previous == "similar" || intervalField(previous)):
		// The operator SIMILAR TO and the type `interval day to second`.
	case clauseWord(word):
		*l = relationList{}
	}
}

// intervalField reports whether word is a field of an interval type.
func intervalField(word string) bool {
	switch word {
	case "year", "month", "day", "hour", "minute":
		return true
	default:
		return false
	}
}

// expressionWord reports whether word is a word of an expression, which the
// condition of a join holds and a list of relations does not.
func expressionWord(word string) bool {
	switch word {
	case "and", "or", "not", "case", "when", "then", "else", "end":
		return true
	default:
		return false
	}
}

// listOpener reports whether word opens a comma-separated list of relations.
func listOpener(word string) bool {
	switch word {
	case "from", "using", "truncate", "lock", "table":
		return true
	default:
		return false
	}
}

// privilegeVerb reports whether word is a privilege of a GRANT or a REVOKE that
// elsewhere starts a statement.
func privilegeVerb(word string) bool {
	switch word {
	case "select", "insert", "update", "delete", "truncate":
		return true
	default:
		return false
	}
}

// clauseWord reports whether word opens something other than a list of
// relations, so a comma after it separates columns, values or conditions.
func clauseWord(word string) bool {
	switch word {
	case "select", "where", "group", "order", "by", "having", "limit", "offset", "set", "values",
		"returning", "window", "into", "union", "except", "intersect", "with", "create", "alter", "drop",
		"insert", "update", "delete", "policy", "to", "begin", "return", "perform", "check", "default":
		return true
	default:
		return false
	}
}

// nextCode returns the piece of code that starts at or after offset i of body,
// past white space, comments and literals, and the offset where it ends. It
// reads forward what [previousCode] reads back.
func nextCode(body string, masks sqlMasks, i int) (codeToken, int) {
	for i < len(body) && (!masks.code[i] || (!masks.quotedIdentifier[i] && isSpace(body[i]))) {
		i++
	}
	if i >= len(body) {
		return codeToken{at: -1}, len(body)
	}
	if masks.bracketNames && body[i] == '[' && !masks.quotedIdentifier[i] {
		_, end, _ := bracketPart(body, i)
		return codeToken{at: i}, end
	}
	if masks.quotedIdentifier[i] {
		end := i + 1
		for end < len(body) && masks.quotedIdentifier[end] && !masks.quoteOpen[end] {
			end++
		}
		return codeToken{at: i}, end
	}
	end := i
	for end < len(body) && masks.code[end] && !masks.quotedIdentifier[end] {
		r, size := utf8.DecodeRuneInString(body[end:])
		if !isNameRune(r) {
			break
		}
		end += size
	}
	if end == i {
		return codeToken{mark: body[i], at: i}, i + 1
	}
	return codeToken{word: body[i:end], at: i}, end
}
