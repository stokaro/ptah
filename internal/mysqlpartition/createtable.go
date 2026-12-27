package mysqlpartition

import (
	"errors"
	"fmt"
	"strings"

	"ptah.run/core/ptaherr"
	"ptah.run/dialect/mysql/mysqlschema"
)

// FromCreateTable reads the partitioning of the table SHOW CREATE TABLE
// printed as ddl, through [ParseForEngine] with the ENGINE the table options
// state, so a read refuses exactly the forms a declaration is refused for.
// It reports false for a table without PARTITION BY.
//
// The catalog cannot be read for this. information_schema.PARTITIONS reports
// no partition option other than a comment and no KEY ALGORITHM, and MariaDB
// reports the DEFAULT partition of a LIST table with a bound: 0 for LIST, and
// MAXVALUE for LIST COLUMNS, measured on 11.8. SHOW CREATE TABLE prints each
// form the table holds.
//
// The server prints the clause in its own version guards, `/*!50100
// PARTITION BY ... */`, and MySQL 8.4 splits one around `ALGORITHM = 1` with a
// guard of its own. The server printed them for itself, so every guard is
// read as its contents.
func FromCreateTable(ddl string) (mysqlschema.Partitioning, bool, error) {
	text := unguarded(ddl)
	body := tableBodyEnd(text)
	if body < 0 {
		return mysqlschema.Partitioning{}, false, errors.New("SHOW CREATE TABLE has no complete table body")
	}
	engine, clause, found := tableOptions(text[body:])
	if !found {
		return mysqlschema.Partitioning{}, false, nil
	}
	p, err := ParseForEngine(clause, engine)
	if err != nil {
		return mysqlschema.Partitioning{}, true, err
	}
	return p, true, nil
}

// unguarded returns ddl with the opening and the closing of every version
// guard, `/*!` or MariaDB's `/*M!` and the version after it, replaced by
// spaces, so the text inside a guard reads as if it stood bare. Quoted text is
// kept as it is.
func unguarded(ddl string) string {
	b := []byte(ddl)
	depth := 0
	for i := 0; i < len(b); {
		rest := ddl[i:]
		switch {
		case b[i] == '\'' || b[i] == '"' || b[i] == '`':
			i = quotedEnd(ddl, i)
		case strings.HasPrefix(rest, "/*!") || strings.HasPrefix(rest, "/*M!"):
			end := i + strings.IndexByte(rest, '!') + 1
			for end < len(b) && b[end] >= '0' && b[end] <= '9' {
				end++
			}
			blank(b, i, end)
			depth++
			i = end
		case depth > 0 && strings.HasPrefix(rest, "*/"):
			blank(b, i, i+2)
			depth--
			i += 2
		default:
			i++
		}
	}
	return string(b)
}

func blank(b []byte, from, to int) {
	for i := from; i < to; i++ {
		if b[i] != '\n' && b[i] != '\r' {
			b[i] = ' '
		}
	}
}

// tableBodyEnd returns the position after the parenthesis that closes the
// table body, -1 where none does.
func tableBodyEnd(text string) int {
	depth := 0
	for i := 0; i < len(text); {
		switch text[i] {
		case '\'', '"', '`':
			i = quotedEnd(text, i)
			continue
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return i + 1
			}
		}
		i++
	}
	return -1
}

// tableOptions reads the table options SHOW CREATE TABLE prints after the
// table body: the ENGINE they state, and the partitioning clause from its
// PARTITION BY to the end, if there is one.
func tableOptions(text string) (engine, clause string, found bool) {
	s := &scanner{text: text}
	for s.skip() < len(s.text) {
		start := s.pos
		switch c := s.text[s.pos]; {
		case c == '\'' || c == '"' || c == '`':
			s.pos = quotedEnd(s.text, s.pos)
			continue
		case !isWordByte(c):
			s.pos++
			continue
		}
		switch word := strings.ToUpper(s.word()); {
		case word == "PARTITION" && s.peekWords("BY"):
			return engine, s.text[start:], true
		case word == "ENGINE":
			if s.skip() < len(s.text) && s.text[s.pos] == '=' {
				s.pos++
			}
			engine = s.token()
		}
	}
	return engine, "", false
}

// RefusedForm returns the form a refusal of [Parse], [ParseForEngine] or
// [FromCreateTable] names, as "SUBPARTITION BY", and whether err is such a
// refusal rather than a clause no server takes.
func RefusedForm(err error) (string, bool) {
	refusal, ok := errors.AsType[*refusalError](err)
	if !ok {
		return "", false
	}
	return refusal.subject, true
}

// refusalError is the error [Refusal] returns, which keeps the form it names.
type refusalError struct{ subject string }

func (e *refusalError) Error() string {
	return fmt.Sprintf("%s: %s: %s", ptaherr.ErrUnsupportedFeature, e.subject, NotModeled)
}

func (e *refusalError) Unwrap() error { return ptaherr.ErrUnsupportedFeature }
