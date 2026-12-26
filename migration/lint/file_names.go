package lint

import (
	"slices"
	"strings"

	"ptah.run/internal/lintkit"
)

// fileNames says where a file names what: the statements that may change an
// object each folded name means, and those that may change one no word of
// theirs names. It reads the file once, so a rule that asks it about every
// statement does not read the file for each.
type fileNames struct {
	// opaque are the indexes, in order, of the statements that may change an
	// object they do not name.
	opaque []int
	// first is the first statement that carries a name and may change what it
	// means, and last the last statement that carries it.
	first map[string]int
	last  map[string]int
}

// namesOf returns the names of file, read on the first call.
func namesOf(file *File) *fileNames {
	if file.names != nil {
		return file.names
	}
	names := &fileNames{first: make(map[string]int), last: make(map[string]int)}
	for i := range file.Statements {
		stmt := &file.Statements[i]
		quiet := changesNothingUnseen(stmt)
		if !quiet && hidesWhatItChanges(stmt) {
			names.opaque = append(names.opaque, i)
		}
		for _, word := range stmt.Words {
			if !lintkit.IdentLike(word) {
				continue
			}
			name := lintkit.NormalizeIdent(word)
			names.last[name] = i
			if _, named := names.first[name]; !named && !quiet {
				names.first[name] = i
			}
		}
	}
	file.names = names
	return names
}

// namedBefore reports whether a statement before index may have changed what
// the folded name means: it carries the name as a word.
func (n *fileNames) namedBefore(index int, name string) bool {
	first, named := n.first[name]
	return named && first < index
}

// namedAfter reports whether a statement after index carries the folded name.
func (n *fileNames) namedAfter(index int, name string) bool {
	last, named := n.last[name]
	return named && last > index
}

// opaqueBefore reports whether a statement before index, other than those
// transparent holds, may have changed an object it does not name.
func (n *fileNames) opaqueBefore(index int, transparent map[int]bool) bool {
	for _, at := range n.opaque {
		if at >= index {
			return false
		}
		if !transparent[at] {
			return true
		}
	}
	return false
}

// plainStatements are the leading words of statements whose effect on which
// tables exist their own words show.
var plainStatements = []string{"CREATE", "ALTER", "DROP", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "COMMENT", "GRANT", "REVOKE"}

// hidesWhatItChanges reports a statement that may change an object its words
// do not name: one that starts with a word outside [plainStatements], such as
// a CALL, a prepared statement or a SET that moves the search path, one of
// whose words only a part is known, and one of the plain statements that
// drops or moves what it does not name ([hidesItsEffect]).
func hidesWhatItChanges(stmt *Statement) bool {
	return len(stmt.Words) == 0 || stmt.partial || !slices.Contains(plainStatements, stmt.Words[0]) || hidesItsEffect(stmt.Words)
}

// changesNothingUnseen reports a statement that changes no object: a SELECT
// and the condition of a branch that call only functions known to read, and a
// statement that runs others ([carrier]) where all of it was read, since those
// others stand behind it and speak for themselves.
//
// The guard a plan writes ahead of the rebuild of a generated column is such a
// SELECT. Any other may call a function that changes a table out of sight.
func changesNothingUnseen(stmt *Statement) bool {
	if stmt.carrier != nil {
		return stmt.carrier.unread == "" && !lintkit.CallsUnknownFunction(stmt.carrier.expressions)
	}
	if len(stmt.Words) == 0 || stmt.partial {
		return false
	}
	switch stmt.Words[0] {
	case "SELECT", "WITH":
		return !lintkit.ContainsWord(stmt.Words, "INTO") && !lintkit.CallsUnknownFunction(stmt.Words) &&
			len(lintkit.RowsRemoved(stmt.Words, stmt.sourceWords, stmt.Canonical)) == 0 &&
			!slices.ContainsFunc(stmt.Words, func(word string) bool { return word == "UPDATE" || word == "INSERT" || word == "MERGE" })
	case "IF", "WHILE":
		return !lintkit.CallsUnknownFunction(stmt.Words)
	default:
		return false
	}
}

// hidesItsEffect reports a statement that leads with a plain word yet may
// drop or move a table, an index or a column without naming it: a DROP or an
// ALTER of a schema, of a database or of everything a role owns, and any
// statement that cascades, since a cascade drops what depends on the object
// it names, a column of a dropped type among it.
func hidesItsEffect(words []string) bool {
	if len(words) > 1 && (words[0] == "DROP" || words[0] == "ALTER") {
		switch strings.ToUpper(words[1]) {
		case "SCHEMA", "DATABASE", "OWNED":
			return true
		}
	}
	return slices.ContainsFunc(words, func(word string) bool { return strings.EqualFold(word, "CASCADE") })
}
