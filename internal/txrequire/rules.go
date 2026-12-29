package txrequire

import (
	"slices"
	"strings"

	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/descriptortable"
	"ptah.run/internal/sqlident"
)

// concurrentIndex reports CREATE INDEX CONCURRENTLY or DROP INDEX
// CONCURRENTLY, which PostgreSQL refuses inside a transaction block
// unconditionally -- measured `ERROR: CREATE INDEX CONCURRENTLY cannot run
// inside a transaction block (25001)`.
func concurrentIndex(words []string) bool {
	if hasPrefixWords(words, "CREATE", "INDEX") ||
		hasPrefixWords(words, "CREATE", "UNIQUE", "INDEX") ||
		hasPrefixWords(words, "DROP", "INDEX") {
		return containsWord(words, "CONCURRENTLY")
	}
	return false
}

// refusedStatement reports the statement the dialect's descriptor states it
// refuses inside a transaction block, if words are one: they begin with its
// StartsWith and, where it names keywords, hold one of them after.
func refusedStatement(dialect string, words []string) (descriptor.TransactionRefusal, bool) {
	for _, refusal := range refusedInTransaction.Get(dialect) {
		if !hasPrefixWords(words, refusal.StartsWith...) {
			continue
		}
		rest := words[len(refusal.StartsWith):]
		if hasPrefixWords(words, "CREATE", "SUBSCRIPTION") && subscriptionWithoutSlot(rest) {
			continue
		}
		if hasPrefixWords(words, "ALTER", "TABLE") && !detachesPartitionConcurrently(rest) {
			continue
		}
		if len(refusal.Keywords) == 0 || slices.ContainsFunc(refusal.Keywords, func(keyword string) bool { return containsWord(rest, keyword) }) {
			return refusal, true
		}
	}
	return descriptor.TransactionRefusal{}, false
}

// refusedInTransaction holds the statements each dialect's descriptor states
// it refuses inside a transaction block.
var refusedInTransaction = descriptortable.New(func(described descriptor.Dialect) []descriptor.TransactionRefusal {
	return described.Migration.RefusedInTransaction
})

// typeName is the type a CREATE TYPE or ALTER TYPE statement names. written is
// the name as the statement spells it.
type typeName struct {
	schema, name string
	written      string
}

// typeNameOf reads the name after the two keywords a statement on a type
// begins with, and returns how many words it takes. The name has one part or
// two: in `ALTER TYPE "public"."mood"` the type is mood, and public is its
// schema.
func typeNameOf(sourceWords []string) (name typeName, words int) {
	const first = 2
	if len(sourceWords) <= first {
		return typeName{}, 0
	}
	if len(sourceWords) > first+2 && sourceWords[first+1] == "." {
		return typeName{
			schema:  storedName(sourceWords[first]),
			name:    storedName(sourceWords[first+2]),
			written: strings.Join(sourceWords[first:first+3], ""),
		}, 3
	}
	return typeName{name: storedName(sourceWords[first]), written: sourceWords[first]}, 1
}

// storedName is a name part as the server stores it: a quoted part without its
// quotes, and a bare one in lower case.
func storedName(word string) string {
	if isQuoted(word) {
		return sqlident.UnquoteDoubleQuoted(word)
	}
	return strings.ToLower(word)
}

// names reports whether two names may be one type. A name without a schema is
// found along the search path, so it may name the type of that name in any
// schema.
func (t typeName) names(other typeName) bool {
	return t.name == other.name && (t.schema == other.schema || t.schema == "" || other.schema == "")
}

// createdType names the type a CREATE TYPE statement creates.
//
// It is the exception that keeps a valid workflow working: a value added to a
// type created in the SAME transaction is usable immediately, so a file that
// creates its enum and then uses a new value needs no autocommit. A file that
// creates mood and adds to public.mood is read as one that adds to its own
// type: refusing it would stop a file the server runs, and the server refuses
// the other reading itself.
//
// It does not check that the type is an enum, because a non-enum registration
// cannot mask a finding: a value can only be added to an enum, so an
// `ALTER TYPE ... ADD VALUE` against a composite fails on its own before any
// of this matters. Requiring the ENUM keyword would be a branch no valid SQL
// can reach.
func createdType(words, sourceWords []string) (typeName, bool) {
	if !hasPrefixWords(words, "CREATE", "TYPE") {
		return typeName{}, false
	}
	name, read := typeNameOf(sourceWords)
	return name, read > 0
}

// recordAddedEnumValue records the values an ALTER TYPE ... ADD VALUE
// statement adds to a type this file did not create.
//
// A value added to a type the file created is not recorded, because using it
// in the same transaction is allowed.
func recordAddedEnumValue(words, sourceWords []string, created []typeName, pending map[string]string) {
	if !hasPrefixWords(words, "ALTER", "TYPE") {
		return
	}
	altered, read := typeNameOf(sourceWords)
	if read == 0 || slices.ContainsFunc(created, altered.names) {
		return
	}
	for index := 2 + read; index+1 < len(words); index++ {
		if words[index] != "VALUE" {
			continue
		}
		value := words[index+1]
		if value == "IF" {
			// ADD VALUE IF NOT EXISTS 'x'
			if index+4 < len(words) {
				value = words[index+4]
			}
		}
		if isStringLiteral(value) {
			pending[value] = altered.written
		}
	}
}

// usesPendingValue reports whether a statement mentions a value this file has
// already added to a pre-existing enum type.
//
// The match is on the quoted LITERAL rather than on the type name, because
// that is what PostgreSQL refuses: the value, not the type. The literal keeps
// its quotes through tokenization, so a bare identifier of the same spelling
// cannot match it.
//
// Another ALTER TYPE is not a use, and that is measured rather than assumed:
// `BEGIN; ALTER TYPE af ADD VALUE 'great'; ALTER TYPE af ADD VALUE 'grand'
// AFTER 'great'; COMMIT;` is accepted on PostgreSQL 18.4, and the ordering
// takes effect. Positioning a new value against one added moments earlier is
// exactly the shape that would otherwise be read as a use.
func usesPendingValue(words []string, pending map[string]string) bool {
	if len(pending) == 0 {
		return false
	}
	// Adding another value to the same type is not a use of the first.
	if hasPrefixWords(words, "ALTER", "TYPE") {
		return false
	}
	for _, word := range words {
		if _, ok := pending[word]; ok {
			return true
		}
	}
	return false
}

func isStringLiteral(word string) bool {
	return len(word) >= 2 && word[0] == '\''
}

func detachesPartitionConcurrently(words []string) bool {
	for i := range words {
		if hasPrefixWords(words[i:], "DETACH", "PARTITION") && containsWord(words[i+2:], "CONCURRENTLY") {
			return true
		}
	}
	return false
}

// A subscription can run inside a transaction when it does not create
// a remote replication slot. Disabling the connection implies that too.
func subscriptionWithoutSlot(words []string) bool {
	for i, word := range words {
		if word != "WITH" || !hasPrefixWords(words[i+1:], "(") {
			continue
		}
		for j := i + 2; j+2 < len(words); j++ {
			if (words[j] == "CONNECT" || words[j] == "CREATE_SLOT") && words[j+1] == "=" {
				switch strings.ToUpper(strings.Trim(words[j+2], "'")) {
				case "FALSE", "OFF", "NO", "0":
					return true
				}
			}
		}
	}
	return false
}
