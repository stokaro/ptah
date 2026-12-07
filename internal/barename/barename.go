// Package barename holds the one test of which names a dialect writes without
// quotes. internal/sqlident writes names with it, and
// core/platform/identifier keys them with it, so a name is spelled and
// compared by the same rule.
//
// The two callers cannot keep a test each. On Oracle a name written bare is
// stored folded to upper case and a quoted one as written, so a test that took
// a name for bare where the other quoted it folded the name on one side and
// not on the other: `"Comment"` and `"COMMENT"` are two tables on Oracle Free
// 23.26, and a second test without a keyword list keyed both as COMMENT.
package barename

import (
	"cmp"
	"slices"
	"strings"

	"ptah.run/core/platform/descriptor"
)

// Rules is what a dialect's descriptor says about a name written without
// quotes. The zero value takes a name of ASCII letters, digits and
// underscores, starting with a letter or an underscore, for bare.
type Rules struct {
	// Extra is the descriptor's Identifiers.BareChars: the characters besides
	// ASCII letters, digits and underscores that a bare name may hold after
	// its first character, such as Oracle's $ and #.
	Extra string
	// LetterFirst is the descriptor's Identifiers.LetterFirst: a bare name
	// starts with a letter rather than a letter or an underscore.
	LetterFirst bool
	// Keywords are the words written quoted wherever they stand, in upper
	// case and sorted, from the descriptor's Quoting.Keywords.
	Keywords []string
}

// FromDescriptor reads the rules described states.
func FromDescriptor(described descriptor.Dialect) Rules {
	return Rules{
		Extra:       described.Identifiers.BareChars,
		LetterFirst: described.Identifiers.LetterFirst,
		Keywords:    SortedKeywords(described.Quoting.Keywords),
	}
}

// SortedKeywords returns keywords in upper case, sorted and without repeats,
// the form [Rules.Keywords] holds.
func SortedKeywords(keywords []string) []string {
	if len(keywords) == 0 {
		return nil
	}
	sorted := make([]string, len(keywords))
	for i, keyword := range keywords {
		sorted[i] = strings.ToUpper(keyword)
	}
	slices.Sort(sorted)
	return slices.Compact(sorted)
}

// Bare reports whether name is written without quotes under r: a plain
// identifier, an ASCII letter or underscore followed by ASCII letters, digits,
// underscores and the characters r.Extra lists, that starts with a letter
// where r.LetterFirst says so and is none of r.Keywords. The empty name is
// not bare. It allocates nothing: a comparison asks it for every name it
// keys.
func (r Rules) Bare(name string) bool {
	if !plain(name, r.Extra) || (r.LetterFirst && name[0] == '_') {
		return false
	}
	_, keyword := slices.BinarySearchFunc(r.Keywords, name, compareUpper)
	return !keyword
}

// compareUpper compares keyword with name in upper case, byte by byte. For
// the plain ASCII name [Rules.Bare] has checked it answers what
// strings.Compare(keyword, strings.ToUpper(name)) answers, without the
// upper-case copy.
func compareUpper(keyword, name string) int {
	for index := 0; index < len(keyword) && index < len(name); index++ {
		char := name[index]
		if char >= 'a' && char <= 'z' {
			char -= 'a' - 'A'
		}
		if keyword[index] != char {
			return cmp.Compare(keyword[index], char)
		}
	}
	return cmp.Compare(len(keyword), len(name))
}

func plain(name, extra string) bool {
	if name == "" {
		return false
	}
	for index := 0; index < len(name); index++ {
		char := name[index]
		switch {
		case char >= 'a' && char <= 'z', char >= 'A' && char <= 'Z', char == '_':
			continue
		case (char >= '0' && char <= '9' || strings.IndexByte(extra, char) >= 0) && index > 0:
			continue
		}
		return false
	}
	return true
}
