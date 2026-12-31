package atlasfilter

import (
	"path"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/internal/sqlident"
)

// patternParts counts the parts of pattern, which a dot separates.
//
// A part in double quotes is one part whatever it holds, as in
// `public."a.b".y`, and that is how a name with a dot in it is written. The
// quotes have to enclose the whole part, up to the next dot, the selector behind
// it or the end, and a quote inside them is doubled: the community binary reads
// a pattern as CSV separated by dots and refuses any other use of a quote. Such
// a quote encloses nothing here, so the dots after it are counted.
func patternParts(pattern string) int {
	parts := 1
	for _, rest, more := cutPattern(pattern); more; _, rest, more = cutPattern(rest) {
		parts++
	}
	return parts
}

// cutPattern splits pattern behind its first part, as [patternParts] counts
// them.
func cutPattern(pattern string) (part, rest string, more bool) {
	quoted := quotedPart(pattern)
	part, rest, more = strings.Cut(pattern[quoted:], ".")
	return pattern[:quoted] + part, rest, more
}

// quotedPart is the length of the double-quoted part text begins with, the
// quotes included, or 0 when it begins with none.
func quotedPart(text string) int {
	if !strings.HasPrefix(text, `"`) {
		return 0
	}
	for i := 1; i < len(text); i++ {
		switch {
		case text[i] != '"':
			continue
		case i+1 < len(text) && text[i+1] == '"':
			i++
			continue
		case i+1 == len(text) || text[i+1] == '.' || text[i+1] == '[':
			return i + 1
		}
		return 0
	}
	return 0
}

// quotedDot stands for a dot inside double quotes, which separates nothing, in
// a pattern or a name that [unquoteParts] returns. No server accepts the
// character in a name.
const quotedDot = "\x00"

// unquoteParts is text, a pattern or the spelling of a name, with the quotes of
// each quoted part taken off. A dot is left where it separates two parts, and a
// dot inside the quotes becomes a [quotedDot]. Patterns and names are read by
// this one function: a pattern that found the parts of a name in other places
// would leave out one side of a comparison alone.
func unquoteParts(text string) string {
	if !strings.Contains(text, `"`) {
		return text
	}
	var unquoted strings.Builder
	for more := true; more; {
		var part string
		part, text, more = cutPattern(text)
		if quotedPart(part) == len(part) {
			part = strings.ReplaceAll(sqlident.UnquoteDoubleQuoted(part), ".", quotedDot)
		}
		unquoted.WriteString(part)
		if more {
			unquoted.WriteByte('.')
		}
	}
	return unquoted.String()
}

// matchesUnquoted reports whether the exclusion names the object that names
// spell, with the quotes of both sides taken off: `"acc*"` names the tables
// accounts and acc.old, and `public.acc*` names public."acc.old" too. The
// community binary compares the parts of a pattern so. [resourcePattern.globMatch]
// compares the text as written, where a quoted wildcard meets only the names
// that need quotes, and an unquoted one only the names that need none. Either
// alone would leave out a part of what the pattern names, and the plan would
// drop the rest.
func (p resourcePattern) matchesUnquoted(resourceType string, names []string) bool {
	if p.unquoted == "" || len(names) == 0 {
		return false
	}
	// These are in no schema, so a dot in the name separates nothing.
	switch resourceType {
	case "role", "schema", "fulltext_catalog":
		names = append(slices.Clip(names), catalog.QualifyTableName("", names[0]))
	}
	if p.unquoted == p.glob && !slices.ContainsFunc(names, func(name string) bool { return strings.Contains(name, `"`) }) {
		return false
	}
	return slices.ContainsFunc(unquotedNames(names), func(name string) bool {
		if p.comparesWholeName(resourceType, p.unquoted) {
			if ok, _ := path.Match(p.unquoted, name); ok {
				return true
			}
		}
		return matchParts(p.unquoted, name)
	})
}

// unquotedNames is [unquoteParts] of each of names, the spellings of one
// object. It leaves out a stored name that another spelling quotes: beside
// `"a.b"`, the spelling a.b is the table a.b, and its dot does not stand between
// a schema and a table. Beside `"""q"""`, the quotes of "q" are in the name.
func unquotedNames(names []string) []string {
	unquoted := make([]string, len(names))
	for i, name := range names {
		unquoted[i] = unquoteParts(name)
	}
	var read []string
	for i, name := range names {
		if !slices.ContainsFunc(unquoted, func(other string) bool {
			stored := storedDots(other)
			return other != unquoted[i] && stored == name ||
				stored == storedDots(unquoted[i]) && strings.Count(other, quotedDot) > strings.Count(unquoted[i], quotedDot)
		}) {
			read = append(read, unquoted[i])
		}
	}
	return read
}

// matchParts compares the parts of glob with the parts of name, both without
// their quotes. No wildcard reaches from one part into the next.
func matchParts(glob, name string) bool {
	for {
		part, rest, more := strings.Cut(glob, ".")
		component, tail, next := strings.Cut(name, ".")
		if ok, _ := path.Match(storedDots(part), storedDots(component)); !ok || more != next {
			return false
		}
		if !more {
			return true
		}
		glob, name = rest, tail
	}
}

// storedDots writes each [quotedDot] of text as the dot a catalog stores.
func storedDots(text string) string {
	return strings.ReplaceAll(text, quotedDot, ".")
}
