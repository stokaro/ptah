// Package fileurl recognizes a file:// URL for every caller that decides
// whether a value names a local file or directory by URL: a flag such as
// --config, --dir, --to or --plan, an atlas.hcl attribute, or a schema file
// source. A URL scheme matches without regard to case, and net/url lowercases
// it, so FILE://x.sql names the file x.sql. A check written as
// strings.HasPrefix(value, "file://") reads it as the relative path
// FILE:/x.sql or refuses it as a remote URL, so each caller asks here.
package fileurl

import "strings"

// scheme is the scheme and separator of a file URL, in lower case.
const scheme = "file://"

// Is reports whether value begins with the file:// scheme, in any case.
func Is(value string) bool {
	return len(value) >= len(scheme) && strings.EqualFold(value[:len(scheme)], scheme)
}

// Cut returns what follows the file:// scheme of value and true, or value
// unchanged and false when value has no such scheme.
func Cut(value string) (rest string, found bool) {
	if !Is(value) {
		return value, false
	}
	return value[len(scheme):], true
}

// Trim returns what follows the file:// scheme of value, or value unchanged
// when it has none.
func Trim(value string) string {
	rest, _ := Cut(value)
	return rest
}
