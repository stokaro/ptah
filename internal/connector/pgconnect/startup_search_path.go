package pgconnect

import (
	"net/url"
	"strings"

	"ptah.run/internal/schemaselection"
)

// withPoolerSearchPath rewrites the search_path parameter of dbURL as
// [poolerSearchPath] spells it, and keeps every other byte of the URL. A URL
// whose search_path needs no rewrite is returned unchanged.
func withPoolerSearchPath(dbURL string) string {
	parsedURL, err := url.Parse(dbURL)
	if err != nil || parsedURL.RawQuery == "" {
		return dbURL
	}
	pairs := strings.Split(parsedURL.RawQuery, "&")
	rewritten := false
	for i, pair := range pairs {
		rawKey, rawValue, found := strings.Cut(pair, "=")
		if !found || !schemaselection.IsSearchPathKey(rawKey) {
			continue
		}
		value, err := url.PathUnescape(rawValue)
		if err != nil {
			continue
		}
		if spelled := poolerSearchPath(value); spelled != value {
			pairs[i] = rawKey + "=" + escapeQueryValue(spelled)
			rewritten = true
		}
	}
	if !rewritten {
		return dbURL
	}
	parsedURL.RawQuery = strings.Join(pairs, "&")
	return parsedURL.String()
}

// escapeQueryValue percent-encodes every byte of value but the unreserved
// ones, so a reader that decodes a plus sign as a space and one that keeps it
// read the same value.
func escapeQueryValue(value string) string {
	var b strings.Builder
	const hex = "0123456789ABCDEF"
	for i := range len(value) {
		c := value[i]
		if 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || '0' <= c && c <= '9' || strings.IndexByte("-._~", c) >= 0 {
			b.WriteByte(c)
			continue
		}
		b.WriteByte('%')
		b.WriteByte(hex[c>>4])
		b.WriteByte(hex[c&0x0f])
	}
	return b.String()
}

// poolerSearchPath spells the value of a search_path startup parameter so a
// proxy that applies it with an unquoted SET reads the schemas the server
// reads from the startup packet.
//
// The server reads a startup value as a list of identifiers, folding an
// unquoted one to lower case, so `search_path=a+b` selects the schema a+b.
// PgBouncer 1.26 tracks search_path and applies a client's value on the
// server connection it lends as `SET search_path=<value>`, unquoted. Measured
// on PgBouncer 1.26.1 in front of PostgreSQL 18: `search_path=a+b` makes the
// proxy log `varcache_apply failed: ERROR: syntax error at or near "+"` and
// close the client, which pgx reports as `driver: bad connection`, while
// `search_path="a+b"` selects the schema through the proxy and directly.
// CockroachDB v26.4.1 reads both spellings as the schema a+b. A reserved word
// fails the same way, and `default` resets the setting rather than naming a
// schema (stokaro/ptah#6893).
//
// An entry the SET reads as the same identifier is kept byte for byte, so the
// common URL is sent as written. Any other unquoted entry is written as the
// quoted identifier the server folds it to. A value that is not a list the
// server accepts is returned unchanged, for the server to refuse.
func poolerSearchPath(value string) string {
	entries, ok := splitStartupList(value)
	if !ok {
		return value
	}
	spelled := make([]string, 0, len(entries))
	rewritten := false
	for _, entry := range entries {
		if entry.quoted || readsAsIdentifier(entry.text) {
			spelled = append(spelled, entry.text)
			continue
		}
		spelled = append(spelled, `"`+strings.ReplaceAll(foldUnquoted(entry.text), `"`, `""`)+`"`)
		rewritten = true
	}
	if !rewritten {
		return value
	}
	return strings.Join(spelled, ",")
}

// startupListEntry is one entry of a search_path value as written: the text
// of an unquoted name, or a double-quoted name with its quotes.
type startupListEntry struct {
	text   string
	quoted bool
}

// splitStartupList splits value into its entries as the server's
// SplitIdentifierString does with a comma: white space around an entry is
// skipped, an unquoted name ends at white space or a comma, a quoted one at
// its closing quote with a doubled quote inside it, and an empty entry or an
// unterminated quote makes the list one the server refuses.
func splitStartupList(value string) ([]startupListEntry, bool) {
	var entries []startupListEntry
	i := skipListSpace(value, 0)
	if i == len(value) {
		return nil, true
	}
	for {
		end, quoted, ok := scanListEntry(value, i)
		if !ok {
			return nil, false
		}
		entries = append(entries, startupListEntry{text: value[i:end], quoted: quoted})
		i = skipListSpace(value, end)
		if i == len(value) {
			return entries, true
		}
		if value[i] != ',' {
			return nil, false
		}
		i = skipListSpace(value, i+1)
	}
}

// scanListEntry returns the end of the entry that begins at start, whether it
// is quoted, and false for an empty entry or an unterminated quote.
func scanListEntry(value string, start int) (end int, quoted, ok bool) {
	if start < len(value) && value[start] == '"' {
		end, ok = scanQuotedName(value, start)
		return end, true, ok
	}
	end = start
	for end < len(value) && value[end] != ',' && !isListSpace(value[end]) {
		end++
	}
	return end, false, end > start
}

// scanQuotedName returns the index just past the quote that closes the name
// whose opening quote is at start, reading a doubled quote as one inside the
// name, and false when no quote closes it.
func scanQuotedName(value string, start int) (int, bool) {
	for i := start + 1; i < len(value); i++ {
		if value[i] != '"' {
			continue
		}
		if i+1 < len(value) && value[i+1] == '"' {
			i++
			continue
		}
		return i + 1, true
	}
	return 0, false
}

// skipListSpace returns the index of the first byte at or after i that is not
// white space the server skips in a list.
func skipListSpace(value string, i int) int {
	for i < len(value) && isListSpace(value[i]) {
		i++
	}
	return i
}

// isListSpace reports whether c is white space as the server's scanner reads
// it.
func isListSpace(c byte) bool {
	return strings.IndexByte(" \t\n\r\f\v", c) >= 0
}

// foldUnquoted folds name as the server folds an unquoted identifier on a
// UTF-8 database: ASCII letters to lower case, every other byte kept.
func foldUnquoted(name string) string {
	return strings.Map(func(r rune) rune {
		if 'A' <= r && r <= 'Z' {
			return r + ('a' - 'A')
		}
		return r
	}, name)
}

// readsAsIdentifier reports whether an unquoted SET reads name as the same
// identifier the startup packet does: one word of letters, digits, underscores
// and dollar signs that begins with neither a digit nor a dollar sign, and is
// not a reserved word. A byte above 0x7F is an identifier byte to the server's
// scanner.
func readsAsIdentifier(name string) bool {
	for i := range len(name) {
		c := name[i]
		letter := 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || c == '_' || c >= 0x80
		digit := '0' <= c && c <= '9' || c == '$'
		if !letter && (i == 0 || !digit) {
			return false
		}
	}
	return !reservedWords[foldUnquoted(name)]
}

// reservedWords are PostgreSQL's reserved key words, which an unquoted SET
// does not read as a name: measured on PostgreSQL 18 as the rows of
// pg_get_keywords() whose catcode is R. `SET search_path = <word>` is a syntax
// error for each but default, false, on and true, and `default` resets the
// setting.
var reservedWords = map[string]bool{
	"all": true, "analyse": true, "analyze": true, "and": true, "any": true, "array": true, "as": true,
	"asc": true, "asymmetric": true, "both": true, "case": true, "cast": true, "check": true, "collate": true,
	"column": true, "constraint": true, "create": true, "current_catalog": true, "current_date": true,
	"current_role": true, "current_time": true, "current_timestamp": true, "current_user": true,
	"default": true, "deferrable": true, "desc": true, "distinct": true, "do": true, "else": true, "end": true,
	"except": true, "false": true, "fetch": true, "for": true, "foreign": true, "from": true, "grant": true,
	"group": true, "having": true, "in": true, "initially": true, "intersect": true, "into": true,
	"lateral": true, "leading": true, "limit": true, "localtime": true, "localtimestamp": true, "not": true,
	"null": true, "offset": true, "on": true, "only": true, "or": true, "order": true, "placing": true,
	"primary": true, "references": true, "returning": true, "select": true, "session_user": true,
	"some": true, "symmetric": true, "system_user": true, "table": true, "then": true, "to": true,
	"trailing": true, "true": true, "union": true, "unique": true, "user": true, "using": true,
	"variadic": true, "when": true, "where": true, "window": true, "with": true,
}
