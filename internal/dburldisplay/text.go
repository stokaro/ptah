package dburldisplay

import (
	"regexp"
	"slices"
	"strings"
	"unicode"

	"ptah.run/internal/secretmask"
)

// addressScheme is the start of an address in a text: a scheme and its "://".
var addressScheme = regexp.MustCompile(`[A-Za-z][A-Za-z0-9+.-]*://`)

// textNetwork is [driverNetwork] in a text, where nothing says that the DSN ends
// after it. Its group is the network.
var textNetwork = regexp.MustCompile(`@([A-Za-z0-9_+.-]*)\([^()@\s]*\)`)

// driverNetworks are the networks go-sql-driver knows by name, and the one the
// Cloud SQL connector registers. A program may register another.
var driverNetworks = []string{"cloudsql", "cloudsql-mysql", "cloudsqlconn", "tcp", "tcp4", "tcp6", "unix"}

// addressHost is the "@" that ends an address's credentials with the host after
// it, up to where the host ends. Its second group is the port, the path, the
// query or the address of the network that follows the host, which tells a
// whole address from a mail address and from a password with an "@" in it.
var addressHost = regexp.MustCompile(`@(\[[^\]\s]+\]|[A-Za-z0-9._-]*)(:[0-9]+|/|\?[A-Za-z_-]+=|\([^()@\s]*\))?`)

// driverUser is the user name of a go-sql-driver DSN in a word of a text, after
// a quote or a separator that a program wrote before it.
var driverUser = regexp.MustCompile("(?:^|[\"'`(<\\[{=,;])([^\\s\"'`(<\\[{=,;:@/]+):")

// namedPort is a port a text names and does not give: `HOST:PORT`, `$DB_PORT`.
var namedPort = regexp.MustCompile(`(?i)^[<{$(\[]*[a-z_-]*port\b`)

// passwordSetting is the password of a keyword/value connection string in a
// text, with its name and its value. A space beside the "=" may also be an SQL
// comparison, which [sqlBefore] tells apart.
var passwordSetting = regexp.MustCompile(`(?i)\b(?:password|pwd)\s*=\s*('(?:[^'\\]|\\.)*'|\{[^}]*\}|"[^"]*"|[^\s;,'"]+)`)

// sqlBefore is the end of text that a column stands after in SQL, rather than a
// setting: a comparison or an assignment follows it.
var sqlBefore = regexp.MustCompile(`(?i)(?:\b(?:where|and|or|not|on|set|when|having|check|select|by)\s+|[(.]\s*)$`)

// sqlParameter is what a statement gives in place of a value.
var sqlParameter = regexp.MustCompile(`^(?:\$[0-9]|\?|:[a-z_]|@)`)

// addressSetting is a setting that makes the line a keyword/value connection
// string: where to connect, or as whom.
var addressSetting = regexp.MustCompile(`(?i)\b(?:host|hostaddr|server|data source|addr|address|dbname|database|user|username|uid|user id)\s*=(?:[^=]|$)`)

// excludedColumn is a column of the row an upsert could not insert.
var excludedColumn = regexp.MustCompile(`(?i)^excluded\.`)

// columnReference is a name in place of a value: a column of the row a trigger
// reads, or a member whose own name, its last group, may name a secret.
var columnReference = regexp.MustCompile("(?i)^(?:(?:new|old|inserted|deleted)\\.[\"`\\[]?[a-z_][a-z0-9_]*[\"`\\]]?|(?:[a-z_][a-z0-9_]*\\.)+([a-z_][a-z0-9_]*))(?:[\\s,;)]|$)")

// call is a function call in place of a value.
var call = regexp.MustCompile(`(?i)^[a-z_][a-z0-9_.]*\(`)

// sentenceEnd is what a sentence puts after an address and is no part of it.
const sentenceEnd = ".,;:!?)]}>'\"`"

// passwordSpaces is the most spaces [addressEnd] reads into a password.
const passwordSpaces = 4

// FormatText returns text with the password and the secret settings of each
// address in it hidden, and every other character as it was. It is for text a
// person or a program wrote around an address: a question, a log line, an
// error.
//
// An address starts at a scheme and its "://", at the user name of a
// go-sql-driver DSN, or at the settings of a keyword/value string that names a
// host, a database or a user beside the password. A quote before the scheme ends
// it at the same quote, and white space ends it otherwise, except in a
// password: `postgres://app:p@ss word@db/shop` has no host before its last "@".
// Text with an "@" and a ":" and no scheme or network, such as `a:b@example.com`,
// is prose.
func FormatText(text string) string {
	var out strings.Builder
	last := 0
	for last < len(text) {
		start, end, found := nextAddress(text, last)
		if !found {
			break
		}
		out.WriteString(hideSettings(text[last:start]))
		out.WriteString(hideAddress(text[start:end]))
		last = end
	}
	out.WriteString(hideSettings(text[last:]))
	return out.String()
}

// nextAddress is where the first address in text from offset starts and ends.
func nextAddress(text string, offset int) (start, end int, found bool) {
	scheme := addressScheme.FindStringIndex(text[offset:])
	network := textNetwork.FindStringSubmatchIndex(text[offset:])
	if scheme != nil && (network == nil || scheme[0] < network[0]) {
		start = offset + scheme[0]
		return start, addressEnd(text, start, offset+scheme[1]), true
	}
	if network == nil {
		return 0, 0, false
	}
	spaces := 0
	if slices.Contains(driverNetworks, text[offset+network[2]:offset+network[3]]) {
		spaces = passwordSpaces
	}
	start = driverStart(text[:offset+network[0]], offset, spaces)
	return start, offset + network[1] + wordEnd(text[offset+network[1]:]), true
}

// driverStart is where the DSN whose credentials end text starts: at the user
// name in the last word that holds one, which is not the last word when the
// password holds a space, up to spaces of them. It is the end of text when no
// word does. In `at 10:30 meet a@b(c)` nothing but a network's name could say
// that the words before the "@" are a password.
func driverStart(text string, offset, spaces int) int {
	line := offset + strings.LastIndexAny(text[offset:], "\r\n") + 1
	start := len(text)
	for range spaces + 1 {
		start = line + strings.LastIndexFunc(strings.TrimRightFunc(text[line:start], unicode.IsSpace), unicode.IsSpace) + 1
		if user := driverUser.FindStringSubmatchIndex(text[start:]); user != nil {
			return start + user[2]
		}
		if start == line {
			break
		}
	}
	return len(text)
}

// addressEnd is where the address at text[start:] ends, given where what
// follows its "://" starts.
func addressEnd(text string, start, rest int) int {
	line := text[rest:]
	if end := strings.IndexAny(line, "\r\n"); end >= 0 {
		line = line[:end]
	}
	if start > 0 && strings.IndexByte("\"'`", text[start-1]) >= 0 {
		if end := closingQuote(line, text[start-1]); end >= 0 && (strings.Contains(line[:end], "@") || endsAtHost(line[:end])) {
			return rest + end
		}
	}
	word := line[:wordEnd(line)]
	if next := nextInWord(word); next >= 0 {
		word = word[:next]
	}
	if named := strings.TrimRight(word, sentenceEnd); !strings.Contains(word, "@") && endsAtHost(named) {
		word = named
	}
	if endsAtHost(word) || givesNoPassword(text[start:rest]+word) {
		return rest + len(word)
	}
	bareHost := strings.Contains(word, "@")
	end := len(word)
	for range passwordSpaces {
		if end >= len(line) {
			break
		}
		next := end + len(line[end:]) - len(strings.TrimLeftFunc(line[end:], unicode.IsSpace))
		following := line[next : next+wordEnd(line[next:])]
		if strings.Contains(following, "://") {
			break
		}
		end = next + len(following)
		match := addressHost.FindStringSubmatchIndex(following)
		if match != nil && (!bareHost || match[4] >= 0) {
			return rest + end
		}
	}
	return rest + len(word)
}

// endsAtHost reports the rest of an address that names its host: with
// credentials, a host a port, a path or a query follows; with none, a host and
// at most a port before its path.
func endsAtHost(address string) bool {
	hosts := addressHost.FindAllStringSubmatchIndex(address, -1)
	if len(hosts) > 0 {
		return hosts[len(hosts)-1][4] >= 0
	}
	authority := address
	if end := strings.IndexAny(address, "/?#"); end >= 0 {
		authority = address[:end]
	}
	_, port, hasPort := strings.Cut(authority, ":")
	return !hasPort || isNumber(port) || namedPort.MatchString(port) || strings.HasPrefix(authority, "[")
}

// wordEnd is where the word at the start of text ends.
func wordEnd(text string) int {
	if end := strings.IndexFunc(text, unicode.IsSpace); end >= 0 {
		return end
	}
	return len(text)
}

// nextInWord is where a second address starts in word, after a character that
// separates two of them, or -1.
func nextInWord(word string) int {
	for _, match := range addressScheme.FindAllStringIndex(word, -1) {
		if match[0] > 0 && strings.IndexByte(",;|\"'()<>=&", word[match[0]-1]) >= 0 {
			return match[0]
		}
	}
	return -1
}

// closingQuote is where quote closes text, a character a backslash escapes
// aside, or -1.
func closingQuote(text string, quote byte) int {
	for i := 0; i < len(text); i++ {
		switch text[i] {
		case '\\':
			i++
		case quote:
			return i
		}
	}
	return -1
}

// hideAddress is address, one in a text, with what [Format] hides taken out and
// the rest of it untouched. An address that [givesNoPassword] keeps all but the
// secrets of its query, and an address that names its port in place of giving
// it has no password either.
func hideAddress(address string) string {
	named := strings.TrimRight(address, sentenceEnd)
	if name, digest := secretmask.CutDigest(named); digest != "" {
		return hideAddress(name) + digest + address[len(named):]
	}
	if givesNoPassword(address) {
		base, query, hasQuery := strings.Cut(address, "?")
		if !hasQuery {
			return address
		}
		var hidden hiddenText
		hidden.rawQuery(query, addressParameter)
		secrets, pieces := hidden.parts()
		return base + "?" + Hidden{secrets: secrets, pieces: pieces}.maskRepeats(query)
	}
	if _, rest, found := strings.Cut(address, "://"); found && !strings.Contains(rest, "@") {
		if _, port, hasPort := strings.Cut(rest, ":"); hasPort && namedPort.MatchString(port) {
			return address
		}
	}
	_, hidden := Layout(address)
	hidden.secrets = slices.DeleteFunc(hidden.secrets, isPlaceholder)
	if len(hidden.secrets) == 0 {
		return address
	}
	// maskRepeats leaves the name of a setting alone, and a password can hold
	// what reads as one.
	holdsASetting := slices.ContainsFunc(hidden.secrets, settingInside.MatchString)
	if shown := hidden.maskRepeats(address); shown != address && !holdsASetting {
		return shown
	}
	return Format(address)
}

// settingInside is the name of a setting inside a value, as in `s3cr&et=x`.
var settingInside = regexp.MustCompile(`[\s?&;][A-Za-z0-9_.%+-]+=`)

// givesNoPassword reports the address of an artifact, a file or a web page whose
// authority gives no password. The authority ends at the first "/" there, so an
// "@" and a ":" after it are part of a path: `oci://localhost:5000/app@v1`,
// `file:///tmp/a:b@c.sql`. A ":" that no port follows starts a password, which
// may hold the "/" itself.
//
// The address of a database is not read this way, nor one of a scheme this
// package does not know, which a provider may serve. Its password may be digits
// up to a "/", and `postgres://app:12/34@db/shop` then looks like a port and a
// path.
func givesNoPassword(address string) bool {
	prefix, rest, found := cutScheme(address)
	if !found || !namesNoDatabase(strings.TrimSuffix(prefix, "://")) {
		return false
	}
	if end := strings.IndexAny(rest, "/?#"); end >= 0 {
		rest = rest[:end]
	}
	if at := strings.LastIndex(rest, "@"); at >= 0 {
		return !strings.Contains(rest[:at], ":")
	}
	return endsAtHost(rest)
}

// withoutPath is address, one that [givesNoPassword], without its path and its
// fragment: what is left holds the only parts that can give a secret.
func withoutPath(address string) string {
	prefix, rest, _ := cutScheme(address)
	reference, _, _ := strings.Cut(rest, "#")
	beforeQuery, query, hasQuery := strings.Cut(reference, "?")
	authority, _, _ := strings.Cut(beforeQuery, "/")
	if !hasQuery {
		return prefix + authority
	}
	return prefix + authority + "?" + query
}

// otherSchemes are the schemes of what is no database: an artifact, a web page,
// a repository, a file, an image a dev database starts from, and an env of a
// project file.
var otherSchemes = []string{"atlas", "azureblob", "docker", "env", "file", "git", "gs", "http", "https", "oci", "s3", "ssh"}

// namesNoDatabase reports a scheme that addresses no database server. The first
// of several that a "+" joins decides, as in git+https, and docker+postgres,
// which names the image of a server.
func namesNoDatabase(scheme string) bool {
	name, _, _ := strings.Cut(strings.ToLower(strings.TrimSpace(scheme)), "+")
	return slices.Contains(otherSchemes, name) || fileSchemes.Get()[name]
}

// hideSettings hides the password of each keyword/value connection string in
// text.
func hideSettings(text string) string {
	if !passwordSetting.MatchString(text) {
		return text
	}
	lines := strings.SplitAfter(text, "\n")
	for i, line := range lines {
		if !addressSetting.MatchString(line) {
			continue
		}
		var out strings.Builder
		last := 0
		for _, match := range passwordSetting.FindAllStringSubmatchIndex(line, -1) {
			if isPlaceholder(line[match[2]:match[3]]) || isCode(line, match[0], match[2]) {
				continue
			}
			out.WriteString(line[last:match[2]] + redactedPassword)
			last = match[3]
		}
		lines[i] = out.String() + line[last:]
	}
	return strings.Join(lines, "")
}

// isCode reports that the password setting of line that starts at start, with
// its value at value, is a comparison, or gives a name, a call or a parameter in
// place of a password. A space beside the "=" is what code and SQL have, so
// without one only the row of an upsert is told: `password=my.pw` is a password.
func isCode(line string, start, value int) bool {
	rest := line[value:]
	if excludedColumn.MatchString(rest) {
		return true
	}
	if !strings.ContainsAny(line[start:value], " \t") && !strings.HasPrefix(rest, "= ") {
		return false
	}
	if rest[0] == '=' || sqlBefore.MatchString(line[:start]) || sqlParameter.MatchString(rest) || call.MatchString(rest) {
		return true
	}
	name := columnReference.FindStringSubmatch(rest)
	return name != nil && (name[1] == "" || secretmask.IsSecretParameter(name[1], ""))
}

// isPlaceholder reports what a display shows in place of a secret, which is no
// secret when the display is read again.
func isPlaceholder(value string) bool {
	return value == redactedPassword || value == redactedQueryValue
}
