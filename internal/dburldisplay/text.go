package dburldisplay

import (
	"net/url"
	"regexp"
	"slices"
	"strings"
	"unicode"
)

// addressScheme is the start of an address in a text: a scheme and its "://".
var addressScheme = regexp.MustCompile(`[A-Za-z][A-Za-z0-9+.-]*://`)

// textNetwork is [driverNetwork] in a text, where nothing says that the DSN ends
// after it.
var textNetwork = regexp.MustCompile(`@[A-Za-z0-9_+.-]*\([^()@\s]*\)`)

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
// text, with its name and its value. A space on neither side of the "=" tells
// it from an SQL comparison.
var passwordSetting = regexp.MustCompile(`(?i)\b(?:password|pwd)=('(?:[^'\\]|\\.)*'|\{[^}]*\}|"[^"]*"|[^\s;,'"]+)`)

// addressSetting is a setting that makes the line a keyword/value connection
// string: where to connect, or as whom.
var addressSetting = regexp.MustCompile(`(?i)\b(?:host|hostaddr|server|data source|addr|address|dbname|database|user|username|uid|user id)=`)

// sentenceEnd is what a sentence puts after an address and is no part of it.
const sentenceEnd = ".,;:!?)]}>'\"`"

// passwordSpaces is the most spaces [addressEnd] reads into a password.
const passwordSpaces = 4

// FormatArgument is value as a message quotes what a person typed: hidden as
// [Format] hides it when it reads as an address with something to hide, and as
// it was typed otherwise.
func FormatArgument(value string) string {
	_, _, hasScheme := cutScheme(value)
	if hasScheme || driverNetwork.MatchString(value) || assignmentList.MatchString(value) || hasDriverCredentials(value) {
		if len(Secrets(value)) > 0 {
			return Format(value)
		}
	}
	return value
}

// hasDriverCredentials reports text with no scheme that starts with a user
// name, a ":" and an "@" after it, as a DSN with a host alone does.
func hasDriverCredentials(value string) bool {
	at := strings.LastIndex(value, "@")
	return at > 0 && strings.Contains(value[:at], ":") && !namesAFile(value)
}

// FormatArguments is [FormatArgument] of each of values.
func FormatArguments(values []string) []string {
	shown := make([]string, len(values))
	for i, value := range values {
		shown[i] = FormatArgument(value)
	}
	return shown
}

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
	network := textNetwork.FindStringIndex(text[offset:])
	if scheme != nil && (network == nil || scheme[0] < network[0]) {
		start = offset + scheme[0]
		return start, addressEnd(text, start, offset+scheme[1]), true
	}
	if network == nil {
		return 0, 0, false
	}
	start = driverStart(text[:offset+network[0]], offset)
	return start, offset + network[1] + wordEnd(text[offset+network[1]:]), true
}

// driverStart is where the DSN whose credentials end text starts: at the user
// name in the last word that holds one, which is not the last word when the
// password holds a space. It is the end of text when no word does.
func driverStart(text string, offset int) int {
	line := offset + strings.LastIndexAny(text[offset:], "\r\n") + 1
	start := len(text)
	for range passwordSpaces + 1 {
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
	if endsAtHost(word) {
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
// the rest of it untouched. A web address that net/url reads has the user it
// finds and no other, so `https://host:8080/a@b` has no password, and an
// address that names its port in place of giving it has none either.
func hideAddress(address string) string {
	if parsed, err := url.Parse(address); err == nil && isWebAddress(parsed) && parsed.User == nil {
		base, query, hasQuery := strings.Cut(address, "?")
		if !hasQuery {
			return address
		}
		var hidden hiddenText
		hidden.rawQuery(query, noURLValuedParameter)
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
	if shown := hidden.maskRepeats(address); shown != address {
		return shown
	}
	return Format(address)
}

// isWebAddress reports a URL of HTTP.
func isWebAddress(parsed *url.URL) bool {
	return parsed.Scheme == "http" || parsed.Scheme == "https"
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
			if isPlaceholder(line[match[2]:match[3]]) {
				continue
			}
			out.WriteString(line[last:match[2]] + redactedPassword)
			last = match[3]
		}
		lines[i] = out.String() + line[last:]
	}
	return strings.Join(lines, "")
}

// isPlaceholder reports what a display shows in place of a secret, which is no
// secret when the display is read again.
func isPlaceholder(value string) bool {
	return value == redactedPassword || value == redactedQueryValue
}
