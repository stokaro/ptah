// Package secretdisplay prepares untrusted process output for safe display.
package secretdisplay

import (
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"ptah.run/internal/atlasurl"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/secretmask"
)

// Sanitize redacts secrets discoverable from the effective environment and
// command arguments, then escapes terminal control characters. Newlines and
// tabs are preserved for readable diagnostics.
//
// A secret of five characters or more is redacted wherever it occurs, and a
// shorter one where it stands as a credential, as [secretmask.Mask]
// reads them: text that only holds a short secret's characters keeps them. The
// user names that a short secret is redacted after are those of the addresses
// in env and args, and the values of the variables and options that name a
// user, such as PGUSER and --user.
func Sanitize(text string, env, args []string) string {
	return SanitizeKnown(text, env, args, nil)
}

// SanitizeKnown is [Sanitize] with the secrets the caller holds. Each value in
// known is a secret of its own, redacted by the length rule [Sanitize] states
// whatever stands next to it: a value that is a secret only because the caller
// says so has no name or address beside it for env and args to show. A known
// value that is an address gives its password too, as an address in env or
// args does.
func SanitizeKnown(text string, env, args, known []string) string {
	return escapeControls(secretmask.Mask(text, secretValues(env, args, known), userNames(env, args), "redacted"))
}

// SanitizeError returns an error with display-safe text while preserving the
// original error for errors.Is and errors.As.
func SanitizeError(err error, env, args []string) error {
	return SanitizeErrorKnown(err, env, args, nil)
}

// SanitizeErrorKnown is [SanitizeError] with the secrets the caller holds, as
// [SanitizeKnown] reads them.
func SanitizeErrorKnown(err error, env, args, known []string) error {
	if err == nil {
		return nil
	}
	return displayError{
		err:  err,
		text: boundDisplay(SanitizeKnown(err.Error(), env, args, known)),
	}
}

type displayError struct {
	err  error
	text string
}

func (e displayError) Error() string { return e.text }
func (e displayError) Unwrap() error { return e.err }

func boundDisplay(text string) string {
	const (
		maxBytes = 2000
		marker   = "...[truncated]..."
	)
	if len(text) <= maxBytes {
		return text
	}

	prefixEnd := (maxBytes - len(marker)) / 2
	for prefixEnd > 0 && !utf8.RuneStart(text[prefixEnd]) {
		prefixEnd--
	}
	suffixStart := len(text) - (maxBytes - len(marker) - prefixEnd)
	for suffixStart < len(text) && !utf8.RuneStart(text[suffixStart]) {
		suffixStart++
	}
	return text[:prefixEnd] + marker + text[suffixStart:]
}

func secretValues(env, args, known []string) []string {
	values := make(map[string]struct{})
	for _, value := range known {
		addSecret(values, value)
		addURLSecrets(values, value)
	}
	for _, entry := range env {
		key, value, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		addNamedSecrets(values, key, value)
	}
	for idx, arg := range args {
		key, value, hasValue := option(arg)
		// A word with no dash and no "=" is an operand, and a path such as
		// keys/loader.sh says nothing about the word after it.
		if !hasValue && strings.HasPrefix(arg, "-") && idx+1 < len(args) {
			value = args[idx+1]
			hasValue = true
		}
		if hasValue {
			addNamedSecrets(values, key, value)
		}
		addURLSecrets(values, arg)
	}

	secrets := make([]string, 0, len(values))
	for value := range values {
		secrets = append(secrets, value)
	}
	slices.SortFunc(secrets, func(left, right string) int {
		return len(right) - len(left)
	})
	return secrets
}

// userNames is each user name env and args give: the value of a variable or an
// option that names a user, and the user of each address among them.
func userNames(env, args []string) []string {
	var users []string
	for _, entry := range env {
		key, value, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		if secretmask.IsUserParameter(key) && value != "" {
			users = append(users, value)
		}
		users = append(users, addressUsers(value)...)
	}
	for idx, arg := range args {
		key, value, hasValue := option(arg)
		if strings.HasPrefix(arg, "--") && secretmask.IsUserParameter(key) {
			if hasValue && value != "" {
				users = append(users, value)
			} else if !hasValue && idx+1 < len(args) {
				users = append(users, args[idx+1])
			}
		}
		users = append(users, addressUsers(arg)...)
	}
	return users
}

// addressUsers is the user of raw where it is an address, which
// [addURLSecrets] reads the secrets of too.
func addressUsers(raw string) []string {
	return dburldisplay.Users(dburldisplay.SecretAddress(raw))
}

func option(arg string) (key, value string, hasValue bool) {
	arg = strings.TrimLeft(arg, "-")
	return strings.Cut(arg, "=")
}

// isSensitiveKey reports whether an environment variable or an option names a
// secret in value, by [secretmask.IsSecretParameter]: the rule that hides a
// setting of an address hides a variable a loader reads it from. PWD and OLDPWD
// name the working directories the shell keeps: taken for a secret, the working
// directory would be taken out of every path a program writes.
//
// The name of a variable is made of words, so it tells more than the name of a
// setting does: GITHUB_PAT is a personal access token and PATCH_LEVEL is not,
// and AUTH_HEADER holds what a request authenticates with, where AUTH_TYPE,
// AUTH_URL and SSH_AUTH_SOCK do not.
func isSensitiveKey(key, value string) bool {
	if strings.EqualFold(key, "PWD") || strings.EqualFold(key, "OLDPWD") {
		return false
	}
	if secretmask.IsSecretParameter(key, value) {
		return true
	}
	words := nameWords(key)
	if len(words) == 0 || secretmask.IsFlagValue(value) {
		return false
	}
	switch words[len(words)-1] {
	case "pat", "passphrase", "auth", "authorization":
		return true
	case "header":
		return slices.Contains(words, "auth") || slices.Contains(words, "authorization")
	}
	return false
}

// nameWords are the words of the name of a variable or an option, in lower case.
func nameWords(name string) []string {
	return strings.FieldsFunc(strings.ToLower(name), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
}

// headerCredentials are the credentials of an Authorization header, after the
// name of the scheme.
var headerCredentials = regexp.MustCompile(`(?i)\b(?:basic|bearer|token|apikey)\s+(\S+)$`)

// addNamedSecrets adds what value, that of a variable or an option named key,
// holds: the value itself where the name says it is a secret, and the
// credentials of an Authorization header without the name of their scheme; the
// key that a Sentry DSN gives as its user; and the secrets of an address.
func addNamedSecrets(values map[string]struct{}, key, value string) {
	if isSensitiveKey(key, value) {
		addSecret(values, value)
		if header := headerCredentials.FindStringSubmatch(value); header != nil {
			addSecret(values, header[1])
		}
	}
	if slices.Contains(nameWords(key), "dsn") {
		if parsed, err := url.Parse(value); err == nil && parsed.User != nil && (parsed.Scheme == "http" || parsed.Scheme == "https") {
			addSecret(values, parsed.User.Username())
		}
	}
	addURLSecrets(values, value)
}

// addURLSecrets adds the secrets of raw where it is an address: a URL, a
// go-sql-driver DSN or a keyword/value connection string.
func addURLSecrets(values map[string]struct{}, raw string) {
	for _, secret := range dburldisplay.Secrets(dburldisplay.SecretAddress(raw)) {
		addSecret(values, secret)
	}
	if !strings.Contains(raw, "://") {
		return
	}
	parsed, err := atlasurl.Parse(raw)
	if err == nil && parsed.Scheme != "" && parsed.User != nil {
		if password, ok := parsed.User.Password(); ok {
			addSecret(values, password)
		}
	}
	addAuthorityPassword(values, raw)
	addQuerySecrets(values, raw)
}

func addAuthorityPassword(values map[string]struct{}, raw string) {
	_, authority, ok := strings.Cut(raw, "://")
	if !ok {
		return
	}
	authority, _, _ = strings.Cut(authority, "/")
	userInfo, _, ok := strings.Cut(authority, "@")
	if !ok {
		return
	}
	_, password, ok := strings.Cut(userInfo, ":")
	if !ok {
		return
	}
	addSecret(values, password)
	decoded, err := url.QueryUnescape(password)
	if err == nil {
		addSecret(values, decoded)
	}
}

func addQuerySecrets(values map[string]struct{}, raw string) {
	_, rawQuery, ok := strings.Cut(raw, "?")
	if !ok {
		return
	}
	rawQuery, _, _ = strings.Cut(rawQuery, "#")
	for pair := range strings.SplitSeq(rawQuery, "&") {
		rawKey, rawValue, _ := strings.Cut(pair, "=")
		key, err := url.QueryUnescape(rawKey)
		if err != nil {
			continue
		}
		value, err := url.QueryUnescape(rawValue)
		if !isSensitiveKey(key, value) {
			continue
		}
		addSecret(values, rawValue)
		if err == nil {
			addSecret(values, value)
		}
	}
}

func addSecret(values map[string]struct{}, value string) {
	if value != "" {
		values[value] = struct{}{}
	}
}

func escapeControls(text string) string {
	var out strings.Builder
	for len(text) > 0 {
		r, size := utf8.DecodeRuneInString(text)
		if r == utf8.RuneError && size == 1 {
			fmt.Fprintf(&out, `\x%02x`, text[0])
			text = text[1:]
			continue
		}
		text = text[size:]
		switch {
		case r == '\n' || r == '\t':
			out.WriteRune(r)
		case unicode.IsControl(r):
			if r <= 0xff {
				fmt.Fprintf(&out, `\x%02x`, r)
			} else {
				fmt.Fprintf(&out, `\u%04x`, r)
			}
		default:
			out.WriteRune(r)
		}
	}
	return out.String()
}
