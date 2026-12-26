package dburldisplay

import (
	"context"
	"regexp"
	"slices"
	"strings"
	"sync"

	"ptah.run/internal/secretmask"
)

type errorRedactionKey struct{}

// errorAddresses holds the addresses a command opened, the secrets it learned
// and the rules that hide a text of their own. A mutex protects the lists
// because a command may open several databases concurrently.
type errorAddresses struct {
	mu      sync.Mutex
	urls    []string
	secrets []string
	rules   []func(string) string
}

// WithErrorRedaction gives one command a private set of database addresses to
// redact from its diagnostics. The set lives only as long as the command's
// context and is never shared between runs.
func WithErrorRedaction(ctx context.Context) context.Context {
	return context.WithValue(ctx, errorRedactionKey{}, &errorAddresses{})
}

// RecordErrorAddress records an address before a connection is opened, so an
// error from any later statement can be redacted at the command boundary.
func RecordErrorAddress(ctx context.Context, dbURL string) {
	if ctx == nil || dbURL == "" {
		return
	}
	addresses, ok := ctx.Value(errorRedactionKey{}).(*errorAddresses)
	if !ok {
		return
	}
	addresses.mu.Lock()
	addresses.urls = append(addresses.urls, dbURL)
	addresses.mu.Unlock()
}

// RecordErrorSecrets records values a command holds secret, so an error from
// any later step that quotes one is redacted at the command boundary as a
// password is: each of five characters or more wherever it occurs, and a
// shorter one where it stands as a credential.
func RecordErrorSecrets(ctx context.Context, secrets []string) {
	if ctx == nil || len(secrets) == 0 {
		return
	}
	addresses, ok := ctx.Value(errorRedactionKey{}).(*errorAddresses)
	if !ok {
		return
	}
	addresses.mu.Lock()
	addresses.secrets = append(addresses.secrets, secrets...)
	addresses.mu.Unlock()
}

// RecordErrorRule adds hide to what [RedactRecordedText] does to a text, for a
// secret that stands in a text of its own, such as a statement, and that the
// owner of that text hides. It returns the context to use from here on, which
// is ctx itself unless ctx records nothing yet: a caller of the library then
// gets a set of its own, for the text written below it.
func RecordErrorRule(ctx context.Context, hide func(string) string) context.Context {
	addresses, ok := ctx.Value(errorRedactionKey{}).(*errorAddresses)
	if !ok {
		ctx = WithErrorRedaction(ctx)
		addresses, _ = ctx.Value(errorRedactionKey{}).(*errorAddresses)
	}
	addresses.mu.Lock()
	addresses.rules = append(addresses.rules, hide)
	addresses.mu.Unlock()
	return ctx
}

// hostDSN is a go-sql-driver DSN, or a URL typed without its scheme, whose host
// follows the credentials: a user name, a ":", and the host after the last "@".
var hostDSN = regexp.MustCompile(`^[^\s:@/]+:.+@[A-Za-z0-9.-]*(?::[0-9]+)?(?:/|$)`)

// RecordErrorArguments records the addresses among the arguments a person typed
// after a command's name, so an error that quotes an argument shows it as an
// error about --db-url shows its value. A command knows the address it opens,
// and an argument it refuses before that, such as a URL given without its flag,
// is quoted by whichever part of the program refused it.
//
// An address is a URL with a scheme, a go-sql-driver DSN or a keyword/value
// string that names a password beside a host, a database or a user, alone, as
// the value of a flag, or after a "=". Any other argument records nothing.
func RecordErrorArguments(ctx context.Context, args []string) {
	for _, arg := range args {
		RecordErrorAddress(ctx, argumentAddress(arg))
	}
}

// argumentAddress is the address with a secret that arg holds, or "".
func argumentAddress(arg string) string {
	scheme := addressScheme.FindStringIndex(arg)
	switch {
	case scheme != nil && (scheme[0] == 0 || arg[scheme[0]-1] == '=' || strings.HasPrefix(arg, "-")):
		arg = arg[scheme[0]:]
	case strings.HasPrefix(arg, "-"):
		_, arg, _ = strings.Cut(arg, "=")
	}
	isAddress := scheme != nil || driverNetwork.MatchString(arg) || hostDSN.MatchString(arg) ||
		passwordSetting.MatchString(arg) && addressSetting.MatchString(arg)
	if !isAddress || len(Secrets(arg)) == 0 {
		return ""
	}
	return arg
}

// RedactRecordedError removes every secret from the addresses opened under
// ctx, and every secret recorded under it, preserving the original error for
// errors.Is and errors.As.
func RedactRecordedError(ctx context.Context, err error) error {
	if err == nil || ctx == nil {
		return err
	}
	message := err.Error()
	redacted := RedactRecordedText(ctx, message)
	if redacted == message {
		return err
	}
	return redactedError{text: redacted, err: err}
}

// RedactRecordedText is [RedactRecordedError] for a text that is not an
// error's message, such as a field a database server answered with: it takes
// the secrets of the addresses opened under ctx, and the secrets recorded
// under it, out of text, where [RedactError] would take them out.
func RedactRecordedText(ctx context.Context, text string) string {
	if ctx == nil {
		return text
	}
	addresses, ok := ctx.Value(errorRedactionKey{}).(*errorAddresses)
	if !ok {
		return text
	}
	addresses.mu.Lock()
	urls := slices.Clone(addresses.urls)
	secrets := slices.Clone(addresses.secrets)
	rules := slices.Clone(addresses.rules)
	addresses.mu.Unlock()
	for _, hide := range rules {
		text = hide(text)
	}
	var pieces, users []string
	for _, dbURL := range urls {
		_, hidden := Layout(dbURL)
		secrets = append(secrets, hidden.secrets...)
		pieces = append(pieces, hidden.pieces...)
		users = append(users, hidden.users...)
	}
	return secretmask.MaskPieces(text, secrets, pieces, users, redactedPassword)
}
