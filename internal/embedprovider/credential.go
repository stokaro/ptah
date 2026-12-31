package embedprovider

import (
	"errors"
	"fmt"
	"os"
	"strings"

	"ptah.run/internal/modelendpoint"
)

// CredentialRef names where a credential lives, and never what it is.
//
// The epic's rule is that keys must not appear in project configuration, process
// arguments, logs, state tables, reports, MCP resources, Assist messages,
// session exports or OCI artifacts. A reference satisfies all nine at once
// because the value never enters the configuration in the first place: it is
// read at the moment of use and not kept.
//
// The zero value is a valid reference meaning "no credential", which is what a
// local endpoint usually needs.
type CredentialRef struct {
	// Scheme is where to look: "env" or "file".
	Scheme string
	// Locator is the variable name or path.
	Locator string
}

// Errors a caller distinguishes when resolving one.
var (
	// ErrCredentialUnset is a reference whose source holds nothing.
	ErrCredentialUnset = errors.New("credential reference resolves to nothing")
	// ErrCredentialScheme is a scheme this build does not support.
	ErrCredentialScheme = errors.New("unsupported credential reference scheme")
	// ErrCredentialUnusable is any credential that could not be resolved, and
	// it is what a caller asks about when the question is "did anything leave
	// this process". Every resolution failure satisfies it -- an unset
	// variable, an unreadable or world-readable file, a scheme this build does
	// not know -- so a caller does not have to enumerate them.
	ErrCredentialUnusable = errors.New("the credential could not be resolved")
)

// ParseCredentialRef reads a reference in `scheme:locator` form.
//
// An empty string is the absent credential, which a local endpoint may want and
// a hosted one will fail on later with the endpoint's own answer rather than
// with a guess made here.
//
// A refusal repeats no part of the value: what stands where a reference belongs
// is often the credential, and the text before its first colon is part of it.
func ParseCredentialRef(raw string) (CredentialRef, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return CredentialRef{}, nil
	}
	scheme, locator, found := strings.Cut(trimmed, ":")
	scheme = strings.ToLower(strings.TrimSpace(scheme))
	if !found || scheme != "env" && scheme != "file" {
		return CredentialRef{}, fmt.Errorf(
			"%w: the value is not env:NAME or file:/path; it is not repeated here, because it can be the credential itself",
			ErrCredentialScheme)
	}
	if strings.TrimSpace(locator) == "" {
		return CredentialRef{}, fmt.Errorf(
			"%w: %s: names nothing; write env:NAME or file:/path", ErrCredentialScheme, scheme)
	}
	return CredentialRef{Scheme: scheme, Locator: strings.TrimSpace(locator)}, nil
}

// Set reports whether a credential was configured at all.
func (r CredentialRef) Set() bool {
	return r.Scheme != ""
}

// String renders the reference for display and for the run's record.
//
// It is the LOCATOR, which is the point: a report saying `env:PTAH_EMBED_TOKEN`
// tells an operator where to look without telling a reader what the token is.
func (r CredentialRef) String() string {
	if !r.Set() {
		return ""
	}
	return r.Scheme + ":" + r.Locator
}

// Resolve reads the credential.
//
// The value is returned and not retained. Nothing in this package stores it,
// and a caller that keeps it beyond the request it authorizes has undone the
// reason references exist.
func (r CredentialRef) Resolve() (string, error) {
	value, err := r.resolve()
	if err != nil {
		// Marked at the one funnel every resolution passes through, so a
		// caller can ask "was anything sent?" without enumerating the ways a
		// credential can fail -- an enumeration that would go stale the moment
		// a fourth way is added. The message is unchanged: the marker is a
		// wrapper that renders as what it wraps (stokaro/ptah#2641).
		return "", unusableCredential{err: err}
	}
	return value, nil
}

// resolve is the resolution itself, without the marking.
func (r CredentialRef) resolve() (string, error) {
	if !r.Set() {
		return "", nil
	}
	switch r.Scheme {
	case "env":
		return usableValue(os.Getenv(r.Locator),
			"environment variable "+r.Locator, "is unset or empty")
	case "file":
		return r.resolveFile()
	default:
		return "", fmt.Errorf("%w: want env or file", ErrCredentialScheme)
	}
}

// unusableCredential marks an error as a credential that could not be used,
// which is the same as saying nothing was sent.
//
// A wrapper type rather than a wrapping verb because the message must not
// change: these strings tell an operator which file to chmod and which variable
// to export, and prefixing them with a category would say the same thing twice.
type unusableCredential struct{ err error }

// Error renders exactly what it wraps.
func (e unusableCredential) Error() string { return e.err.Error() }

// Unwrap keeps the specific sentinels reachable.
func (e unusableCredential) Unwrap() error { return e.err }

// Is answers for the marker itself.
func (e unusableCredential) Is(target error) bool { return target == ErrCredentialUnusable }

// resolveFile reads a credential file, refusing one the filesystem lets others
// read where the filesystem can be asked.
//
// A token in a world-readable file is a token every process on the host has,
// and reading it anyway would make Ptah the reason it leaked. Whether that can
// be established at all is a property of the platform, which is why the refusal
// lives behind FilePermissionsEnforced rather than in this function.
func (r CredentialRef) resolveFile() (string, error) {
	info, err := os.Stat(r.Locator)
	if err != nil {
		return "", fmt.Errorf("read credential file %s: %w", r.Locator, err)
	}
	if err := refuseReadableBeyondOwner(r.Locator, info); err != nil {
		return "", err
	}
	body, err := os.ReadFile(r.Locator) //gosec:disable G304 -- the operator named this file as the credential source
	if err != nil {
		return "", fmt.Errorf("read credential file %s: %w", r.Locator, err)
	}
	return usableValue(string(body), "credential file "+r.Locator, "is empty")
}

// usableValue is the credential a source holds. Every source gives the same
// result for the same bytes, and the errors name the source and never the value.
func usableValue(raw, source, empty string) (string, error) {
	value, err := modelendpoint.Credential(raw)
	if err != nil {
		return "", fmt.Errorf("%s %w", source, err)
	}
	if value == "" {
		return "", fmt.Errorf("%w: %s %s", ErrCredentialUnset, source, empty)
	}
	return value, nil
}
