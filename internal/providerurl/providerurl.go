// Package providerurl reads which engine a database or dev-database URL names
// when an executable provider may serve it. The built-in dialect table answers
// for the engines Ptah ships; an engine a provider serves is named only by the
// selection on the command's context, which is where this package reads it.
//
// It starts nothing and opens no connection: a lazy provider session lists the
// URL schemes it would serve without starting a process.
package providerurl

import (
	"context"
	"net/url"
	"strings"

	"ptah.run/dbschema"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/connector"
	"ptah.run/internal/devdocker"
	"ptah.run/internal/urlname"
)

// Provided returns the target an executable provider serves for rawURL under
// ctx, and whether one does: the engine a docker URL names when a provider
// provisions that engine's dev databases, or the target the URL's scheme is
// registered to. The scheme is compared lower-cased. A `scheme://` address
// is matched by its scheme as text, since the provider that owns the scheme
// parses the rest, such as a seed list net/url refuses.
func Provided(ctx context.Context, rawURL string) (string, bool) {
	if engine, owned := devdocker.ExternalEngine(ctx, rawURL); owned {
		return engine, true
	}
	scheme, written := connector.URLScheme(strings.TrimSpace(rawURL))
	if !written {
		parsed, err := url.Parse(strings.TrimSpace(rawURL))
		if err != nil || parsed.Scheme == "" {
			return "", false
		}
		scheme = strings.ToLower(parsed.Scheme)
	}
	target, served := dbschema.NativeSources(ctx)[scheme]
	return target, served
}

// Dialect returns the dialect or engine rawURL names: the target a provider
// serves for it under ctx, or the built-in dialect [atlasurl.DialectFromURL]
// reads, with its error for a URL that names neither.
func Dialect(ctx context.Context, rawURL string) (string, error) {
	return DialectFromFlag(ctx, rawURL, "--dev-url")
}

// DialectFromFlag names the caller's flag when a built-in URL cannot be read.
func DialectFromFlag(ctx context.Context, rawURL, flag string) (string, error) {
	if target, served := Provided(ctx, rawURL); served {
		return target, nil
	}
	return atlasurl.DialectFromFlag(rawURL, flag)
}

// ValidateDialectMatch is [atlasurl.ValidateDialectMatch] for a run that may
// have selected an executable provider: a URL the provider serves names the
// provider's target, and matches when that target is the target database's.
func ValidateDialectMatch(ctx context.Context, rawURL, targetDialect string, names urlname.Names) error {
	if target, served := Provided(ctx, rawURL); served {
		if target != targetDialect {
			return names.DialectMismatch(target, targetDialect)
		}
		return nil
	}
	return atlasurl.ValidateDialectMatch(rawURL, targetDialect, names)
}
