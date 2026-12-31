// Package providercatalog identifies official executable providers without
// loading implementations, opening databases, or granting execution permission.
// An entry maps an engine to the identity of its provider and the provider to
// the GitHub repository whose releases install reads. It holds no version and
// no digest: an official provider is installed separately from Ptah.
package providercatalog

import (
	"fmt"
	"net/url"
	"slices"
	"strings"

	"ptah.run/core/platform"
)

// Entry contains recognition and setup metadata, never engine capabilities.
// RepositoryURL is a GitHub repository; its releases are where the provider's
// releases live.
//
// ServerBannerTokens identify a server of the engine that answers on another
// engine's wire, as Spanner's PostgreSQL interface answers a postgres:// URL:
// each is a lower-case substring of the version banner such a server reports.
// They select nothing; see [IdentifyBanner].
type Entry struct {
	EngineID           string   `json:"engine_id"`
	DisplayName        string   `json:"display_name"`
	Aliases            []string `json:"aliases"`
	URLSchemes         []string `json:"url_schemes"`
	ServerBannerTokens []string `json:"server_banner_tokens,omitempty"`
	ProviderID         string   `json:"provider_id"`
	RepositoryURL      string   `json:"repository_url"`
	SetupURL           string   `json:"setup_url"`
}

var entries = []Entry{
	{
		EngineID: "duckdb", DisplayName: "DuckDB", Aliases: make([]string, 0), URLSchemes: []string{"duckdb"},
		ProviderID: "github.com/stokaro/ptah-duckdb-plugin", RepositoryURL: "https://github.com/stokaro/ptah-duckdb-plugin",
		SetupURL: "https://docs.ptah.run/edge/extend/providers/duckdb/",
	},
	{
		EngineID: "mongodb", DisplayName: "MongoDB", Aliases: []string{"mongodb+srv"}, URLSchemes: []string{"mongodb", "mongodb+srv"},
		ProviderID: "github.com/stokaro/ptah-mongodb-plugin", RepositoryURL: "https://github.com/stokaro/ptah-mongodb-plugin",
		SetupURL: "https://docs.ptah.run/edge/extend/providers/mongodb/",
	},
	{
		EngineID: "spanner", DisplayName: "Spanner", Aliases: []string{"cloudspanner", "google-spanner", "google_spanner", "spannerpg"},
		URLSchemes: []string{"spanner", "cloudspanner", "google-spanner"}, ServerBannerTokens: []string{"spanner"},
		ProviderID: "github.com/stokaro/ptah-spanner-plugin", RepositoryURL: "https://github.com/stokaro/ptah-spanner-plugin",
		SetupURL: "https://docs.ptah.run/edge/extend/providers/spanner/",
	},
	{
		EngineID: "ydb", DisplayName: "YDB", Aliases: []string{"ydbs"}, URLSchemes: []string{"ydb", "ydbs"},
		ProviderID: "github.com/stokaro/ptah-ydb-plugin", RepositoryURL: "https://github.com/stokaro/ptah-ydb-plugin",
		SetupURL: "https://docs.ptah.run/edge/extend/providers/ydb/",
	},
}

// Entries returns private copies of the official recognition records.
func Entries() []Entry {
	result := make([]Entry, len(entries))
	for i, entry := range entries {
		result[i] = clone(entry)
	}
	return result
}

// GitHubRepository returns the owner and the name of the GitHub repository
// whose releases are the provider's release source, or false when
// RepositoryURL is not a https://github.com/<owner>/<repo> address.
func (e Entry) GitHubRepository() (owner, repo string, ok bool) {
	rest, onGitHub := strings.CutPrefix(e.RepositoryURL, "https://github.com/")
	owner, repo, split := strings.Cut(strings.TrimSuffix(rest, "/"), "/")
	if !onGitHub || !split || owner == "" || repo == "" || strings.Contains(repo, "/") {
		return "", "", false
	}
	return owner, repo, true
}

// ProviderOnly recognizes, as [Lookup] does, an official engine that no
// built-in implementation of this process serves: the engine is reached only
// through its provider, whether or not one is installed. An official engine
// that a built-in dialect also serves is not one. The answer is recognition
// and authorizes nothing.
//
// A policy that judges a name before any provider is selected, such as the
// strict compatibility mode refusing an engine the community binary has no
// driver for, reads it to tell an engine from a mistake.
func ProviderOnly(selector string) (Entry, bool) {
	entry, found := Lookup(selector)
	if !found || platform.NormalizeDialect(entry.EngineID) != "" {
		return Entry{}, false
	}
	return entry, true
}

// IdentifyBanner returns the provider-only official engine whose
// [Entry.ServerBannerTokens] the version banner a server reported carries,
// compared without regard to case.
//
// A connection that reached such a server through another engine's URL has
// identified an engine Ptah serves only through its provider, and must stop
// before it reads, plans or writes through the engine the URL named. The
// answer is identification and selects no provider: the provider is chosen
// from the URL, before anything connects.
func IdentifyBanner(banner string) (Entry, bool) {
	lower := strings.ToLower(banner)
	for _, entry := range entries {
		if platform.NormalizeDialect(entry.EngineID) != "" {
			continue
		}
		if slices.ContainsFunc(entry.ServerBannerTokens, func(token string) bool { return strings.Contains(lower, token) }) {
			return clone(entry), true
		}
	}
	return Entry{}, false
}

// Lookup recognizes an explicit engine name, provider ID, database URL, or
// docker dev-database URL. It does not infer an engine from SQL or a filename.
func Lookup(selector string) (Entry, bool) {
	name := strings.ToLower(strings.TrimSpace(selector))
	for _, entry := range entries {
		if name == entry.EngineID || name == entry.ProviderID || slices.Contains(entry.Aliases, name) {
			return clone(entry), true
		}
	}
	scheme, found := urlScheme(name)
	if !found {
		return Entry{}, false
	}
	if scheme == "docker" || strings.HasPrefix(scheme, "docker+") {
		parsed, err := url.Parse(name)
		if err != nil {
			return Entry{}, false
		}
		return Lookup(parsed.Hostname())
	}
	for _, entry := range entries {
		if slices.Contains(entry.URLSchemes, scheme) {
			return clone(entry), true
		}
	}
	return Entry{}, false
}

// urlScheme reads the scheme of a lower-cased database URL. The scheme is all
// recognition needs, and the provider that owns it parses the rest: a MongoDB
// seed list such as `mongodb://a:27017,b:27017/app` is a valid address that
// net/url refuses, so an address net/url cannot parse is read for a
// `scheme://` prefix instead.
func urlScheme(name string) (string, bool) {
	if parsed, err := url.Parse(name); err == nil {
		return parsed.Scheme, parsed.Scheme != ""
	}
	scheme, _, found := strings.Cut(name, "://")
	if !found || scheme == "" || scheme[0] < 'a' || scheme[0] > 'z' || strings.ContainsFunc(scheme, notSchemeRune) {
		return "", false
	}
	return scheme, true
}

// notSchemeRune reports whether r is outside what RFC 3986 section 3.1 allows
// in a lower-cased scheme: letters, digits, "+", "-" and ".".
func notSchemeRune(r rune) bool {
	return (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '+' && r != '-' && r != '.'
}

// CheckOwnership refuses another provider's claim to an official engine or
// alias. Third-party engine names need no catalog entry or host release.
func CheckOwnership(providerID, engineID string, aliases []string) error {
	names := append([]string{engineID}, aliases...)
	for _, name := range names {
		entry, known := Lookup(name)
		if known && engineID != entry.EngineID {
			return fmt.Errorf("official engine name %q must resolve to %q", name, entry.EngineID)
		}
		if known && entry.ProviderID != providerID {
			return fmt.Errorf("provider %q cannot claim %q: the official owner is %q", providerID, name, entry.ProviderID)
		}
	}
	return nil
}

func clone(entry Entry) Entry {
	entry.Aliases = slices.Clone(entry.Aliases)
	entry.URLSchemes = slices.Clone(entry.URLSchemes)
	entry.ServerBannerTokens = slices.Clone(entry.ServerBannerTokens)
	return entry
}
