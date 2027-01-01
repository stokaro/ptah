package agenttarget

import (
	"net/url"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/dburlext/builtin"
	"ptah.run/internal/secretmask"
)

// boundAddress is the part of an address a target is bound to: everything but the
// login, which a secret manager can change while the process runs. Two addresses
// with the same bound part open the same database.
//
// The login is taken out of the address as it is written, and only where every
// parser finds it in the same place. The display of an address is no measure: it
// hides more than a driver takes for a login, so two databases can have one
// display. Where the login cannot be told from the rest, the bound part is the
// whole address, and unclear reports that an "@" or a "#" in it can be the reason.
func boundAddress(address string) (bound string, unclear bool) {
	if mysqlURL, err := atlasurl.ParseMySQLURL(address); err == nil {
		return boundMySQLAddress(mysqlURL), false
	}
	scheme, rest, found := strings.Cut(address, "://")
	parsed, err := atlasurl.Parse(address)
	if !found || err != nil || !readOneWay(address, parsed) {
		return address, strings.ContainsAny(address, "@#")
	}
	if parsed.User != nil {
		_, rest, _ = strings.Cut(rest, "@")
	}
	if loginSelectsDatabase(parsed) {
		rest = parsed.User.Username() + "@" + rest
	}
	location, query, hasQuery := strings.Cut(rest, "?")
	if hasQuery {
		location += "?" + withoutSecretParameters(query)
	}
	return scheme + "://" + location, false
}

// boundMySQLAddress is the driver's own reading of the address without its
// login. No database name leaves the connection on the whole server, where the
// account decides what it holds.
func boundMySQLAddress(address atlasurl.MySQLURL) string {
	config := address.DriverConfig()
	config.Passwd = ""
	if config.DBName != "" {
		config.User = ""
	}
	certificate, key := address.ClientCertificate()
	return strings.Join([]string{address.Dialect(), config.FormatDSN(), address.CAFile(), certificate, key}, "\x00")
}

// readOneWay reports whether the parts of the address are where every parser looks
// for them. An "@" beside the one that ends the login is not: net/url ends the
// login at the last one before the path, and pgx at the first one, which it also
// finds in a query. A "#" starts a fragment for net/url, and belongs to the
// database name for pgx.
func readOneWay(address string, parsed *url.URL) bool {
	loginEnds := 0
	if parsed.User != nil {
		loginEnds = 1
	}
	return strings.Count(address, "@") == loginEnds && !strings.Contains(address, "#")
}

// loginSelectsDatabase reports whether the user name is part of what the address
// selects: an engine whose accounts own the default schema, or an address that
// names no database, which PostgreSQL reads as the one called after the user.
func loginSelectsDatabase(parsed *url.URL) bool {
	if parsed.User == nil {
		return false
	}
	described, known := platform.Lookup(parsed.Scheme)
	if !known || described.DevRealm.AccountSchema {
		return true
	}
	reader := builtin.Lookup(parsed.Scheme).Endpoints
	if reader == nil {
		return strings.Trim(parsed.Path, "/") == ""
	}
	selection, err := reader.Select(parsed, described)
	return err != nil || selection.Database == ""
}

// withoutSecretParameters leaves out the parameters that hold a password or a
// token. The others stay as they are written and in their order, since an
// encoding two parsers read differently is a difference.
func withoutSecretParameters(rawQuery string) string {
	if strings.Contains(rawQuery, ";") {
		return rawQuery
	}
	pairs := slices.DeleteFunc(strings.Split(rawQuery, "&"), func(pair string) bool {
		key, value, _ := strings.Cut(pair, "=")
		name, err := url.QueryUnescape(key)
		return err == nil && holdsLogin(name, value)
	})
	return strings.Join(pairs, "&")
}

// holdsLogin reports a parameter whose value is a credential. A name with "key"
// in it is left out of the rule: it can name a file, or a keyspace, which is a
// database.
func holdsLogin(name, value string) bool {
	return secretmask.IsSecretParameter(name, value) && !strings.Contains(strings.ToLower(name), "key")
}
