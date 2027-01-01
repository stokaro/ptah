package atlasurl

import (
	"errors"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"strings"
)

// This file reads the TLS parameters Ptah owns in a MySQL-family URL.
//
// `ssl-ca` names a PEM file of certificate authorities the server's
// certificate is verified against, for this connection only. The spelling is
// the MySQL and MariaDB client option for the same file (`mysql --ssl-ca`), and
// the parameter the Atlas URL documentation names for a custom CA. The pinned
// community binary v1.3.0 does not apply it: measured against MySQL 26.10 with
// a server certificate signed by a private CA, the parameter reaches the server
// as a session variable and the connection fails with Error 1064, or, under
// tls=true, the handshake fails against the system roots whichever CA the
// parameter names.
//
// `ssl-mode` says which checks the server's certificate has to pass, in the
// words of the MySQL client option: VERIFY_IDENTITY is every check, as without
// the parameter, VERIFY_CA leaves out the comparison of the host name, and
// REQUIRED leaves out every check and keeps the encryption. The community binary
// v1.4.0 sends it to the server too, which answers Error 1064.
//
// go-sql-driver never sees these parameters. It reads every parameter it does
// not know as a system variable to SET, and a name with a hyphen is never a
// valid one. Ptah reads the CA bundle, client certificate, private key and mode
// itself. It refuses any other ssl- parameter before opening the connection.

// mysqlCAParam names the CA bundle of a MySQL-family URL.
const mysqlCAParam = "ssl-ca"

const (
	mysqlCertParam = "ssl-cert"
	mysqlKeyParam  = "ssl-key"
	mysqlModeParam = "ssl-mode"
)

// The values of ssl-mode, as [mysqlMode] spells them. Each refuses a connection
// without TLS. The client's other modes accept one, and the driver's tls
// parameter sets those.
const (
	mysqlRequired       = "REQUIRED"
	mysqlVerifyCA       = "VERIFY_CA"
	mysqlVerifyIdentity = "VERIFY_IDENTITY"
)

// mysqlModes lists the values in a refusal.
const mysqlModes = mysqlRequired + ", " + mysqlVerifyCA + " or " + mysqlVerifyIdentity

// mysqlMode is a value of ssl-mode in the spelling of the MySQL client. Case
// does not matter, and "-" is read as "_", as in the parameter names.
func mysqlMode(value string) string {
	return strings.ReplaceAll(strings.ToUpper(value), "-", "_")
}

// mysqlOwnedParamPrefix starts every parameter Ptah reads out of a
// MySQL-family URL before the driver is handed the rest, compared as
// [mysqlOwnedKey] spells it.
const mysqlOwnedParamPrefix = "ssl-"

// mysqlOwnedKey is a parameter name as Ptah compares it with its own:
// lowercase, with "_" read as "-", as MySQL reads `ssl_ca` and `ssl-ca` as one
// option. SSL-CA and ssl_ca would otherwise reach the driver, which sends
// them to the server as `SET ssl_ca=...`, and the server's error and log
// would carry the path.
func mysqlOwnedKey(key string) string {
	return strings.ReplaceAll(strings.ToLower(key), "_", "-")
}

// mysqlOwnedParams is what a MySQL-family URL's query holds of Ptah's
// parameters.
type mysqlOwnedParams struct {
	// values keeps every spelling under its canonical name, including repeats.
	values url.Values
	// unsupported is the first ssl- parameter Ptah does not read.
	unsupported string
	// unreadable names the first file with invalid query escaping.
	unreadable string
}

// verifying names the parameter a refusal is about: the first of those that
// ask for a verified server.
func (p mysqlOwnedParams) verifying() string {
	for _, name := range []string{mysqlCAParam, mysqlCertParam} {
		if p.values.Has(name) {
			return name
		}
	}
	return mysqlModeParam
}

// mode is the value of ssl-mode, or "" without the parameter.
func (p mysqlOwnedParams) mode() string {
	return mysqlMode(p.values.Get(mysqlModeParam))
}

// skipsHostName reports whether the mode leaves out the host name.
func (p mysqlOwnedParams) skipsHostName() bool {
	return p.mode() == mysqlVerifyCA || p.mode() == mysqlRequired
}

// mysqlDriverTLSParam is the driver's own TLS parameter, and mysqlSkipVerify its
// pair for the level of ssl-mode=REQUIRED.
const (
	mysqlDriverTLSParam = "tls"
	mysqlSkipVerify     = mysqlDriverTLSParam + "=skip-verify"
)

// cutMySQLOwnedParams takes Ptah's parameters out of a raw query and returns
// the rest as written, byte for byte, for the driver.
//
// ssl-mode=REQUIRED is the one the driver knows, as tls=skip-verify, so the
// query asks the driver for that level unless it sets tls itself. The pair goes
// first: the driver obeys the last one, so a tls this function does not
// recognize still decides, and the parser refuses one that contradicts the mode.
//
// It is the one recognizer of those parameters for all three URL forms, so a
// form cannot hand the driver a parameter another form takes out.
func cutMySQLOwnedParams(rawQuery string) (string, mysqlOwnedParams) {
	var owned mysqlOwnedParams
	if rawQuery == "" {
		return "", owned
	}
	var kept []string
	for pair := range strings.SplitSeq(rawQuery, "&") {
		rawKey, rawValue, _ := strings.Cut(pair, "=")
		key, err := url.QueryUnescape(rawKey)
		if err != nil || !strings.HasPrefix(mysqlOwnedKey(key), mysqlOwnedParamPrefix) {
			kept = append(kept, pair)
			continue
		}
		param := mysqlOwnedKey(key)
		if !slices.Contains([]string{mysqlCAParam, mysqlCertParam, mysqlKeyParam, mysqlModeParam}, param) {
			if owned.unsupported == "" {
				owned.unsupported = key
			}
			continue
		}
		value, err := url.QueryUnescape(rawValue)
		switch {
		case err != nil && param == mysqlModeParam:
			// As written it is no mode, and the refusal says which ones are.
			value = rawValue
		case err != nil && owned.unreadable == "":
			owned.unreadable = param
		}
		if owned.values == nil {
			owned.values = make(url.Values)
		}
		owned.values.Add(param, value)
	}
	if owned.mode() == mysqlRequired && !slices.ContainsFunc(kept, isMySQLDriverTLS) {
		kept = slices.Insert(kept, 0, mysqlSkipVerify)
	}
	return strings.Join(kept, "&"), owned
}

// isMySQLDriverTLS reports whether pair names the driver's tls parameter. The
// driver passes over a name with no "=", but a URL written again from its query
// spells it "tls=", so both are one case here, and REQUIRED refuses it.
func isMySQLDriverTLS(pair string) bool {
	name, _, _ := strings.Cut(pair, "=")
	return name == mysqlDriverTLSParam
}

// rawMySQLOwnedParams reads Ptah's parameters out of a URL that no reader can
// split, so that a URL refused for another reason still reports the ssl-ca it
// names. Where such a URL's query starts is not known, so everything after its
// first "?" is read as the query.
func rawMySQLOwnedParams(rawURL string) mysqlOwnedParams {
	_, query, _ := strings.Cut(rawURL, "?")
	_, owned := cutMySQLOwnedParams(query)
	return owned
}

// splitMySQLDriverQuery splits go-sql-driver's own form at the "?" that starts
// its parameters.
//
// The driver finds that "?" after the last "/" of the DSN, which is the
// database separator only when no parameter value holds a "/". A CA path
// always does, so the parameters are found from the other end: after the
// network address, `tcp(...)` or `unix(...)`, and the "/" that follows it.
// It reports false when the DSN has no such shape, and the driver then says
// what is wrong with it.
func splitMySQLDriverQuery(dsn string) (head, query string, ok bool) {
	open := -1
	for _, network := range []string{"tcp(", "unix("} {
		at := -1
		switch {
		case strings.HasPrefix(dsn, network):
			at = 0
		case strings.Contains(dsn, "@"+network):
			at = strings.Index(dsn, "@"+network) + 1
		}
		if at >= 0 && (open < 0 || at < open) {
			open = at
		}
	}
	if open < 0 {
		return dsn, "", false
	}
	closing := strings.Index(dsn[open:], ")/")
	if closing < 0 {
		return dsn, "", false
	}
	databaseStart := open + closing + len(")/")
	question := strings.IndexByte(dsn[databaseStart:], '?')
	if question < 0 {
		return dsn, "", true
	}
	return dsn[:databaseStart+question], dsn[databaseStart+question+1:], true
}

// joinMySQLQuery appends a raw query to a DSN that carries none. The caller
// knows that it carries none: the text cannot say, because a password may
// hold a "?".
func joinMySQLQuery(dsn, rawQuery string) string {
	if rawQuery == "" {
		return dsn
	}
	// The driver splits the database at the last slash in the entire DSN.
	return dsn + "?" + strings.ReplaceAll(rawQuery, "/", "%2F")
}

// NamesMySQLCABundle reports whether rawURL is a MySQL-family URL whose query
// names a CA bundle, in any spelling of ssl-ca, including a URL the parser
// refuses for another reason. Where the URL cannot be split into its parts at
// all, as with a password holding a malformed percent escape, everything after
// its first "?" is read as the query, so the answer errs toward true.
//
// Ptah's MySQL connector is what applies the bundle. Code that hands such a
// URL to anything else, such as a provider that serves the engine, refuses it
// instead: nothing else is known to verify the server against the bundle.
func NamesMySQLCABundle(rawURL string) bool {
	_, owned, _ := readMySQLURL(rawURL)
	return owned.values.Has(mysqlCAParam)
}

// NamesMySQLClientCertificate reports either half of a client certificate
// configuration, even if the pair is incomplete or the URL is malformed.
func NamesMySQLClientCertificate(rawURL string) bool {
	_, owned, _ := readMySQLURL(rawURL)
	return owned.values.Has(mysqlCertParam) || owned.values.Has(mysqlKeyParam)
}

// NamesMySQLTLSMode reports whether rawURL is a MySQL-family URL whose query
// names ssl-mode, in any spelling and with any value, and reads a URL the
// parser refuses as [NamesMySQLCABundle] does. Every mode asks for TLS, which
// nothing but Ptah's connector is known to apply from this parameter.
func NamesMySQLTLSMode(rawURL string) bool {
	_, owned, _ := readMySQLURL(rawURL)
	return owned.values.Has(mysqlModeParam)
}

// errUnsupportedSSLParam is the reason for an ssl- parameter Ptah does not read.
var errUnsupportedSSLParam = errors.New("is not supported. Ptah reads ssl-ca, ssl-cert, ssl-key and ssl-mode")

// checkTLSParams refuses a TLS setting the rest of the URL contradicts, before
// any connection is attempted. Each refusal names parameters and never quotes
// the URL, so the password cannot reach the message.
func (u MySQLURL) checkTLSParams(owned mysqlOwnedParams) error {
	if err := checkMySQLFiles(owned); err != nil {
		return err
	}
	if err := checkMySQLMode(owned); err != nil {
		return err
	}
	if len(owned.values) == 0 {
		return nil
	}
	param := owned.verifying()
	switch {
	case u.config.Net != "tcp" && owned.skipsHostName():
		return fmt.Errorf("ssl-mode=%s applies to a TCP connection, and the URL names a socket address; "+
			"connect over TCP to use ssl-mode", owned.mode())
	case u.config.Net != "tcp":
		return fmt.Errorf("%s verifies the server's certificate against the host the URL connects to, "+
			"and a socket address names no host; connect over TCP to use %s", param, param)
	case u.verifiedHost() == "" && !owned.skipsHostName():
		return fmt.Errorf("%s verifies the server's certificate against the host the URL connects to, "+
			"and the URL names a port with no host; name the host the server's certificate is issued for, "+
			"as in mysql://app@db.example.com:3306/shop?ssl-ca=/etc/mysql/ca.pem", param)
	}
	if owned.mode() == mysqlRequired {
		if contradiction := u.notRequiredTLS(); contradiction != "" {
			return fmt.Errorf("ssl-mode=REQUIRED asks for TLS with any server certificate, and %s; "+
				"remove one of the two parameters", contradiction)
		}
		return nil
	}
	if contradiction := u.unverifiedTLS(); contradiction != "" {
		return fmt.Errorf("%s asks for TLS with a verified server certificate, and %s; remove one of the two parameters",
			param, contradiction)
	}
	return nil
}

func checkMySQLFiles(owned mysqlOwnedParams) error {
	switch {
	case owned.unsupported != "":
		return fmt.Errorf("the %s parameter %w", owned.unsupported, errUnsupportedSSLParam)
	case len(owned.values[mysqlCAParam]) > 1:
		return errors.New("the ssl-ca parameter is given more than once; name one PEM file of CA certificates")
	case owned.unreadable != "":
		return fmt.Errorf("the %s parameter cannot be read as written; percent-encode a %% in the path as %%25", owned.unreadable)
	case owned.values.Has(mysqlCAParam) && owned.values.Get(mysqlCAParam) == "":
		return errors.New("the ssl-ca parameter is empty; name a PEM file of CA certificates, as in ?ssl-ca=/etc/mysql/ca.pem")
	case owned.values.Has(mysqlCertParam) != owned.values.Has(mysqlKeyParam):
		return errors.New("ssl-cert and ssl-key must be given together")
	}
	for _, name := range []string{mysqlCertParam, mysqlKeyParam} {
		if len(owned.values[name]) > 1 {
			return fmt.Errorf("the %s parameter is given more than once. Name one PEM file", name)
		}
		if owned.values.Has(name) && owned.values.Get(name) == "" {
			return fmt.Errorf("the %s parameter is empty. Name a PEM file", name)
		}
	}
	return nil
}

// checkMySQLMode refuses an ssl-mode that does not say which checks to make.
// VERIFY_CA needs ssl-ca, as in the MySQL client: every public authority signs
// certificates for anybody, so without the host name such a certificate says
// nothing about the server. REQUIRED takes no ssl-ca: the client warns that it
// does not read the file, and whoever named one expects it to be read.
func checkMySQLMode(owned mysqlOwnedParams) error {
	modes := owned.values[mysqlModeParam]
	switch {
	case len(modes) == 0:
		return nil
	case len(modes) > 1:
		return errors.New("the ssl-mode parameter is given more than once; write one mode, " + mysqlModes)
	case modes[0] == "":
		return errors.New("the ssl-mode parameter is empty; write " + mysqlModes)
	}
	switch mode := mysqlMode(modes[0]); {
	case mode != mysqlRequired && mode != mysqlVerifyCA && mode != mysqlVerifyIdentity:
		return errors.New("the ssl-mode parameter takes " + mysqlModes + " only; " +
			"the tls parameter sets the other levels of encryption")
	case mode == mysqlVerifyCA && !owned.values.Has(mysqlCAParam):
		return errors.New("ssl-mode=VERIFY_CA needs ssl-ca, because without the host name only a bundle of your own " +
			"authorities tells the server from another one; name the PEM file, as in ?ssl-ca=/etc/mysql/ca.pem&ssl-mode=VERIFY_CA")
	case mode == mysqlRequired && owned.values.Has(mysqlCAParam):
		return errors.New("ssl-mode=REQUIRED does not verify the server's certificate, and ssl-ca names the authorities " +
			"to verify it against; remove ssl-ca, or verify the server with ssl-mode=VERIFY_CA or VERIFY_IDENTITY")
	}
	return nil
}

// verifiedHost is the host a TCP connection dials, which the server's
// certificate must name unless ssl-mode leaves that out. A URL that names no
// address at all dials the driver's default, 127.0.0.1, and the certificate
// must name that.
func (u MySQLURL) verifiedHost() string {
	host, _, _ := u.HostPort()
	return host
}

// unverifiedTLS says how the URL's driver TLS settings would leave a
// connection unverified, or "" when they do not: tls=true and no tls at all
// are what ssl-ca reads as verified TLS.
func (u MySQLURL) unverifiedTLS() string {
	switch u.config.TLSConfig {
	case "false":
		return "tls=false turns TLS off"
	case "skip-verify":
		return "tls=skip-verify does not verify the certificate"
	case "preferred":
		return "tls=preferred does not verify the certificate and continues unencrypted when the server has no TLS"
	}
	if u.config.AllowFallbackToPlaintext {
		return "allowFallbackToPlaintext=true continues unencrypted when the server has no TLS"
	}
	return ""
}

// notRequiredTLS says how the URL's driver TLS settings ask for another level
// than ssl-mode=REQUIRED, or "" when the driver is at that level, which it
// calls skip-verify. The driver is what applies the level, so nothing else
// passes here. A setting that verifies the server is refused rather than
// dropped.
func (u MySQLURL) notRequiredTLS() string {
	switch u.config.TLSConfig {
	case "":
		return "an empty tls parameter turns TLS off"
	case "false":
		return "tls=false turns TLS off"
	case "preferred":
		return "tls=preferred continues unencrypted when the server has no TLS"
	case "true":
		return "tls=true verifies the server's certificate"
	}
	switch {
	case u.config.AllowFallbackToPlaintext:
		return "allowFallbackToPlaintext=true continues unencrypted when the server has no TLS"
	case u.config.TLSConfig != "skip-verify":
		return "the tls parameter names a TLS configuration of its own"
	}
	return ""
}

// CAFile is the CA bundle the URL's ssl-ca parameter names, as written, or ""
// when it names none. A connection to a URL with one verifies the server's
// certificate against that bundle alone, and refuses to continue without TLS.
// [MySQLURL.TLS] says whether the host name is verified too.
func (u MySQLURL) CAFile() string {
	return u.caFile
}

// ClientCertificate returns the paths to the certificate chain and its
// private key. Both paths are empty when the URL names no client identity.
func (u MySQLURL) ClientCertificate() (certFile, keyFile string) {
	return u.certFile, u.keyFile
}

// OwnsTLS reports whether the URL sets a TLS parameter that Ptah applies
// itself. Of these, [MySQLURL.DSN] says only what ssl-mode=REQUIRED asks for, so
// a connection opened from the DSN alone would not be held to the others.
func (u MySQLURL) OwnsTLS() bool {
	return len(u.ownedParams()) > 0
}

// ownedParams is what the DSN leaves out, by canonical name, for a URL that is
// built from it again.
func (u MySQLURL) ownedParams() map[string]string {
	params := map[string]string{
		mysqlCAParam:   u.caFile,
		mysqlCertParam: u.certFile,
		mysqlKeyParam:  u.keyFile,
		mysqlModeParam: u.mode,
	}
	maps.DeleteFunc(params, func(_, value string) bool { return value == "" })
	return params
}

// MySQLTLS is what a MySQL-family URL demands of the encryption of its
// connection.
type MySQLTLS int

const (
	// MySQLTLSOptional accepts an unencrypted connection: the URL names no tls,
	// turns it off, or falls back to plaintext.
	MySQLTLSOptional MySQLTLS = iota
	// MySQLTLSEncrypted refuses an unencrypted connection and accepts any
	// certificate, as tls=skip-verify and ssl-mode=REQUIRED do. The URL can
	// still name a client certificate, which a program has to be given.
	MySQLTLSEncrypted
	// MySQLTLSVerifiedCA refuses an unencrypted connection and a server whose
	// certificate is not signed by the authorities of [MySQLURL.CAFile], which
	// is never empty here. The certificate may name another host. A program
	// that can only check both, or neither, does not meet this demand.
	MySQLTLSVerifiedCA
	// MySQLTLSVerified refuses an unencrypted connection and a server whose
	// certificate does not name the host, or is not signed by the authorities
	// of [MySQLURL.CAFile], or by the system's where the URL names no file.
	MySQLTLSVerified
)

// TLS is the encryption the URL demands. A program that opens a connection of
// its own to the URL's server, such as mysqldump, has to be held to it: the
// driver refuses a server that does not meet it, and the program knows nothing
// of the URL.
func (u MySQLURL) TLS() MySQLTLS {
	switch {
	case u.mode == mysqlRequired:
		return MySQLTLSEncrypted
	case u.mode == mysqlVerifyCA:
		return MySQLTLSVerifiedCA
	case u.OwnsTLS():
		return MySQLTLSVerified
	case u.config.AllowFallbackToPlaintext:
		return MySQLTLSOptional
	case u.config.TLSConfig == "", u.config.TLSConfig == "false":
		return MySQLTLSOptional
	case u.config.TLSConfig == "skip-verify":
		return MySQLTLSEncrypted
	default:
		return MySQLTLSVerified
	}
}
