package atlasurl_test

import (
	"crypto/tls"
	"testing"

	qt "github.com/frankban/quicktest"
	mysqldriver "github.com/go-sql-driver/mysql"

	"ptah.run/internal/atlasurl"
)

// TestParseMySQLURL_TLSMode_HappyPath reads the level of verification a URL
// asks for. A URL renamed or rendered from it asks for the same level, and the
// driver never sees the parameter.
func TestParseMySQLURL_TLSMode_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		rawURL string
		want   atlasurl.MySQLTLS
		// wantRenamed is the URL of the database other on the same server.
		wantRenamed string
	}{
		{
			name:        "ssl-ca alone verifies the host name",
			rawURL:      "mysql://app@db:3306/shop?ssl-ca=/ca.pem",
			want:        atlasurl.MySQLTLSVerified,
			wantRenamed: "mysql://app@db:3306/other?ssl-ca=/ca.pem",
		},
		{
			name:        "VERIFY_IDENTITY",
			rawURL:      "mysql://app@db:3306/shop?ssl-ca=/ca.pem&ssl-mode=VERIFY_IDENTITY",
			want:        atlasurl.MySQLTLSVerified,
			wantRenamed: "mysql://app@db:3306/other?ssl-ca=/ca.pem&ssl-mode=VERIFY_IDENTITY",
		},
		{
			name:        "VERIFY_IDENTITY with the system's authorities",
			rawURL:      "maria://app@tcp(db:3306)/shop?ssl-mode=verify-identity",
			want:        atlasurl.MySQLTLSVerified,
			wantRenamed: "maria://app@tcp(db:3306)/other?ssl-mode=VERIFY_IDENTITY",
		},
		{
			name:        "VERIFY_CA",
			rawURL:      "mysql://app@db:3306/shop?ssl-mode=VERIFY_CA&ssl-ca=/ca.pem",
			want:        atlasurl.MySQLTLSVerifiedCA,
			wantRenamed: "mysql://app@db:3306/other?ssl-mode=VERIFY_CA&ssl-ca=/ca.pem",
		},
		{
			name:        "VERIFY_CA beside tls=true",
			rawURL:      "mariadb://app@db:3306/shop?tls=true&SSL_MODE=Verify-Ca&ssl-ca=/ca.pem",
			want:        atlasurl.MySQLTLSVerifiedCA,
			wantRenamed: "mariadb://app@db:3306/other?tls=true&SSL_MODE=Verify-Ca&ssl-ca=/ca.pem",
		},
		{
			name:        "VERIFY_CA with an escaped underscore",
			rawURL:      "mysql://app@db:3306/shop?ssl%2Dmode=VERIFY%5FCA&ssl-ca=/ca.pem",
			want:        atlasurl.MySQLTLSVerifiedCA,
			wantRenamed: "mysql://app@db:3306/other?ssl%2Dmode=VERIFY%5FCA&ssl-ca=/ca.pem",
		},
		{
			name:        "VERIFY_CA and a client certificate in the driver form",
			rawURL:      "maria://app@tcp(db:3306)/shop?ssl-ca=/ca.pem&ssl-cert=c.pem&ssl-key=k.pem&ssl_mode=verify_ca&parseTime=true",
			want:        atlasurl.MySQLTLSVerifiedCA,
			wantRenamed: "maria://app@tcp(db:3306)/other?parseTime=true&ssl-ca=%2Fca.pem&ssl-cert=c.pem&ssl-key=k.pem&ssl-mode=VERIFY_CA",
		},
		{
			name:        "REQUIRED",
			rawURL:      "mysql://app@db:3306/shop?ssl-mode=REQUIRED",
			want:        atlasurl.MySQLTLSEncrypted,
			wantRenamed: "mysql://app@db:3306/other?ssl-mode=REQUIRED",
		},
		{
			name:        "REQUIRED beside tls=skip-verify, the same level",
			rawURL:      "mysql://app@:3306/shop?tls=skip-verify&ssl_mode=required",
			want:        atlasurl.MySQLTLSEncrypted,
			wantRenamed: "mysql://app@:3306/other?tls=skip-verify&ssl_mode=required",
		},
		{
			name:        "REQUIRED and a client certificate in the driver form",
			rawURL:      "mariadb://app@tcp(db:3306)/shop?ssl-cert=c.pem&ssl-key=k.pem&ssl-mode=REQUIRED",
			want:        atlasurl.MySQLTLSEncrypted,
			wantRenamed: "mariadb://app@tcp(db:3306)/other?tls=skip-verify&ssl-cert=c.pem&ssl-key=k.pem&ssl-mode=REQUIRED",
		},
		{
			name:        "VERIFY_CA and a port with no host",
			rawURL:      "mysql://app@:3306/shop?ssl-ca=/ca.pem&ssl-mode=VERIFY_CA",
			want:        atlasurl.MySQLTLSVerifiedCA,
			wantRenamed: "mysql://app@:3306/other?ssl-ca=/ca.pem&ssl-mode=VERIFY_CA",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := atlasurl.ParseMySQLURL(test.rawURL)

			c.Assert(err, qt.IsNil)
			c.Assert(got.TLS(), qt.Equals, test.want)
			c.Assert(got.OwnsTLS(), qt.IsTrue)
			c.Assert(got.DSN(), qt.Not(qt.Matches), `(?i).*ssl.*`)
			c.Assert(got.WithDatabase("other"), qt.Equals, test.wantRenamed)
			for _, derived := range []string{got.WithDatabase("other"), got.URL().String()} {
				again, err := atlasurl.ParseMySQLURL(derived)
				c.Assert(err, qt.IsNil)
				c.Assert(again.TLS(), qt.Equals, test.want)
				c.Assert(again.CAFile(), qt.Equals, got.CAFile())
				wantCert, wantKey := got.ClientCertificate()
				cert, key := again.ClientCertificate()
				c.Assert([]string{cert, key}, qt.DeepEquals, []string{wantCert, wantKey})
			}
		})
	}
}

// TestParseMySQLURL_TLSMode_HappyPath_Driver hands the driver the level of
// REQUIRED in its own parameter, once, and nothing of the other modes.
func TestParseMySQLURL_TLSMode_HappyPath_Driver(t *testing.T) {
	tests := []struct {
		name  string
		query string
		want  string
		// wantLevel is the driver's reading of the DSN.
		wantLevel string
	}{
		{name: "REQUIRED", query: "ssl-mode=REQUIRED", want: "?tls=skip-verify", wantLevel: "skip-verify"},
		{name: "REQUIRED beside another parameter", query: "parseTime=true&ssl-mode=required", want: "?tls=skip-verify&parseTime=true", wantLevel: "skip-verify"},
		{name: "REQUIRED beside tls=skip-verify", query: "ssl-mode=REQUIRED&tls=skip-verify", want: "?tls=skip-verify", wantLevel: "skip-verify"},
		{name: "REQUIRED and a client certificate", query: "ssl-cert=c&ssl-key=k&ssl-mode=REQUIRED", want: "?tls=skip-verify", wantLevel: "skip-verify"},
		{name: "VERIFY_IDENTITY", query: "ssl-mode=VERIFY_IDENTITY", want: ""},
		{name: "VERIFY_CA", query: "ssl-mode=VERIFY_CA&ssl-ca=ca.pem", want: ""},
		{name: "a client certificate alone", query: "ssl-cert=c&ssl-key=k", want: ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			for _, address := range []string{"mysql://app:p@db:3306/shop?", "mysql://app:p@tcp(db:3306)/shop?"} {
				c := qt.New(t)

				got, err := atlasurl.ParseMySQLURL(address + test.query)

				c.Assert(err, qt.IsNil)
				c.Assert(got.DSN(), qt.Equals, "app:p@tcp(db:3306)/shop"+test.want)
				c.Assert(got.DriverConfig().TLSConfig, qt.Equals, test.wantLevel)
			}
		})
	}
}

// TestMySQLURL_OwnsTLS_DriverParameters leaves a URL without an ssl- parameter
// to the driver, which applies tls itself.
func TestMySQLURL_OwnsTLS_DriverParameters(t *testing.T) {
	tests := []struct {
		name  string
		query string
		want  atlasurl.MySQLTLS
	}{
		{name: "nothing", want: atlasurl.MySQLTLSOptional},
		{name: "tls=preferred", query: "?tls=preferred", want: atlasurl.MySQLTLSOptional},
		{name: "tls=skip-verify", query: "?tls=skip-verify", want: atlasurl.MySQLTLSEncrypted},
		{name: "tls=true", query: "?tls=true", want: atlasurl.MySQLTLSVerified},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := atlasurl.ParseMySQLURL("mysql://app@db:3306/shop" + test.query)

			c.Assert(err, qt.IsNil)
			c.Assert(got.OwnsTLS(), qt.IsFalse)
			c.Assert(got.TLS(), qt.Equals, test.want)
		})
	}
}

// TestParseMySQLURL_TLSMode_FailurePath refuses a mode that says nothing, asks
// for a level Ptah does not verify, or contradicts the rest of the URL. Every
// refusal comes before a connection and repeats no part of the password.
func TestParseMySQLURL_TLSMode_FailurePath(t *testing.T) {
	const (
		unknown  = `invalid mysql URL: the ssl-mode parameter takes REQUIRED, VERIFY_CA or VERIFY_IDENTITY only; the tls parameter sets the other levels of encryption`
		repeated = `invalid mysql URL: the ssl-mode parameter is given more than once; write one mode, REQUIRED, VERIFY_CA or VERIFY_IDENTITY`
		noBundle = `invalid mysql URL: ssl-mode=VERIFY_CA needs ssl-ca, because without the host name only a bundle of your own authorities tells the server from another one; ` +
			`name the PEM file, as in \?ssl-ca=/etc/mysql/ca\.pem&ssl-mode=VERIFY_CA`
		verified = ` asks for TLS with a verified server certificate, and `
		required = `invalid mysql URL: ssl-mode=REQUIRED asks for TLS with any server certificate, and `
		unread   = `invalid mysql URL: ssl-mode=REQUIRED does not verify the server's certificate, and ssl-ca names the authorities to verify it against; ` +
			`remove ssl-ca, or verify the server with ssl-mode=VERIFY_CA or VERIFY_IDENTITY`
	)
	tests := []struct {
		name    string
		query   string
		wantErr string
	}{
		{name: "empty", query: "ssl-ca=/ca.pem&ssl-mode=", wantErr: `invalid mysql URL: the ssl-mode parameter is empty; write REQUIRED, VERIFY_CA or VERIFY_IDENTITY`},
		{name: "no value", query: "ssl-ca=/ca.pem&ssl-mode", wantErr: `invalid mysql URL: the ssl-mode parameter is empty; .*`},
		{name: "twice", query: "ssl-ca=/ca.pem&ssl-mode=VERIFY_CA&ssl-mode=VERIFY_CA", wantErr: repeated},
		{name: "twice in two spellings", query: "ssl-ca=/ca.pem&ssl-mode=VERIFY_CA&SSL_MODE=VERIFY_IDENTITY", wantErr: repeated},
		{name: "REQUIRED with a bundle it would not read", query: "ssl-ca=/ca.pem&ssl-mode=REQUIRED", wantErr: unread},
		{name: "REQUIRED with a bundle and a client certificate", query: "ssl-mode=required&ssl-cert=c&ssl-key=k&ssl_ca=/ca.pem", wantErr: unread},
		{name: "REQUIRED and half a client certificate", query: "ssl-mode=REQUIRED&ssl-cert=c", wantErr: `invalid mysql URL: ssl-cert and ssl-key must be given together`},
		{name: "REQUIRED and tls=false", query: "ssl-mode=REQUIRED&tls=false", wantErr: required + `tls=false turns TLS off; remove one of the two parameters`},
		{name: "REQUIRED and tls=preferred", query: "ssl-mode=REQUIRED&tls=preferred", wantErr: required + `tls=preferred continues unencrypted when the server has no TLS; .*`},
		{name: "REQUIRED and allowFallbackToPlaintext", query: "ssl-mode=REQUIRED&allowFallbackToPlaintext=true",
			wantErr: required + `allowFallbackToPlaintext=true continues unencrypted when the server has no TLS; .*`},
		{name: "REQUIRED and allowFallbackToPlaintext beside tls=skip-verify", query: "ssl-mode=REQUIRED&tls=skip-verify&allowFallbackToPlaintext=true",
			wantErr: required + `allowFallbackToPlaintext=true continues unencrypted when the server has no TLS; .*`},
		{name: "REQUIRED and an empty tls, which the driver reads as no TLS", query: "ssl-mode=REQUIRED&tls=",
			wantErr: required + `an empty tls parameter turns TLS off; .*`},
		{name: "REQUIRED and a tls with no value, which a rewritten URL spells tls=", query: "ssl-mode=REQUIRED&tls",
			wantErr: required + `an empty tls parameter turns TLS off; .*`},
		{name: "REQUIRED and a tls=false after tls=skip-verify", query: "tls=skip-verify&ssl-mode=REQUIRED&tls=false", wantErr: required + `tls=false turns TLS off; .*`},
		{name: "REQUIRED and tls=true, which verifies the server", query: "ssl-mode=REQUIRED&tls=true", wantErr: required + `tls=true verifies the server's certificate; .*`},
		{name: "a client certificate and tls=skip-verify without a mode", query: "ssl-cert=c&ssl-key=k&tls=skip-verify",
			wantErr: `invalid mysql URL: ssl-cert` + verified + `tls=skip-verify does not verify the certificate; .*`},
		{name: "PREFERRED", query: "ssl-mode=PREFERRED", wantErr: unknown},
		{name: "DISABLED", query: "ssl-mode=DISABLED", wantErr: unknown},
		{name: "the PostgreSQL spelling of every check", query: "ssl-ca=/ca.pem&ssl-mode=verify-full", wantErr: unknown},
		{name: "a space beside the mode", query: "ssl-ca=/ca.pem&ssl-mode=VERIFY_CA+", wantErr: unknown},
		{name: "a bad percent escape", query: "ssl-ca=/ca.pem&ssl-mode=VERIFY%zzCA", wantErr: unknown},
		{name: "VERIFY_CA without a bundle", query: "ssl-mode=VERIFY_CA", wantErr: noBundle},
		{name: "VERIFY_CA with tls=true and no bundle", query: "tls=true&ssl-mode=VERIFY_CA", wantErr: noBundle},
		{name: "VERIFY_CA with a client certificate and no bundle", query: "ssl-cert=c&ssl-key=k&ssl-mode=VERIFY_CA", wantErr: noBundle},
		{name: "VERIFY_CA with an empty bundle", query: "ssl-ca=&ssl-mode=VERIFY_CA", wantErr: `invalid mysql URL: the ssl-ca parameter is empty; .*`},
		{name: "VERIFY_CA and tls=skip-verify", query: "ssl-ca=/ca.pem&ssl-mode=VERIFY_CA&tls=skip-verify",
			wantErr: `invalid mysql URL: ssl-ca` + verified + `tls=skip-verify does not verify the certificate; .*`},
		{name: "VERIFY_IDENTITY and tls=false", query: "ssl-mode=VERIFY_IDENTITY&tls=false",
			wantErr: `invalid mysql URL: ssl-mode` + verified + `tls=false turns TLS off; .*`},
		{name: "VERIFY_IDENTITY and tls=preferred", query: "ssl-mode=VERIFY_IDENTITY&tls=preferred",
			wantErr: `invalid mysql URL: ssl-mode` + verified + `tls=preferred does not verify .*`},
		{name: "VERIFY_CA and allowFallbackToPlaintext", query: "ssl-ca=/ca.pem&ssl-mode=VERIFY_CA&allowFallbackToPlaintext=true",
			wantErr: `invalid mysql URL: ssl-ca` + verified + `allowFallbackToPlaintext=true continues unencrypted .*`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			for _, address := range []string{"mysql://app:Pa5wordX9@db:3306/shop?", "mysql://app:Pa5wordX9@tcp(db:3306)/shop?"} {
				c := qt.New(t)

				got, err := atlasurl.ParseMySQLURL(address + test.query)

				c.Assert(err, qt.ErrorMatches, test.wantErr)
				c.Assert(err, qt.Not(qt.ErrorMatches), `(?s).*(Pa5|wordX9).*`)
				c.Assert(got, qt.Equals, atlasurl.MySQLURL{})
			}
		})
	}
}

// TestParseMySQLURL_TLSMode_FailurePath_RegisteredConfiguration refuses REQUIRED
// beside a TLS configuration the program registered with the driver, which the
// mode would replace with one that verifies nothing.
func TestParseMySQLURL_TLSMode_FailurePath_RegisteredConfiguration(t *testing.T) {
	c := qt.New(t)
	const name = "ptah-atlasurl-test"
	c.Assert(mysqldriver.RegisterTLSConfig(name, &tls.Config{MinVersion: tls.VersionTLS12}), qt.IsNil)
	c.Cleanup(func() { mysqldriver.DeregisterTLSConfig(name) })

	got, err := atlasurl.ParseMySQLURL("mysql://app@db:3306/shop?ssl-mode=REQUIRED&tls=" + name)

	c.Assert(err, qt.ErrorMatches, `invalid mysql URL: ssl-mode=REQUIRED asks for TLS with any server certificate, and the tls parameter names a TLS configuration of its own; .*`)
	c.Assert(got, qt.Equals, atlasurl.MySQLURL{})
}

// TestParseMySQLURL_TLSMode_FailurePath_Address refuses an address the mode
// does not apply to.
func TestParseMySQLURL_TLSMode_FailurePath_Address(t *testing.T) {
	const socket = `ssl-mode=VERIFY_CA applies to a TCP connection, and the URL names a socket address; connect over TCP to use ssl-mode`
	tests := []struct {
		name    string
		rawURL  string
		wantErr string
	}{
		{name: "VERIFY_CA over a socket", rawURL: "mysql+unix:///run/x.sock?database=shop&ssl-ca=/ca.pem&ssl-mode=VERIFY_CA",
			wantErr: `invalid mysql\+unix URL: ` + socket},
		{name: "VERIFY_CA over a socket in the driver form", rawURL: "mariadb://app@unix(/run/x.sock)/shop?ssl-ca=/ca.pem&ssl-mode=VERIFY_CA",
			wantErr: `invalid mariadb URL: ` + socket},
		{name: "REQUIRED over a socket", rawURL: "mysql+unix:///run/x.sock?database=shop&ssl-mode=REQUIRED",
			wantErr: `invalid mysql\+unix URL: ssl-mode=REQUIRED applies to a TCP connection, and the URL names a socket address; connect over TCP to use ssl-mode`},
		{name: "VERIFY_IDENTITY over a socket", rawURL: "mysql+unix:///run/x.sock?database=shop&ssl-mode=VERIFY_IDENTITY",
			wantErr: `invalid mysql\+unix URL: ssl-mode verifies the server's certificate against the host .*a socket address names no host; .*`},
		{name: "VERIFY_IDENTITY and a port with no host", rawURL: "mysql://app@:3306/shop?ssl-mode=VERIFY_IDENTITY",
			wantErr: `invalid mysql URL: ssl-mode verifies the server's certificate .*names a port with no host; .*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := atlasurl.ParseMySQLURL(test.rawURL)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(got, qt.Equals, atlasurl.MySQLURL{})
		})
	}
}

// TestNamesMySQLTLSMode finds ssl-mode in every spelling, with any value and in
// a URL the parser refuses, so a caller that hands a URL on unread can refuse
// it.
func TestNamesMySQLTLSMode(t *testing.T) {
	tests := []struct {
		name   string
		rawURL string
		want   bool
	}{
		{name: "URL form", rawURL: "mysql://app@db:3306/shop?ssl-mode=VERIFY_IDENTITY", want: true},
		{name: "driver form and another spelling", rawURL: "maria://app@tcp(db:3306)/shop?SSL_MODE=verify-ca", want: true},
		{name: "encryption alone", rawURL: "mysql://app@db:3306/shop?ssl-mode=REQUIRED", want: true},
		{name: "a value the parser refuses", rawURL: "mysql://app@db:3306/shop?ssl-mode=DISABLED", want: true},
		// #nosec G101 -- fixture URL with a made-up password, not a credential
		{name: "a password with a bad percent escape", rawURL: "mysql://app:p%zzw@db:3306/shop?ssl-mode=VERIFY_CA", want: true},
		{name: "a bundle alone", rawURL: "mysql://app@db:3306/shop?ssl-ca=/ca.pem", want: false},
		{name: "another engine", rawURL: "postgres://app@db:5432/shop?ssl-mode=VERIFY_CA", want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(atlasurl.NamesMySQLTLSMode(test.rawURL), qt.Equals, test.want)
		})
	}
}
