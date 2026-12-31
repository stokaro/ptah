package atlasurl_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasurl"
)

func TestParseMySQLURL_ClientCertificate_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		ca   string
	}{
		{"system roots", "mysql://app:p@db:3306/shop?SSL_CERT=/client%2B1.pem&ssl_key=/a%20key.pem", ""},
		{"private CA", "mariadb://app:p@db:3306/shop?ssl-cert=/client%2B1.pem&ssl-key=/a%20key.pem&ssl-ca=/ca.pem", "/ca.pem"},
		{"driver form", "maria://app:p@tcp(db:3306)/shop?ssl-key=/a%20key.pem&ssl_cert=/client%2B1.pem&ssl-ca=/ca.pem", "/ca.pem"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			parsed, err := atlasurl.ParseMySQLURL(test.raw)
			c.Assert(err, qt.IsNil)
			c.Assert(parsed.DSN(), qt.Equals, "app:p@tcp(db:3306)/shop")
			c.Assert(parsed.TLS(), qt.Equals, atlasurl.MySQLTLSVerified)
			scratch, err := atlasurl.ParseMySQLURL(parsed.WithDatabase("scratch"))
			c.Assert(err, qt.IsNil)
			c.Assert(scratch.DSN(), qt.Equals, "app:p@tcp(db:3306)/scratch")
			for _, target := range []atlasurl.MySQLURL{parsed, scratch} {
				rendered, err := atlasurl.ParseMySQLURL(target.URL().String())
				c.Assert(err, qt.IsNil)
				cert, key := rendered.ClientCertificate()
				c.Assert(rendered.CAFile(), qt.Equals, test.ca)
				c.Assert(cert, qt.Equals, "/client+1.pem")
				c.Assert(key, qt.Equals, "/a key.pem")
				c.Assert(target.DriverConfig().Params, qt.HasLen, 0)
			}
		})
	}
}
