package mssqlconnect

// White-box testing required: the URL go-mssqldb receives is built by an unexported converter, and no exported result reports it without a live server.

import (
	"net/url"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/dbschema/azuresql"
	"ptah.run/internal/connector"
)

func TestConvertSQLServerURL(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{
			name:     "canonical sqlserver URL passes through",
			input:    "sqlserver://sa:pass@localhost:1433?database=ptah&encrypt=disable",
			expected: "sqlserver://sa:pass@localhost:1433?database=ptah&encrypt=disable",
		},
		{
			name:     "mssql alias rewrites to preferred driver scheme",
			input:    "mssql://sa:pass@localhost:1433?database=ptah&encrypt=disable",
			expected: "sqlserver://sa:pass@localhost:1433?database=ptah&encrypt=disable",
		},
		{
			name:     "drops ptah-only schema parameter before driver sees URL",
			input:    "mssql://sa:pass@localhost:1433?database=ptah&schema=custom&encrypt=disable",
			expected: "sqlserver://sa:pass@localhost:1433?database=ptah&encrypt=disable",
		},
		{
			name:     "database mode belongs to Ptah",
			input:    "sqlserver://sa:pass@localhost?database=x&mode=database&schema=custom",
			expected: "sqlserver://sa:pass@localhost?database=x",
		},
		{
			name:     "malformed URL falls back",
			input:    "::not-a-url::",
			expected: "::not-a-url::",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(convertSQLServerURL(tt.input), qt.Equals, tt.expected)
		})
	}
}

func TestLoginURL(t *testing.T) {
	azuresql.Register()
	for _, tc := range []struct{ name, raw, method string }{
		{"SQL login", "sqlserver://host?database=x", ""},
		{"Entra default", "azuresql://host?database=x", "ActiveDirectoryDefault"},
		{"explicit", "sqlserver://host?database=x&FedAuth=activedirectorydefault", "ActiveDirectoryDefault"},
		{"token", "mssql://:example@host?database=x&fedauth=ActiveDirectoryServicePrincipalAccessToken&schema=audit", "ActiveDirectoryServicePrincipalAccessToken"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			dsn, entra, err := loginURL(tc.raw)
			c.Assert(err, qt.IsNil)
			c.Assert(entra, qt.Equals, tc.method != "")
			parsed, err := url.Parse(dsn)
			c.Assert(err, qt.IsNil)
			c.Assert(parsed.Scheme, qt.Equals, "sqlserver")
			c.Assert(parsed.Query().Get("fedauth"), qt.Equals, tc.method)
			c.Assert(parsed.Query().Get("database"), qt.Equals, "x")
			c.Assert(parsed.Query().Has("schema"), qt.IsFalse)
			dialect, ok := platform.Lookup(platform.SQLServer)
			c.Assert(ok, qt.IsTrue)
			db, err := openSQLServer(connector.Request{URL: tc.raw, Dialect: dialect})
			c.Assert(err, qt.IsNil)
			c.Assert(db.Close(), qt.IsNil)
		})
	}
}

func TestEntraRejectsInvalidConfigBeforeDial(t *testing.T) {
	azuresql.Register()
	c := qt.New(t)
	c.Assert(platform.NormalizeDialect("azuresql"), qt.Equals, platform.SQLServer)
	for _, tc := range []struct{ query, pattern string }{
		{"fedauth=Bogus", `.*unsupported SQL Server fedauth method "Bogus".*`},
		{"fedauth=", `.*single nonempty method.*`},
		{"FedAuth=ActiveDirectoryDefault&fedauth=Bogus", `.*single nonempty method.*`},
		{"fedauth=ActiveDirectoryServicePrincipalAccessToken", `.*password.*ActiveDirectoryServicePrincipalAccessToken.*`},
	} {
		_, err := (Service{}).Open(t.Context(), connector.Request{URL: "sqlserver://127.0.0.1:1?" + tc.query})
		c.Assert(err, qt.ErrorMatches, tc.pattern)
	}
}

func TestEntraWithoutRegistrationRejectsTheURL(t *testing.T) {
	c := qt.New(t)
	db, err := openEntra("sqlserver://host?fedauth=ActiveDirectoryDefault", []string{"sqlserver", "azuresql"})
	c.Assert(db, qt.IsNil)
	c.Assert(err, qt.ErrorMatches, ".*azuresql.Register.*")
}
