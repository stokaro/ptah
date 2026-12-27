package chsecret_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/chsecret"
)

// The held texts are what 24.10 and 26.12 return for the declared ones.
func TestReveal_FillsInTheDeclaredSecret(t *testing.T) {
	for _, test := range []struct {
		name, held, declared, want string
	}{
		{
			name:     "an argument",
			held:     "SELECT id FROM postgresql('h:5432', 'db', 't', 'u', '[HIDDEN]')",
			declared: "SELECT id FROM postgresql('h:5432','db','t','u','S3cret')",
			want:     "SELECT id FROM postgresql('h:5432', 'db', 't', 'u', 'S3cret')",
		},
		{
			name:     "an argument in the middle",
			held:     "SELECT id FROM s3('http://h/b/x.csv', 'AKIA', '[HIDDEN]', 'CSV', 'id UInt64')",
			declared: "SELECT id FROM s3('http://h/b/x.csv', 'AKIA', concat('S3', 'cret'), 'CSV', 'id UInt64')",
			want:     "SELECT id FROM s3('http://h/b/x.csv', 'AKIA', concat('S3', 'cret'), 'CSV', 'id UInt64')",
		},
		{
			name:     "every argument of an encryption after the mode",
			held:     "SELECT id, encrypt('aes-256-gcm', '[HIDDEN]') AS e, encrypt('aes-256-ofb', '[HIDDEN]') AS f FROM app.src",
			declared: "SELECT id, encrypt('aes-256-gcm', s, 'key', 'iv') AS e, encrypt('aes-256-ofb', lower(s), 'other') AS f FROM src",
			want:     "SELECT id, encrypt('aes-256-gcm', s, 'key', 'iv') AS e, encrypt('aes-256-ofb', lower(s), 'other') AS f FROM app.src",
		},
		{
			name:     "a header",
			held:     "SELECT id FROM url('http://h/x.csv', 'CSV', 'id UInt64', headers('Authorization' = '[HIDDEN]')) WHERE (id = 1) AND (id > 0)",
			declared: "SELECT id FROM url('http://h/x.csv', 'CSV', 'id UInt64', headers('Authorization'='Bearer S3cret')) WHERE id = 1 AND id > 0",
			want:     "SELECT id FROM url('http://h/x.csv', 'CSV', 'id UInt64', headers('Authorization' = 'Bearer S3cret')) WHERE (id = 1) AND (id > 0)",
		},
		{
			name:     "the credentials of an address",
			held:     "SELECT id FROM url('http://[HIDDEN]@h:9999/x.csv', 'CSV', 'id UInt64')",
			declared: "SELECT id FROM url('http://u:" + "S3cret@h:9999/x.csv', 'CSV', 'id UInt64')",
			want:     "SELECT id FROM url('http://u:" + "S3cret@h:9999/x.csv', 'CSV', 'id UInt64')",
		},
		{
			name:     "an address that differs keeps its mark",
			held:     "SELECT id FROM url('http://[HIDDEN]@h:9999/x.csv', 'CSV', 'id UInt64')",
			declared: "SELECT id FROM url('http://u:" + "S3cret@other:9999/x.csv', 'CSV', 'id UInt64')",
			want:     "SELECT id FROM url('http://[HIDDEN]@h:9999/x.csv', 'CSV', 'id UInt64')",
		},
		{
			name:     "another part that differs stays as the server has it",
			held:     "SELECT id FROM mysql('old:3306', 'db', 't', 'u', '[HIDDEN]') WHERE id = 1",
			declared: "SELECT id FROM mysql('new:3306', 'db', 't', 'u', 'S3cret') WHERE id = 2",
			want:     "SELECT id FROM mysql('old:3306', 'db', 't', 'u', 'S3cret') WHERE id = 1",
		},
		{
			name:     "a call the declaration does not have",
			held:     "SELECT id FROM mysql('h:3306', 'db', 't', 'u', '[HIDDEN]')",
			declared: "SELECT id FROM src",
			want:     "SELECT id FROM mysql('h:3306', 'db', 't', 'u', '[HIDDEN]')",
		},
		{
			name:     "another number of arguments",
			held:     "SELECT id FROM postgresql('h:5432', 'db', 't', 'u', '[HIDDEN]')",
			declared: "SELECT id FROM postgresql('h:5432', 'db', 't', 'u', 'S3cret', 'schema')",
			want:     "SELECT id FROM postgresql('h:5432', 'db', 't', 'u', 'S3cret')",
		},
		{
			name:     "a format the server added",
			held:     "S3('http://h/b/x.csv', 'AKIA', '[HIDDEN]', 'CSV')",
			declared: "S3('http://h/b/x.csv', 'AKIA', 'S3cret')",
			want:     "S3('http://h/b/x.csv', 'AKIA', 'S3cret', 'CSV')",
		},
		{
			name:     "named arguments behind a format the server added",
			held:     "S3('http://h/b/x.csv', 'CSV', access_key_id = 'AKIA', secret_access_key = '[HIDDEN]')",
			declared: "S3('http://h/b/x.csv', secret_access_key = 'S3cret', access_key_id = 'AKIA')",
			want:     "S3('http://h/b/x.csv', 'CSV', access_key_id = 'AKIA', secret_access_key = 'S3cret')",
		},
		{
			name:     "another header",
			held:     "SELECT id FROM url('http://h/x.csv', 'CSV', headers('Authorization' = '[HIDDEN]'))",
			declared: "SELECT id FROM url('http://h/x.csv', 'CSV', headers('X-Token' = 'S3cret'))",
			want:     "SELECT id FROM url('http://h/x.csv', 'CSV', headers('Authorization' = '[HIDDEN]'))",
		},
		{
			name:     "the text in an ordinary function",
			held:     "SELECT replaceRegexpAll(email, '@.*', '[HIDDEN]') AS e FROM src",
			declared: "SELECT replaceRegexpAll(email, '@.*', '') AS e FROM src",
			want:     "SELECT replaceRegexpAll(email, '@.*', '[HIDDEN]') AS e FROM src",
		},
		{
			name:     "a literal that only looks hidden",
			held:     "SELECT '[HIDDEN]' AS lit FROM src",
			declared: "SELECT 'x' AS lit FROM src",
			want:     "SELECT '[HIDDEN]' AS lit FROM src",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(chsecret.Reveal(test.held, test.declared), qt.Equals, test.want)
		})
	}
}

func TestHides(t *testing.T) {
	for _, test := range []struct {
		name, sql string
		want      bool
	}{
		{name: "an argument", sql: "SELECT id FROM mysql('h', 'db', 't', 'u', '[HIDDEN]')", want: true},
		{name: "an address", sql: "SELECT id FROM mongodb('mongodb://[HIDDEN]@h:27017/db', 'c', 'id UInt64')", want: true},
		{name: "an engine", sql: "PostgreSQL('h:5432', 'db', 't', 'u', '[HIDDEN]')", want: true},
		{name: "what an encryption reads, with its key", sql: "SELECT encrypt('aes-256-ofb', '[HIDDEN]') AS e FROM src", want: true},
		{name: "a header", sql: "SELECT id FROM url('http://h/x', 'CSV', headers('X' = '[HIDDEN]'))", want: true},
		{name: "a literal outside a call", sql: "SELECT '[HIDDEN]' AS lit FROM src"},
		{name: "a redaction", sql: "SELECT replaceRegexpAll(email, '@.*', '[HIDDEN]') AS e FROM src"},
		{name: "a comparison in a condition", sql: "SELECT if(s = '[HIDDEN]', 1, 0) AS e FROM src"},
		{name: "the text as a key of an encryption", sql: "SELECT encrypt('aes-256-ofb', s, '[HIDDEN]') AS e FROM src"},
		{name: "a comment", sql: "SELECT lower(s) /* '[HIDDEN]' */ FROM src"},
		{name: "a credential the server shows", sql: "SELECT id FROM url('http://u:" + "p@h/x', 'CSV', 'id UInt64')"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(chsecret.Hides(test.sql), qt.Equals, test.want)
		})
	}
}

func TestWithStandIns_HappyPath(t *testing.T) {
	for _, test := range []struct{ name, query, want string }{
		{name: "nothing hidden", query: "SELECT id FROM src", want: "SELECT id FROM src"},
		{
			name:  "two encryptions, one inside the other",
			query: "SELECT hex(encrypt('aes-256-ofb', '[HIDDEN]')) AS e, decrypt('aes-256-ofb', '[HIDDEN]') AS d FROM src",
			want: "SELECT hex(encrypt('aes-256-ofb', toString(rand()), toString(rand()))) AS e, " +
				"decrypt('aes-256-ofb', toString(rand()), toString(rand())) AS d FROM src",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, ok := chsecret.WithStandIns(test.query)
			c.Assert(ok, qt.IsTrue)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// A query that opens a connection with the mark as its password is not asked.
func TestWithStandIns_FailurePath(t *testing.T) {
	for _, query := range []string{
		"SELECT id FROM postgresql('h:5432', 'db', 't', 'u', '[HIDDEN]')",
		"SELECT encrypt('aes-256-ofb', '[HIDDEN]') FROM url('http://[HIDDEN]@h/x.csv', 'CSV', 'id UInt64')",
	} {
		t.Run(query, func(t *testing.T) {
			c := qt.New(t)
			got, ok := chsecret.WithStandIns(query)
			c.Assert(ok, qt.IsFalse)
			c.Assert(got, qt.Equals, "")
		})
	}
}
