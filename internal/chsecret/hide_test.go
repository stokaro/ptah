package chsecret_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/chsecret"
)

// TestHide_HidesASecret holds what each statement reads as with its secret
// hidden, and the values taken out of it.
func TestHide_HidesASecret(t *testing.T) {
	tests := []struct {
		name, sql, want string
		values          []string
	}{
		{
			name:   "a password",
			sql:    "CREATE VIEW v AS SELECT id FROM postgresql('h:5432', 'db', 't', 'u', 'S3cret')",
			want:   "CREATE VIEW v AS SELECT id FROM postgresql('h:5432', 'db', 't', 'u', '[HIDDEN]')",
			values: []string{"S3cret"},
		},
		{
			name:   "the values of a named collection",
			sql:    "CREATE NAMED COLLECTION c AS url = 'http://u:" + "S3cret@h/x', port = 9000 NOT OVERRIDABLE, pw = 'it\\'s', k = $PTAH_SECRET_K",
			want:   "CREATE NAMED COLLECTION c AS url = '[HIDDEN]', port = '[HIDDEN]' NOT OVERRIDABLE, pw = '[HIDDEN]', k = $PTAH_SECRET_K",
			values: []string{"http://u:" + "S3cret@h/x", "9000", `it\'s`, "it's"},
		},
		{
			name:   "an address",
			sql:    "SELECT id FROM url('http://u:" + "S3cret@h:9999/x.csv?a=b', 'CSV', 'id UInt64')",
			want:   "SELECT id FROM url('http://[HIDDEN]@h:9999/x.csv?a=b', 'CSV', 'id UInt64')",
			values: []string{"S3cret"},
		},
		{
			name:   "an address with a secret in its login and in its query",
			sql:    "SELECT id FROM url('http://u:" + "S3cret@h/x.csv?api_key=K3y', 'CSV')",
			want:   "SELECT id FROM url('[HIDDEN]', 'CSV')",
			values: []string{"S3cret"},
		},
		{
			name:   "a connection string",
			sql:    "SELECT id FROM odbc('DSN=x;Password=S3cret', 's', 't')",
			want:   "SELECT id FROM odbc('[HIDDEN]', 's', 't')",
			values: []string{"DSN=x;Password=S3cret"},
		},
		{
			name:   "a header",
			sql:    "SELECT id FROM url('http://h/x.csv', 'CSV', 'id UInt64', headers('Authorization' = 'Bearer S3cret', 'Accept' = 'text/csv'))",
			want:   "SELECT id FROM url('http://h/x.csv', 'CSV', 'id UInt64', headers('Authorization' = '[HIDDEN]', 'Accept' = 'text/csv'))",
			values: []string{"Bearer S3cret"},
		},
		{
			name:   "two calls",
			sql:    "SELECT id FROM s3('http://h/x', 'K', 'one1', 'CSV') UNION ALL SELECT id FROM mysql('h:1', 'db', 't', 'u', 'two2')",
			want:   "SELECT id FROM s3('http://h/x', 'K', '[HIDDEN]', 'CSV') UNION ALL SELECT id FROM mysql('h:1', 'db', 't', 'u', '[HIDDEN]')",
			values: []string{"one1", "two2"},
		},
		{
			name:   "a named argument within a call",
			sql:    "ENGINE = MergeTree ORDER BY a SETTINGS disk = disk(type = cache, disk = disk(type = s3, secret_access_key = 'S3cret'))",
			want:   "ENGINE = MergeTree ORDER BY a SETTINGS disk = disk(type = cache, disk = disk(type = s3, secret_access_key = '[HIDDEN]'))",
			values: []string{"S3cret"},
		},
		{
			name:   "a setting",
			sql:    "ENGINE = RabbitMQ SETTINGS rabbitmq_host_port = 'h:1', rabbitmq_password = 'S3cret'",
			want:   "ENGINE = RabbitMQ SETTINGS rabbitmq_host_port = 'h:1', rabbitmq_password = '[HIDDEN]'",
			values: []string{"S3cret"},
		},
		{
			name:   "the key of an encryption",
			sql:    "SELECT encrypt('aes-256-ofb', s, 'keykey') AS e FROM t",
			want:   "SELECT encrypt('aes-256-ofb', s, '[HIDDEN]') AS e FROM t",
			values: []string{"keykey"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(chsecret.Hide(test.sql), qt.Equals, test.want)
			c.Assert(chsecret.Values(test.sql), qt.DeepEquals, test.values)
		})
	}
}

// TestHide_KeepsAStatementWithNoSecret holds SQL without a secret as it is.
func TestHide_KeepsAStatementWithNoSecret(t *testing.T) {
	for _, sql := range []string{
		"CREATE VIEW v AS SELECT id FROM postgresql(creds, table = 't')",
		"SELECT id FROM url('http://u@h/x.csv', 'CSV', 'id UInt64')",
		"SELECT id FROM users WHERE password = 'x'",
		"SELECT decrypt(mode, value, key) FROM t",
		"INSERT INTO t VALUES ('mysql(a, b, c, d, ''e'')')",
	} {
		t.Run(sql, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(chsecret.Hide(sql), qt.Equals, sql)
			c.Assert(chsecret.Values(sql), qt.HasLen, 0)
		})
	}
}
