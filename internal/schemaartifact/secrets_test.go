package schemaartifact_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
	"oras.land/oras-go/v2/content/memory"

	"ptah.run/core/coverage"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/schemaartifact"
	"ptah.run/internal/schemaload"
)

// pushClickHouse loads sql as a schema file and pushes it to store, as the
// command does.
func pushClickHouse(c *qt.C, store *memory.Store, sql, checks string) error {
	c.Helper()
	path := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(path, []byte(sql), 0o600), qt.IsNil)
	db, err := schemaload.LoadContext(c.Context(), schemaload.Options{
		Owners: builtintest.Runtime(), SchemaFiles: []string{path}, Dialect: "clickhouse",
	})
	c.Assert(err, qt.IsNil)
	_, err = schemaartifact.PushTo(c.Context(), store, db, schemaartifact.PushOptions{
		HCL: builtintest.Runtime().HCL(), Tags: []string{"v1"}, Checks: []byte(checks),
	})
	return err
}

// A literal secret in a declaration refuses the push. The error names the
// declaration and the integration, and nothing reaches the store.
func TestPushTo_RefusesALiteralSecret(t *testing.T) {
	const source = "CREATE TABLE m (id UInt64) ENGINE = MergeTree ORDER BY id;\n"
	tests := []struct {
		name   string
		sql    string
		checks string
		want   string
	}{
		{
			name: "a table engine", sql: source + "CREATE TABLE t (id UInt64) ENGINE = MySQL('h:3306','db','t','user','s3cr%et/p@ss word');",
			want: `MySQL\(...\) in table "t" holds one`,
		},
		{
			name: "a storage setting", sql: source + "CREATE TABLE q (id UInt64) ENGINE = RabbitMQ SETTINGS rabbitmq_host_port = 'h:5672', rabbitmq_password = 's3cr#et', rabbitmq_format = 'CSV';",
			want: `rabbitmq_password in table "q" holds one`,
		},
		{
			name: "a view", sql: source + "CREATE VIEW v AS SELECT id FROM postgresql('h:5432','db','t','u','s3cr''et');",
			want: `postgresql\(...\) in view "v" holds one`,
		},
		{
			name: "a release check", sql: source, checks: "-- +ptah check\nSELECT count() = 0 FROM remote('h', 'db', 't', 'u', 's3cret');\n",
			want: `remote\(...\) in the release checks holds one`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			store := memory.New()

			err := pushClickHouse(c, store, test.sql, test.checks)

			c.Assert(err, qt.ErrorMatches, "schema artifact cannot contain a credential: "+test.want+
				`; keep the credentials in a ClickHouse named collection .*`)
			c.Assert(err, qt.Not(qt.ErrorMatches), ".*s3cr.*")
			_, err = store.Resolve(c.Context(), "v1")
			c.Assert(err, qt.IsNotNil)
		})
	}
}

// An integration that names a named collection, or needs no secret, is
// published as declared.
func TestPushTo_PublishesAnIntegrationWithoutASecret(t *testing.T) {
	c := qt.New(t)
	store := memory.New()

	err := pushClickHouse(c, store, `CREATE TABLE t (id UInt64) ENGINE = MySQL(creds, table='t');
CREATE TABLE f (id UInt64) ENGINE = S3('https://b/x.csv', 'CSV', 'gzip');
CREATE VIEW v AS SELECT id FROM url('https://h/x.csv', 'CSV', 'id UInt64') WHERE id != 7;
`, "")

	c.Assert(err, qt.IsNil)
	pulled, err := schemaartifact.PullFrom(c.Context(), store, "v1", coverage.Vocabulary{}, builtintest.Runtime().HCL())
	c.Assert(err, qt.IsNil)
	data, err := fs.ReadFile(pulled.FileSystem, schemaartifact.FileName)
	c.Assert(err, qt.IsNil)
	for _, want := range []string{"MySQL(creds, table='t')", "S3('https://b/x.csv', 'CSV', 'gzip')", "url('https://h/x.csv', 'CSV', 'id UInt64')"} {
		c.Assert(string(data), qt.Contains, want)
	}
}
