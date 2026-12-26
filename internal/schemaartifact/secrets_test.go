package schemaartifact_test

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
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
	return pushAs(c, store, "clickhouse", sql, checks)
}

// pushAs is pushClickHouse for a schema of dialect, which may be "".
func pushAs(c *qt.C, store *memory.Store, dialect, sql, checks string) error {
	c.Helper()
	return pushFile(c, store, dialect, "schema.sql", sql, checks)
}

// pushFile is pushAs for a source in a file called name.
func pushFile(c *qt.C, store *memory.Store, dialect, name, source, checks string) error {
	c.Helper()
	path := filepath.Join(c.TempDir(), name)
	c.Assert(os.WriteFile(path, []byte(source), 0o600), qt.IsNil)
	db, err := schemaload.LoadContext(c.Context(), schemaload.Options{
		Owners: builtintest.Runtime(), SchemaFiles: []string{path}, Dialect: dialect,
	})
	c.Assert(err, qt.IsNil)
	_, err = schemaartifact.PushTo(c.Context(), store, db, schemaartifact.PushOptions{
		HCL: builtintest.Runtime().HCL(), Tags: []string{"v1"}, Checks: []byte(checks), Dialect: dialect,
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
			name: "an address in a setting", sql: source + "CREATE TABLE q (id UInt64) ENGINE = RabbitMQ SETTINGS rabbitmq_address = 'amqp://u:s3cr%et@h:5672/v', rabbitmq_format = 'CSV';",
			want: `rabbitmq_address in table "q" holds one`,
		},
		{
			name: "a disk", sql: source + "CREATE TABLE d (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS disk = disk(type = web, endpoint = 'https://u:s3cret@h/x/');",
			want: `disk\(...\) in table "d" holds one`,
		},
		{
			name: "a password that an expression joins", sql: source + "CREATE VIEW v AS SELECT id FROM mysql('h:3306','db','t','u',concat('s3cr','et'));",
			want: `mysql\(...\) in view "v" holds one`,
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

// Another engine may have a table called settings, a function called remote or a
// comment about MySQL. None of them is a credential of ClickHouse.
func TestPushTo_PublishesASchemaOfAnotherEngine(t *testing.T) {
	const sql = `CREATE TABLE settings (id integer PRIMARY KEY, access_token text, password text);
COMMENT ON TABLE settings IS 'settings page, api_key = COMMENT';
CREATE VIEW v AS SELECT id FROM settings WHERE access_token = 'none';
CREATE VIEW r AS SELECT a FROM remote('one', 'two', 'three', 'four', 'five') AS a;
CREATE FUNCTION reset() RETURNS void AS $$ UPDATE settings SET password = 'reset' $$ LANGUAGE sql;
`
	const checks = "-- +ptah check\nSELECT count(*) = 0 FROM remote('one', 'two', 'three', 'four', 'five');\n"
	// A source read as no dialect has no doubled quote in a string.
	tests := []struct{ dialect, comment string }{
		{dialect: "postgres", comment: "''see vault'', copied with MySQL(''h'',''d'',''t'',''u'',''p'')"},
		{dialect: "", comment: "see vault, copied with MySQL(h,d,t,u,p)"},
	}
	for _, test := range tests {
		t.Run("dialect "+test.dialect, func(t *testing.T) {
			c := qt.New(t)
			store := memory.New()

			err := pushAs(c, store, test.dialect, strings.ReplaceAll(sql, "COMMENT'", test.comment+"'"), checks)

			c.Assert(err, qt.IsNil)
			pulled, err := schemaartifact.PullFrom(c.Context(), store, "v1", coverage.Vocabulary{}, builtintest.Runtime().HCL())
			c.Assert(err, qt.IsNil)
			data, err := fs.ReadFile(pulled.FileSystem, schemaartifact.FileName)
			c.Assert(err, qt.IsNil)
			for _, want := range []string{"access_token = 'none'", "remote('one'", "SET password = 'reset'", "copied with MySQL("} {
				c.Assert(string(data), qt.Contains, want)
			}
		})
	}
}

// Words of a ClickHouse schema that only look like a credential are published.
func TestPushTo_PublishesAComment(t *testing.T) {
	c := qt.New(t)

	err := pushClickHouse(c, memory.New(), `CREATE TABLE settings (id UInt64, password String) ENGINE = MergeTree ORDER BY id COMMENT 'was MySQL(\'h\',\'d\',\'t\',\'u\',\'p\')';
CREATE VIEW v AS SELECT id FROM settings WHERE password = 'none';
CREATE TABLE f (id UInt64) ENGINE = URL('https://h/x?sort_key=id&key=orders_2024', 'CSV');
`, "")

	c.Assert(err, qt.IsNil)
}

// HCL may give the engine of a table with no platform block, and the caller no
// dialect. The name of an engine that ClickHouse alone has tells then.
func TestPushTo_ReadsTheEngineOfATableOfAnUnnamedDialect(t *testing.T) {
	const word = "s3cr%et-View"
	const joined = "SELECT t.id FROM t, remote('h', db.t, 'u', '" + word + "') AS r"
	tests := []struct{ engine, query string }{
		{engine: "TinyLog", query: joined},
		{engine: "Log", query: joined},
		{engine: "StripeLog", query: joined},
		{engine: "Null", query: joined},
		{engine: "Set", query: joined},
		{engine: "EmbeddedRocksDB PRIMARY KEY id", query: joined},
		{engine: "ReplacingMergeTree", query: joined},
		{engine: "Memory", query: "SELECT id FROM remote('h', db.t, 'u', '" + word + "')"},
		{engine: "MEMORY", query: "SELECT id FROM remote('h', db.t, 'u', '" + word + "')"},
	}
	for _, test := range tests {
		t.Run(test.engine, func(t *testing.T) {
			c := qt.New(t)

			err := pushHCL(c, test.engine, test.query)

			c.Assert(err, qt.ErrorMatches, `schema artifact cannot contain a credential: remote\(...\) in view "v" holds one; .*`+
				`; if this schema is not for ClickHouse, name its engine with --dialect, or with --dev-url in ptah-compat`)
			c.Assert(err, qt.Not(qt.ErrorMatches), "(?s).*s3cr.*")
		})
	}
}

// MySQL and MariaDB have engines of their own, and Memory is one of them. A
// stored function with the name of a table function of ClickHouse stays theirs.
func TestPushTo_PublishesAMySQLSchemaOfAnUnnamedDialect(t *testing.T) {
	const query = "SELECT id, remote('one', 'two', 'three', 'four', 'five') AS r, url('https://h/x?token=none') AS u FROM t settings " +
		"WHERE password = 'none' AND id IN (remote('one', 'two', 'three', 'four', 'five'))"
	for _, engine := range []string{"InnoDB", "MyISAM", "MEMORY", "MERGE", "S3", "ARIA", "ARCHIVE"} {
		t.Run(engine, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(pushHCL(c, engine, query), qt.IsNil)
		})
	}
}

// pushHCL pushes an HCL file with a table of engine and a view of query, named
// with no dialect.
func pushHCL(c *qt.C, engine, query string) error {
	c.Helper()
	return pushFile(c, memory.New(), "", "schema.hcl", fmt.Sprintf(`schema "main" {}
table "t" {
  schema = schema.main
  engine = %q
  column "id" {
    type = int
  }
}
view "v" {
  schema = schema.main
  as     = %q
}
`, engine, query), "")
}

// A view with no table beside it says nothing of its engine, so its calls are
// read as ClickHouse's.
func TestPushTo_RefusesALiteralSecretOfAnUnnamedDialect(t *testing.T) {
	tests := []struct{ kind, want string }{
		{kind: "VIEW", want: `view "v"`},
		{kind: "MATERIALIZED VIEW", want: `materialized "v"`},
	}
	for _, test := range tests {
		t.Run(test.kind, func(t *testing.T) {
			c := qt.New(t)

			err := pushAs(c, memory.New(), "", "CREATE "+test.kind+" v AS SELECT id FROM postgresql('h:5432','db','t','u','s3cr%et');", "")

			c.Assert(err, qt.ErrorMatches, `schema artifact cannot contain a credential: postgresql\(...\) in `+test.want+` holds one; .*; if this schema is not for ClickHouse, name its engine with --dialect, .*`)
		})
	}
}
