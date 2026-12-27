package chsecret_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/chsecret"
)

func TestRefuseMasked_FailurePath(t *testing.T) {
	for _, test := range []struct{ name, statement, object string }{
		{name: "a table", statement: "CREATE TABLE `pg` (id Int32) ENGINE = PostgreSQL('h:1', 'db', 't', 'u', '[HIDDEN]')", object: "table pg"},
		{name: "a table called user", statement: "CREATE TABLE IF NOT EXISTS user (id Int32) ENGINE = URL('http://[HIDDEN]@h/x', 'CSV')", object: "table user"},
		{name: "a setting", statement: "CREATE TABLE app.k (id Int32) ENGINE = Kafka SETTINGS kafka_topic_list = 't', kafka_sasl_password = '[HIDDEN]'", object: "table app.k"},
		{name: "an address in a setting", statement: "CREATE TABLE k (id Int32) ENGINE = RabbitMQ SETTINGS rabbitmq_address = 'amqp://[HIDDEN]@h/'", object: "table k"},
		{name: "a view", statement: "-- note\nCREATE OR REPLACE VIEW `v` AS SELECT encrypt('aes-128-ecb', '[HIDDEN]') AS e FROM t", object: "view v"},
		{name: "a materialized view", statement: "CREATE MATERIALIZED VIEW m TO t AS SELECT id FROM s3('http://h/x', 'AKIA', '[HIDDEN]', 'CSV')", object: "materialized view m"},
		{name: "a column", statement: "ALTER TABLE t MODIFY COLUMN e DEFAULT encrypt('aes-128-ecb', '[HIDDEN]')", object: "table t"},
		{name: "a dictionary", statement: "CREATE DICTIONARY d (id UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 't' USER 'u' PASSWORD '[HIDDEN]')) LAYOUT(FLAT())", object: "dictionary d"},
		{name: "a named collection", statement: "CREATE NAMED COLLECTION IF NOT EXISTS nc AS url = 'http://h', password = '[HIDDEN]'", object: "named collection nc"},
		{name: "a user", statement: "CREATE USER u IDENTIFIED WITH plaintext_password BY '[HIDDEN]'", object: "user u"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := chsecret.RefuseMasked("clickhouse", []string{"SELECT 1", test.statement})

			c.Assert(err, qt.ErrorIs, chsecret.ErrMasked)
			c.Assert(err, qt.ErrorMatches, `a definition holds \[HIDDEN\] in place of a secret: `+test.object+`; .*`)
		})
	}
}

func TestRefuseMasked_HappyPath(t *testing.T) {
	for _, test := range []struct{ name, dialect, statement string }{
		{name: "a credential", dialect: "clickhouse", statement: "CREATE TABLE pg (id Int32) ENGINE = PostgreSQL('h:1', 'db', 't', 'u', 'S3cret')"},
		{name: "a redaction view", dialect: "clickhouse", statement: "CREATE VIEW v AS SELECT replaceAll(s, 'x', '[HIDDEN]') AS e, s = '[HIDDEN]' AS q FROM t"},
		{name: "a comment", dialect: "clickhouse", statement: "CREATE TABLE t (id Int32 COMMENT '[HIDDEN]') ENGINE = Null COMMENT '[HIDDEN]'"},
		{name: "a read", dialect: "clickhouse", statement: "SELECT id FROM s3('http://h/x', 'AKIA', '[HIDDEN]', 'CSV')"},
		{name: "another dialect", dialect: "postgres", statement: "CREATE VIEW v AS SELECT encrypt('aes', '[HIDDEN]') AS e"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(chsecret.RefuseMasked(test.dialect, []string{test.statement}), qt.IsNil)
		})
	}
}
