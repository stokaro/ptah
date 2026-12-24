package chviewsecurity_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/chviewsecurity"
)

func security(mode, definer string) *chschema.ViewSecurity {
	return &chschema.ViewSecurity{Mode: mode, Definer: definer}
}

// The rest is the text in front of the clause, whichever part of it comes
// first, and the account is named as the server names it.
func TestSplit_HappyPath(t *testing.T) {
	tests := []struct {
		name, text, rest string
		want             *chschema.ViewSecurity
	}{
		{name: "both parts", text: "DEFINER = bob SQL SECURITY DEFINER", want: security("DEFINER", "bob")},
		{name: "the other order", text: "SQL SECURITY DEFINER DEFINER = bob", want: security("DEFINER", "bob")},
		{name: "an account alone means DEFINER", text: "DEFINER = bob", want: security("DEFINER", "bob")},
		{name: "a mode alone", text: "SQL SECURITY NONE", want: security("NONE", "")},
		{name: "lower case", text: "definer = bob sql security invoker", want: security("INVOKER", "bob")},
		{name: "no equals sign", text: "DEFINER bob SQL SECURITY DEFINER", want: security("DEFINER", "bob")},
		{name: "a string", text: "DEFINER = 'bob' SQL SECURITY DEFINER", want: security("DEFINER", "bob")},
		{name: "double quotes", text: `DEFINER = "the bob"`, want: security("DEFINER", "the bob")},
		{name: "a host", text: "DEFINER = mira@'127.0.0.1' SQL SECURITY DEFINER", want: security("DEFINER", "mira@127.0.0.1")},
		{name: "a host in one identifier", text: "DEFINER = `mira@127.0.0.1`", want: security("DEFINER", "mira@127.0.0.1")},
		{name: "every host", text: "DEFINER = bob@'%'", want: security("DEFINER", "bob")},
		{name: "the account that runs the statement", text: "DEFINER = CURRENT_USER SQL SECURITY DEFINER", want: security("DEFINER", "")},
		{name: "an account called CURRENT_USER", text: "DEFINER = `CURRENT_USER`", want: security("DEFINER", "CURRENT_USER")},
		{name: "after a target", text: "TO dst DEFINER = bob SQL SECURITY DEFINER", rest: "TO dst ", want: security("DEFINER", "bob")},
		{
			name: "after a key called definer", text: "ENGINE = MergeTree ORDER BY definer SQL SECURITY NONE",
			rest: "ENGINE = MergeTree ORDER BY definer ", want: security("NONE", ""),
		},
		{name: "no clause", text: "ENGINE = MergeTree ORDER BY (definer, sql)", rest: "ENGINE = MergeTree ORDER BY (definer, sql)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			rest, got, err := chviewsecurity.Split(test.text)

			c.Assert(err, qt.IsNil)
			c.Assert(rest, qt.Equals, test.rest)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

func TestSplit_FailurePath(t *testing.T) {
	tests := []struct{ name, text, want string }{
		{"an unknown mode", "SQL SECURITY OWNER", `(?s).*mode "OWNER".*`},
		{"no mode", "SQL SECURITY", ".*SQL SECURITY names no mode"},
		{"a clause for a mode", "SQL SECURITY = NONE", ".*SQL SECURITY names no mode"},
		{"no account", "DEFINER = SQL SECURITY DEFINER", ".*does not belong after it"},
		{"an operator for an account", "DEFINER = = bob", ".*DEFINER names no account"},
		{"a blank account", "DEFINER = ' '", ".*DEFINER names no account"},
		{"no host", "DEFINER = bob@", ".*DEFINER names no account"},
		{"a second account", "DEFINER = bob DEFINER = carl", ".*it states DEFINER twice"},
		{"a second mode", "SQL SECURITY NONE SQL SECURITY NONE", ".*it states SQL SECURITY twice"},
		{"a clause after it", "SQL SECURITY NONE ENGINE = MergeTree", `.*"ENGINE = MergeTree" does not belong after it`},
		{"parentheses of a function", "DEFINER = CURRENT_USER() SQL SECURITY DEFINER", ".*does not belong after it"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			rest, got, err := chviewsecurity.Split(test.text)

			c.Assert(err, qt.ErrorIs, chviewsecurity.ErrClause)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(rest, qt.Equals, "")
			c.Assert(got, qt.IsNil)
		})
	}
}

// The statements are the ones 24.10 and 26.12 store. A clause belongs to the
// view only in front of the AS that opens its query.
func TestStored_HappyPath(t *testing.T) {
	tests := []struct {
		name, statement string
		want            *chschema.ViewSecurity
	}{
		{
			name:      "a plain view",
			statement: "CREATE VIEW d.v (`id` UInt64) DEFINER = bob SQL SECURITY DEFINER AS SELECT id FROM d.src",
			want:      security("DEFINER", "bob"),
		},
		{
			name:      "a comment after the clause",
			statement: "CREATE VIEW d.v (`id` UInt64) SQL SECURITY INVOKER COMMENT 'daily' AS SELECT id FROM d.src",
			want:      security("INVOKER", ""),
		},
		{
			name: "after the storage of a materialized view",
			statement: "CREATE MATERIALIZED VIEW d.m (`definer` UInt8) ENGINE = MergeTree ORDER BY definer SETTINGS index_granularity = 8192 " +
				"DEFINER = `mira@127.0.0.1` SQL SECURITY DEFINER AS SELECT definer FROM d.src",
			want: security("DEFINER", "mira@127.0.0.1"),
		},
		{
			name:      "a host outside the identifier",
			statement: "CREATE MATERIALIZED VIEW d.m TO d.dst (`id` UInt64) DEFINER = mira@'127.0.0.1' SQL SECURITY DEFINER AS SELECT id FROM d.src",
			want:      security("DEFINER", "mira@127.0.0.1"),
		},
		{
			name:      "an account called CURRENT_USER",
			statement: "CREATE VIEW d.v (`id` UInt64) DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT id FROM d.src",
			want:      security("DEFINER", "CURRENT_USER"),
		},
		{name: "no clause", statement: "CREATE VIEW d.v (`id` UInt64) AS SELECT id FROM d.src"},
		{name: "a view called definer", statement: "CREATE VIEW definer.definer (`sql` UInt64) AS SELECT sql FROM d.src"},
		{name: "the words in the query", statement: "CREATE VIEW d.v (`id` UInt64) AS SELECT id AS definer FROM d.src ORDER BY sql SETTINGS x = 1"},
		{name: "the words in the comment", statement: "CREATE VIEW d.v (`id` UInt64) COMMENT 'DEFINER = bob SQL SECURITY DEFINER' AS SELECT id FROM d.src"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := chviewsecurity.Stored(test.statement)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// A clause this package does not know is an error. Read as no clause, the view
// is created again with other rights.
func TestStored_FailurePath(t *testing.T) {
	tests := []struct{ name, statement, want string }{
		{"a mode of a later release", "CREATE VIEW d.v (`id` UInt64) SQL SECURITY OWNER AS SELECT 1", `(?s).*mode "OWNER".*`},
		{"a part of a later release", "CREATE VIEW d.v (`id` UInt64) DEFINER = bob SQL SECURITY DEFINER WITH ROLE r AS SELECT 1", `.*"WITH" follows it in the stored statement`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := chviewsecurity.Stored(test.statement)

			c.Assert(err, qt.ErrorIs, chviewsecurity.ErrClause)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(got, qt.IsNil)
		})
	}
}
