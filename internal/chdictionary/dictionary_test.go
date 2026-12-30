package chdictionary_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/chdictionary"
)

const statement = "CREATE DICTIONARY dd (id UInt64, n String) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 't')) LAYOUT(HASHED()) LIFETIME(300)"

func TestDictionaryCanonical(t *testing.T) {
	c := qt.New(t)
	declared, err := chdictionary.Parse(statement)
	c.Assert(err, qt.IsNil)
	observed, err := chdictionary.Parse("CREATE DICTIONARY `dd` UUID 'uu' (`id` UInt64, `n` String) PRIMARY KEY `id` SOURCE(CLICKHOUSE(TABLE 't')) LIFETIME(MIN 0 MAX 300) LAYOUT(HASHED())")
	c.Assert(err, qt.IsNil)
	c.Assert(chdictionary.Same(declared, observed), qt.IsTrue)
	observed.Lifetime = "600"
	c.Assert(chdictionary.Same(declared, observed), qt.IsFalse)
	sql, err := chdictionary.Statement(observed, true)
	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, "CREATE OR REPLACE DICTIONARY `dd`")
}
func TestDictionaryRefusals(t *testing.T) {
	for _, source := range []string{"CLICKHOUSE(TABLE 't' PASSWORD 'never-print')", "URL(URL 'never-print')", "CLICKHOUSE(QUERY 'never-print')", "CLICKHOUSE(TABLE 't')); SELECT 'never-print' --"} {
		t.Run("unsupported source", func(t *testing.T) {
			c := qt.New(t)
			_, err := chdictionary.Parse(strings.Replace(statement, "CLICKHOUSE(TABLE 't')", source, 1))
			c.Assert(err, qt.IsNotNil)
			c.Assert(err.Error(), qt.Not(qt.Contains), "never-print")
		})
	}
}
