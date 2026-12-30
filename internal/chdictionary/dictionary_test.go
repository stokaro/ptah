package chdictionary_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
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
	sql, err := chdictionary.Replacement(observed)
	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, "CREATE OR REPLACE DICTIONARY `dd`")
}
func TestDictionaryDropSourcesAreIndependent(t *testing.T) {
	c := qt.New(t)
	first, err := chdictionary.Parse(statement)
	c.Assert(err, qt.IsNil)
	second := first
	second.Name = "other"
	second.Source = "CLICKHOUSE(TABLE 't2')"
	drops := []ast.Node{ast.NewDropTable("t"), ast.NewDropTable("t2"), ast.NewDropTable("consumer")}
	nodes, err := chdictionary.Arrange(drops, []difftypes.DictionaryChange{{Before: first}, {Before: second}})
	c.Assert(err, qt.IsNil)
	c.Assert(nodes, qt.HasLen, 5)
	c.Assert(nodes[0], qt.Equals, drops[2])
	c.Assert(nodes[1], qt.DeepEquals, ast.NewRawSQL("DROP DICTIONARY `dd`;"))
	c.Assert(nodes[2], qt.Equals, drops[0])
	c.Assert(nodes[3], qt.DeepEquals, ast.NewRawSQL("DROP DICTIONARY `other`;"))
	c.Assert(nodes[4], qt.Equals, drops[1])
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

func TestDictionaryAndTableShareANamespace(t *testing.T) {
	c := qt.New(t)
	dictionaries := []schemaext.Dictionary{{Schema: "app", Name: "words"}}
	tables := []schemamodel.Table{{Name: "words"}}
	desired := &schemamodel.Database{Tables: tables}
	current := &catalog.Database{Dictionaries: dictionaries}

	c.Assert(chdictionary.CheckTableNames(desired, current, "app"), qt.ErrorMatches, `.*words.*a dictionary has that name`)
	c.Assert(chdictionary.CheckTableNames(desired, current, "other"), qt.IsNil)
	desired.Dictionaries = dictionaries
	current.Dictionaries = nil
	c.Assert(chdictionary.CheckTableNames(desired, current, "app"), qt.ErrorMatches, `.*words.*a dictionary has that name`)
	desired.Tables = nil
	current.Tables = []catalog.Table{{Name: "words"}}
	c.Assert(chdictionary.CheckTableNames(desired, current, "app"), qt.ErrorMatches, `.*words.*a table has that name`)
	c.Assert(chdictionary.CheckTableNames(desired, current, "other"), qt.IsNil)
}
