package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/parser"
)

// TestParse_YugabyteDBKeyColumn_HappyPath reads a word that says what
// YugabyteDB does with the column anyway.
func TestParse_YugabyteDBKeyColumn_HappyPath(t *testing.T) {
	for _, key := range []string{"id, b", "id HASH, b", "(id) HASH", "(id) HASH, b ASC", "id HASH, b ASC"} {
		t.Run(key, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parser.NewParser("CREATE TABLE t (id int, b int, PRIMARY KEY ("+key+"));", parser.WithDialect(platform.YugabyteDB)).Parse()

			c.Assert(err, qt.IsNil)
			c.Assert(statements.Statements, qt.HasLen, 1)
		})
	}
}

// TestParse_YugabyteDBKeyColumn_FailurePath refuses a word that builds another
// table than the key without it. PostgreSQL has none of them on a key, and
// every other engine keeps reading its own.
func TestParse_YugabyteDBKeyColumn_FailurePath(t *testing.T) {
	for _, test := range []struct{ key, word string }{
		{key: "(id,b) HASH", word: "hash sharding on multiple columns"},
		{key: "id ASC", word: "ASC after the key column id"},
		{key: "id DESC, b", word: "DESC after the key column id"},
		{key: "id, b DESC", word: "DESC after the key column b"},
		{key: "id, b HASH", word: "HASH after the key column b"},
	} {
		t.Run(test.key, func(t *testing.T) {
			c := qt.New(t)

			_, err := parser.NewParser("CREATE TABLE t (id int, b int, PRIMARY KEY ("+test.key+"));", parser.WithDialect(platform.YugabyteDB)).Parse()

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, "(?s).*"+test.word+" decides how yugabytedb splits the table.*")
		})
	}
}
