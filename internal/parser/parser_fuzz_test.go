package parser_test

import (
	"os"
	"testing"
	"time"

	"ptah.run/internal/builtindialects"
	"ptah.run/internal/parser"
)

// FuzzParseSQL parses arbitrary text without a dialect and under every built-in
// one. A dialect selects grammar that the parser does not reach without it.
func FuzzParseSQL(f *testing.F) {
	dialects := parserDialects()
	for _, path := range []string{
		"../../integration/internal/fixtures/migrations/basic/0000000001_create_users_table.up.sql",
		"../../integration/internal/fixtures/migrations/basic/0000000002_create_posts_table.up.sql",
		"../../integration/internal/fixtures/migrations/basic/0000000003_create_comments_table.up.sql",
		"../../integration/internal/fixtures/migrations/basic_mysql/0000000001_create_users_table.up.sql",
		"../../integration/internal/fixtures/migrations/basic_mysql/0000000002_create_posts_table.up.sql",
		"../../integration/internal/fixtures/migrations/basic_mysql/0000000003_create_comments_table.up.sql",
	} {
		addParserSeedFile(f, path, len(dialects))
	}

	f.Fuzz(func(t *testing.T, sql string, dialect uint8) {
		_, _ = parser.NewParser(sql,
			parser.WithTimeout(time.Second),
			parser.WithDialect(dialects[int(dialect)%len(dialects)]),
		).Parse()
	})
}

// parserDialects returns no dialect and then every built-in one.
func parserDialects() []string {
	dialects := []string{""}
	for _, described := range builtindialects.Descriptors() {
		dialects = append(dialects, described.Name)
	}
	return dialects
}

func addParserSeedFile(f *testing.F, path string, dialects int) {
	f.Helper()

	seed, err := os.ReadFile(path)
	if err != nil {
		f.Fatalf("read fuzz seed %s: %v", path, err)
	}
	for dialect := range dialects {
		f.Add(string(seed), uint8(dialect)) // #nosec G115 -- the index of a built-in dialect
	}
}
