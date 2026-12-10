package lexer_test

import (
	"os"
	"testing"

	"ptah.run/core/platform"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// FuzzLexer lexes each input with the default options and with ClickHouse's,
// whose descriptor turns on the most scanner rules, and requires that both
// reach the end of the input. A scanner that stops advancing on a rune it
// started a token on hangs in NextToken, and the fuzz run reports the input.

func FuzzLexer(f *testing.F) {
	for _, path := range []string{
		"../../integration/internal/fixtures/migrations/basic/0000000001_create_users_table.up.sql",
		"../../integration/internal/fixtures/migrations/basic/0000000002_create_posts_table.up.sql",
		"../../integration/internal/fixtures/migrations/basic/0000000003_create_comments_table.up.sql",
		"../../integration/internal/fixtures/migrations/basic_mysql/0000000001_create_users_table.up.sql",
		"../../integration/internal/fixtures/migrations/basic_mysql/0000000002_create_posts_table.up.sql",
	} {
		addLexerSeedFile(f, path)
	}

	for _, seed := range []string{
		"CREATE TABLE café (id INT, naïve TEXT);",
		"CREATE TABLE таблица (ключ INT);",
		"$тег$héllo$тег$",
		"SELECT 'héllo 🚀';",
		// unicode.IsDigit starts a number on a digit outside ASCII.
		"CREATE TABLE t (a UInt8 DEFAULT ٣) ENGINE = Memory",
		"SELECT １, ٣e٣, 0x٣, 1_٣, 1.٣",
	} {
		f.Add(seed)
	}

	options := []lexer.Options{{}, dialectlexer.Options(platform.ClickHouse)}
	f.Fuzz(func(t *testing.T, input string) {
		for _, opts := range options {
			l := lexer.NewLexerWithOptions(input, opts)
			reached := false
			for tokens := 0; tokens <= len(input)+1 && !reached; tokens++ {
				reached = l.NextToken().Type == lexer.TokenEOF
			}
			if !reached {
				t.Fatalf("lexer did not reach EOF after %d tokens", len(input)+1)
			}
		}
	})
}

func addLexerSeedFile(f *testing.F, path string) {
	f.Helper()

	seed, err := os.ReadFile(path)
	if err != nil {
		f.Fatalf("read fuzz seed %s: %v", path, err)
	}
	f.Add(string(seed))
}
