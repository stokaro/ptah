package generate_test

import (
	"os"
	"path/filepath"
	"regexp"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
)

// nullSafeKeySchema is a ClickHouse table whose sorting key keeps the
// Nullable column n through the null-safe comparison.
func nullSafeKeySchema(c *qt.C) string {
	c.Helper()
	path := filepath.Join(c.TempDir(), "schema.sql")
	content := "CREATE TABLE events (id Int32, n Nullable(Int32)) ENGINE = MergeTree ORDER BY (id, n <=> 0);\n"
	c.Assert(os.WriteFile(path, []byte(content), 0o600), qt.IsNil)
	return path
}

// A server version of 25.10 or newer selects the preset that holds the key,
// so the key renders as written.
func TestGenerateCommand_StoredNullSafeComparison_HappyPath(t *testing.T) {
	for _, version := range []string{"25.10", "26.11.9.22"} {
		t.Run(version, func(t *testing.T) {
			c := qt.New(t)

			stdout, stderr, err := renderFixture(c, "--schema-file", nullSafeKeySchema(c), "--dialect", "clickhouse", "--server-version", version)

			c.Assert(err, qt.IsNil, qt.Commentf("stderr:\n%s", stderr))
			c.Assert(stdout, qt.Contains, "ORDER BY (id, n <=> 0)")
		})
	}
}

// Without a server version the render reads the dialect's default preset,
// ClickHouse24, and a version below 25.10 reads one of the two presets that
// lack the key. Each refuses the table before a statement is written.
func TestGenerateCommand_StoredNullSafeComparison_FailurePath(t *testing.T) {
	for _, row := range []struct {
		name string
		args []string
	}{
		{name: "no server version"},
		{name: "24.10", args: []string{"--server-version", "24.10.4.191"}},
		{name: "25.9", args: []string{"--server-version", "25.9.7"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			args := append([]string{"--schema-file", nullSafeKeySchema(c), "--dialect", "clickhouse"}, row.args...)
			stdout, _, err := renderFixture(c, args...)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `(?s).*`+regexp.QuoteMeta(`ClickHouse: the ORDER BY of table "events" holds the null-safe comparison <=>, `+
				"which ClickHouse 25.10 and newer evaluate outside JOIN ON")+`.*`)
			c.Assert(stdout, qt.Equals, "")
		})
	}
}
