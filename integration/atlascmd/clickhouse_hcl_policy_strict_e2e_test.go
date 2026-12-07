//go:build integration

package atlas_test

import (
	"net/url"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// Strict mode refuses the authored policy before another dev dialect can omit it.
func TestStrictCompatRefusesClickHouseHCLPolicy(t *testing.T) {
	c := qt.New(t)
	compat := buildSchemaInspectBinary(c, "ptah-compat", "ptah.run/cmd/ptah-compat")
	path := filepath.Join(c.TempDir(), "schema.hcl")
	c.Assert(os.WriteFile(path, []byte(`row_policy "p" { on = table.orders }`), 0o600), qt.IsNil)
	source := (&url.URL{Scheme: "file", Path: filepath.ToSlash(path)}).String()
	stdout, stderr, code := runAtlasBinary(compat, strictCompat, "schema", "inspect", "--url", source, "--dev-url", "sqlite://:memory:")
	c.Assert(code, qt.Not(qt.Equals), 0)
	c.Assert(stdout, qt.Equals, "")
	c.Assert(stderr, qt.Contains, `strict compatibility does not support database dialect "clickhouse"`)
}

// Strict mode refuses a ClickHouse column codec and TTL before a dev database
// of another dialect leaves them out. The default surface reads them and
// leaves them out of the SQLite schema it inspects, as it leaves out every
// value bound to another engine; the same document without them is accepted
// in strict mode, so the refusal is about the attributes.
func TestStrictCompatRefusesClickHouseHCLColumnStorage(t *testing.T) {
	compat := buildSchemaInspectBinary(qt.New(t), "ptah-compat", "ptah.run/cmd/ptah-compat")
	tests := []struct {
		name, body, wantStderr, wantStdout string
		env                                []string
		wantCode                           int
	}{
		{name: "strict with the attributes", env: strictCompat, wantCode: 1,
			body:       "    codec = sql(\"ZSTD(3)\")\n    ttl = sql(\"ts + INTERVAL 1 DAY\")\n",
			wantStderr: `desired schema facet ptah.run/clickhouse/column: Atlas Community Edition strict compatibility does not support database dialect "clickhouse"`},
		{name: "strict without them", env: strictCompat, wantStdout: "column \"body\" {\n    type = sql(\"TEXT\")\n  }"},
		{name: "default with the attributes", body: "    codec = sql(\"ZSTD(3)\")\n",
			wantStdout: "column \"body\" {\n    type = sql(\"TEXT\")\n  }"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			path := filepath.Join(c.TempDir(), "schema.hcl")
			document := "schema \"main\" {}\ntable \"t\" {\n  schema = schema.main\n  column \"ts\" {\n    type = integer\n  }\n  column \"body\" {\n    type = text\n" +
				test.body + "  }\n}\n"
			c.Assert(os.WriteFile(path, []byte(document), 0o600), qt.IsNil)
			source := (&url.URL{Scheme: "file", Path: filepath.ToSlash(path)}).String()

			stdout, stderr, code := runAtlasBinary(compat, test.env, "schema", "inspect", "--url", source, "--dev-url", "sqlite://:memory:")

			c.Assert(code, qt.Equals, test.wantCode, qt.Commentf("stdout:\n%s\nstderr:\n%s", stdout, stderr))
			c.Assert(stderr, qt.Contains, test.wantStderr)
			c.Assert(stdout, qt.Contains, test.wantStdout)
		})
	}
}
