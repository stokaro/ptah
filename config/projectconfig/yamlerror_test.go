package projectconfig_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/config/projectconfig"
)

// The go-yaml strict decoder reports failures against the Go type it decodes
// into. These tests hold every ptah.yaml diagnostic to the rule that it names
// something the user wrote, never a symbol from this package.

func chdirWith(c *qt.C, files map[string]string) {
	dir := c.TempDir()
	for name, content := range files {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600), qt.IsNil)
	}
	original, err := os.Getwd()
	c.Assert(err, qt.IsNil)
	c.Assert(os.Chdir(dir), qt.IsNil)
	c.Cleanup(func() {
		c.Assert(os.Chdir(original), qt.IsNil)
	})
}

// TestLoadExplicitConfigOverHCLBlamesTheFlag covers a caller putting an HCL
// path in PtahPath. The real problem is what that field accepts, not which
// YAML node kind the decoder found.
//
// The CLI routes a --config path ending in .hcl to AtlasPath instead
// (stokaro/ptah#1215), so an operator does not reach this message by typing
// `--config atlas.hcl`. This layer still refuses, because PtahPath names the
// ptah.yaml and a caller filling it with HCL has made a mistake the loader
// should not paper over -- and the advice says where the .hcl belongs.
func TestLoadExplicitConfigOverHCLBlamesTheFlag(t *testing.T) {
	c := qt.New(t)
	chdirWith(c, map[string]string{"atlas.hcl": "env \"local\" {\n  url = \"sqlite://file.db\"\n}\n"})

	_, err := projectconfig.Load(projectconfig.LoadOptions{PtahPath: "atlas.hcl", EnvName: "local"})

	c.Assert(err, qt.ErrorMatches, `--config takes a ptah\.yaml file, and atlas\.hcl is not a YAML mapping \(line 1: found !!str\); an Atlas project config is discovered as \./atlas\.hcl, named on --config when it ends in \.hcl, and selected with --env`)
	c.Assert(err.Error(), qt.Not(qt.Contains), "projectconfig")
	c.Assert(err.Error(), qt.Not(qt.Contains), "unmarshal")
}

// TestLoadDiscoveredPtahFileDoesNotBlameTheFlag is the control for the case
// above: a conventional ./ptah.yaml that is not a mapping was not selected by
// --config, so the diagnostic must not blame it.
func TestLoadDiscoveredPtahFileDoesNotBlameTheFlag(t *testing.T) {
	c := qt.New(t)
	chdirWith(c, map[string]string{projectconfig.PtahFileName: "- not-a-mapping\n"})

	_, err := projectconfig.Load(projectconfig.LoadOptions{})

	c.Assert(err, qt.ErrorMatches, `failed to parse ptah config ptah\.yaml: line 1: expected a YAML mapping of ptah\.yaml keys, found !!seq`)
	c.Assert(err.Error(), qt.Not(qt.Contains), "--config")
	c.Assert(err.Error(), qt.Not(qt.Contains), "projectconfig")
}

// TestLoadExplicitValidConfigStillLoads is the positive control: the
// explicit-path branch above must not have made --config refuse real files.
func TestLoadExplicitValidConfigStillLoads(t *testing.T) {
	c := qt.New(t)
	chdirWith(c, map[string]string{"custom.yaml": "url: \"sqlite://file.db\"\n"})

	cfg, err := projectconfig.Load(projectconfig.LoadOptions{PtahPath: "custom.yaml"})

	c.Assert(err, qt.IsNil)
	c.Assert(cfg.DatabaseURL, qt.Equals, "sqlite://file.db")
}

// TestParsePtahTypeMismatchNamesTheBlock covers a mismatch reported against a
// nested type rather than the document type.
func TestParsePtahTypeMismatchNamesTheBlock(t *testing.T) {
	c := qt.New(t)

	_, err := projectconfig.ParsePtah([]byte("migration: not-a-block\n"), "ptah.yaml", "")

	c.Assert(err, qt.ErrorMatches, `failed to parse ptah config ptah\.yaml: line 1: cannot read !!str as the ptah\.yaml migration block`)
	c.Assert(err.Error(), qt.Not(qt.Contains), "projectconfig")
}

// TestParsePtahNamesTheKeyOfAWrongValue holds each message to the key and to
// words for the value. The line number alone does not say which value of a
// one-line mapping is wrong.
func TestParsePtahNamesTheKeyOfAWrongValue(t *testing.T) {
	for _, test := range []struct{ name, document, want string }{
		{"env is a list", `env: [a]`, `line 1: "env" must be a mapping of environment names`},
		{"env is text", `env: a`, `line 1: "env" must be a mapping of environment names`},
		{"one env is text", `env: {x: foo}`, `line 1: "env.x" must be a mapping of ptah\.yaml keys`},
		{"list from text", `schemas: app`, `line 1: "schemas" must be a list of strings`},
		{"list element", "schemas:\n  - app\n  - {b: c}\n", `line 3: "schemas" must be a list of strings`},
		{"boolean", `migration: {log: "no way"}`, `line 1: "migration\.log" must be true or false`},
		{"text", `url: [a]`, `line 1: "url" must be a string`},
		{"number", `lint: {latest: some}`, `line 1: "lint\.latest" must be a whole number that fits in 64 bits`},
		{"a key of an env", `env: {x: {dev: sqlite://d.db, exclude: b}}`, `line 1: "env\.x\.exclude" must be a list of strings`},
		{"a block of an env", `env: {x: {lint: 5}}`, `line 1: cannot read !!int as the ptah\.yaml env\.x\.lint block`},
		{
			"unknown key with a space", `my key: 1`,
			`line 1: unknown ptah\.yaml key "my key"; supported keys are url, dev, .*, env`,
		},
		{
			"unknown key in a block of an env", `env: {x: {diff: {drop_table: {if exists: true}}}}`,
			`line 1: unknown ptah\.yaml key "if exists" under diff\.drop_table; supported keys are if_exists, cascade`,
		},
		{
			"unknown key of an env", `env: {x: {my key: 1}}`,
			`line 1: unknown ptah\.yaml key "my key"; supported keys are url, dev, .*, external_schema`,
		},
		{
			"two values on one line", `{exclude: b, url: [a]}`,
			`\n  line 1: "exclude" must be a list of strings\n  line 1: "url" must be a string`,
		},
		{"a value behind an alias", "url: &u text\nschemas: *u\n", `line 1: "schemas" must be a list of strings`},
		{
			"a merged block", "env:\n  a: {url: &a sqlite://a.db}\n  b: {<<: {exclude: b}}\n",
			`line 3: "env\.b\.exclude" must be a list of strings`,
		},
		{
			"a merged alias", "migration: &m {dir: d}\nenv: {x: {<<: *m}}\n",
			`line 1: unknown ptah\.yaml key "dir"`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := projectconfig.ParsePtah([]byte(test.document), "y.yaml", "")

			c.Assert(err, qt.ErrorMatches, `failed to parse ptah config y\.yaml: ?`+test.want)
		})
	}
}

// A null leaves a key unset and a quoted number is text, so a document with
// both and one mistake reports the mistake alone.
func TestParsePtahReportsOnlyWhatTheDecoderRefuses(t *testing.T) {
	c := qt.New(t)

	_, err := projectconfig.ParsePtah([]byte(
		"url:\nschemas: [1, ~, true]\nmigration:\nlint: {latest: 3}\nenv: {x: }\ndev: {}\n"), "y.yaml", "")

	c.Assert(err, qt.ErrorMatches, `failed to parse ptah config y\.yaml: line 6: "dev" must be a string`)
}

func TestParsePtahRepeatedKeyKeepsItsMessage(t *testing.T) {
	c := qt.New(t)

	_, err := projectconfig.ParsePtah([]byte("url: a\nurl: b\n"), "y.yaml", "")

	c.Assert(err, qt.ErrorMatches,
		`failed to parse ptah config y\.yaml: line 2: mapping key "url" already defined at line 1`)
}

// TestParsePtahReportsEveryUnknownKey pins the multi-error rendering: a file
// with two mistakes reports both, each naming its own key and line.
func TestParsePtahReportsEveryUnknownKey(t *testing.T) {
	c := qt.New(t)

	_, err := projectconfig.ParsePtah([]byte("urll: a\nsrc: [b]\n"), "ptah.yaml", "")

	c.Assert(err, qt.IsNotNil)
	c.Assert(err.Error(), qt.Contains, `line 1: unknown ptah.yaml key "urll"`)
	c.Assert(err.Error(), qt.Contains, `line 2: unknown ptah.yaml key "src"`)
	c.Assert(err.Error(), qt.Not(qt.Contains), "projectconfig")
}

// TestParsePtahSyntaxErrorSurvivesTranslation is the non-interference control:
// a plain YAML syntax error carries no Go type name and must reach the user
// unchanged rather than being rewritten into an unknown-key report.
func TestParsePtahSyntaxErrorSurvivesTranslation(t *testing.T) {
	c := qt.New(t)

	_, err := projectconfig.ParsePtah([]byte("url: \"unterminated\n"), "ptah.yaml", "")

	c.Assert(err, qt.ErrorMatches, `(?s)failed to parse ptah config ptah\.yaml: yaml: .*`)
	c.Assert(err.Error(), qt.Not(qt.Contains), "unknown ptah.yaml key")
}
