package providers_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/providers"
	"ptah.run/internal/providercatalog"
	"ptah.run/internal/providerdiagnostic"
)

func TestProviderCatalogWithoutInstallations(t *testing.T) {
	c := qt.New(t)
	command := providers.NewCommand()
	var out bytes.Buffer
	command.SetOut(&out)
	command.SetArgs([]string{"list", "--json"})
	c.Assert(command.ExecuteContext(c.Context()), qt.IsNil)
	var report struct {
		Catalog       []providercatalog.Entry
		Installations []any
	}
	c.Assert(json.Unmarshal(out.Bytes(), &report), qt.IsNil)
	c.Assert(report.Catalog, qt.DeepEquals, providercatalog.Entries())
	c.Assert(report.Installations, qt.HasLen, 0)
}

func TestProviderCheckReportsStructuredMissingInstallation(t *testing.T) {
	for _, entry := range providercatalog.Entries() {
		t.Run(entry.EngineID, func(t *testing.T) {
			c := qt.New(t)
			t.Setenv("XDG_CACHE_HOME", c.TempDir())
			t.Setenv("HOME", c.TempDir())
			t.Setenv("LocalAppData", c.TempDir())
			command := providers.NewCommand()
			var out, stderr bytes.Buffer
			command.SetOut(&out)
			command.SetErr(&stderr)
			command.SetArgs([]string{"check", "--provider-engine", entry.EngineID, "--json"})
			c.Assert(command.ExecuteContext(c.Context()), qt.IsNotNil)
			var report struct {
				Status     string
				Diagnostic providerdiagnostic.Diagnostic
			}
			c.Assert(json.Unmarshal(out.Bytes(), &report), qt.IsNil)
			c.Assert(report.Status, qt.Equals, "failed")
			c.Assert(report.Diagnostic.Code, qt.Equals, "provider_missing")
			c.Assert(report.Diagnostic.EngineID, qt.Equals, entry.EngineID)
			c.Assert(report.Diagnostic.SetupURL, qt.Equals, entry.SetupURL)
			c.Assert(stderr.String(), qt.Contains, entry.SetupURL)
		})
	}
}

// Each case is refused before any request, so the shipped command needs no
// release server.
func TestProviderInstallRefusesBeforeDownloading(t *testing.T) {
	for _, test := range []struct {
		name string
		args []string
		code string
	}{
		{"unknown engine", []string{"oracle"}, "provider_unknown_engine"},
		{"a mirror without a version", []string{"ydb", "--download-base-url", "http://127.0.0.1:1/mirror"}, "provider_version_required"},
		{"a version that is not semantic", []string{"ydb", "--version", "latest"}, "provider_version_invalid"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			t.Setenv("XDG_CACHE_HOME", c.TempDir())
			t.Setenv("HOME", c.TempDir())
			t.Setenv("LocalAppData", c.TempDir())
			command := providers.NewCommand()
			var out, stderr bytes.Buffer
			command.SetOut(&out)
			command.SetErr(&stderr)
			command.SetArgs(append(append([]string{"install"}, test.args...), "--json"))
			c.Assert(command.ExecuteContext(c.Context()), qt.IsNotNil)
			var report struct {
				Status     string
				Diagnostic providerdiagnostic.Diagnostic
			}
			c.Assert(json.Unmarshal(out.Bytes(), &report), qt.IsNil)
			c.Assert(report.Status, qt.Equals, "failed")
			c.Assert(report.Diagnostic.Code, qt.Equals, test.code)
		})
	}
}

func TestProviderInstallTakesExactlyOneEngine(t *testing.T) {
	c := qt.New(t)
	for _, args := range [][]string{{"install"}, {"install", "ydb", "duckdb"}} {
		command := providers.NewCommand()
		command.SetOut(&bytes.Buffer{})
		command.SetErr(&bytes.Buffer{})
		command.SetArgs(args)
		c.Assert(command.ExecuteContext(c.Context()), qt.IsNotNil, qt.Commentf("%v", args))
	}
}

// Listing reads the manifest and starts nothing, so the executable is a plain
// file and the entry carries no digest.
func TestProviderListShowsLaunchOptions(t *testing.T) {
	c := qt.New(t)
	root := c.TempDir()
	executable := filepath.Join(root, "provider")
	c.Assert(os.WriteFile(executable, []byte("provider"), 0o600), qt.IsNil)
	entry, err := json.Marshal(map[string]any{
		"provider_id": "example.org/custom", "executable": executable, "engines": []map[string]any{{"id": "custom"}},
		"args": []string{"--config", "prod config.yaml", ""}, "working_directory": root,
	})
	c.Assert(err, qt.IsNil)
	manifest := filepath.Join(root, "providers.json")
	c.Assert(os.WriteFile(manifest, []byte(`{"format_version":2,"providers":[`+string(entry)+`]}`), 0o600), qt.IsNil)

	var report struct {
		Installations []struct {
			Args             []string `json:"args"`
			WorkingDirectory string   `json:"working_directory"`
			Status           string   `json:"status"`
		} `json:"installations"`
	}
	c.Assert(json.Unmarshal(runProviders(c, "list", "--provider-config", manifest, "--json"), &report), qt.IsNil)
	c.Assert(report.Installations, qt.HasLen, 1)
	c.Assert(report.Installations[0].Args, qt.DeepEquals, []string{"--config", "prod config.yaml", ""})
	c.Assert(report.Installations[0].WorkingDirectory, qt.Equals, root)
	c.Assert(report.Installations[0].Status, qt.Equals, "unpinned")

	text := string(runProviders(c, "list", "--provider-config", manifest))
	c.Assert(text, qt.Contains, "example.org/custom\tunpinned\t"+executable+"\targs: --config \"prod config.yaml\" \"\"\tworking directory: "+root+"\n")
}

// An entry without launch options prints the row it prints without the
// fields, and its JSON carries neither key.
func TestProviderListOmitsAbsentLaunchOptions(t *testing.T) {
	c := qt.New(t)
	root := c.TempDir()
	executable := filepath.Join(root, "provider")
	c.Assert(os.WriteFile(executable, []byte("provider"), 0o600), qt.IsNil)
	path, err := json.Marshal(executable)
	c.Assert(err, qt.IsNil)
	manifest := filepath.Join(root, "providers.json")
	c.Assert(os.WriteFile(manifest, []byte(`{"format_version":2,"providers":[{"provider_id":"example.org/custom","executable":`+
		string(path)+`,"engines":[{"id":"custom"}]}]}`), 0o600), qt.IsNil)

	c.Assert(string(runProviders(c, "list", "--provider-config", manifest, "--json")), qt.Not(qt.Matches), `(?s).*"(args|working_directory)".*`)
	c.Assert(string(runProviders(c, "list", "--provider-config", manifest)), qt.Contains, "example.org/custom\tunpinned\t"+executable+"\n")
}

func runProviders(c *qt.C, args ...string) []byte {
	c.Helper()
	command := providers.NewCommand()
	var out, stderr bytes.Buffer
	command.SetOut(&out)
	command.SetErr(&stderr)
	command.SetArgs(args)
	c.Assert(command.ExecuteContext(c.Context()), qt.IsNil, qt.Commentf("stderr: %s", stderr.String()))
	return out.Bytes()
}
