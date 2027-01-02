package providers_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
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
	command.SetArgs([]string{"list", "--format=json"})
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
			command.SetArgs([]string{"check", "--provider-engine", entry.EngineID, "--format=json"})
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

// A provider identity that the other commands cannot register is refused by
// the check as well, and before the executable starts.
func TestProviderCheckRefusesAnIdentityWithoutANamespace(t *testing.T) {
	for _, id := range []string{"fixture", "acme/fixture"} {
		t.Run(id, func(t *testing.T) {
			c := qt.New(t)
			root := c.TempDir()
			executable := filepath.Join(root, "provider")
			c.Assert(os.WriteFile(executable, []byte("no program"), 0o600), qt.IsNil)
			entry, err := json.Marshal(map[string]any{"provider_id": id, "executable": executable, "engines": []map[string]any{{"id": "custom"}}})
			c.Assert(err, qt.IsNil)
			manifest := filepath.Join(root, "providers.json")
			c.Assert(os.WriteFile(manifest, []byte(`{"format_version":2,"providers":[`+string(entry)+`]}`), 0o600), qt.IsNil)
			command := providers.NewCommand()
			var out, stderr bytes.Buffer
			command.SetOut(&out)
			command.SetErr(&stderr)
			command.SetArgs([]string{"check", "--provider-config", manifest, "--provider-engine", "custom", "--format=json"})

			c.Assert(command.ExecuteContext(c.Context()), qt.IsNotNil)

			var report struct{ Diagnostic providerdiagnostic.Diagnostic }
			c.Assert(json.Unmarshal(out.Bytes(), &report), qt.IsNil)
			c.Assert(report.Diagnostic.Code, qt.Equals, "provider_incompatible")
			c.Assert(report.Diagnostic.Message, qt.Contains, "provider identity "+strconv.Quote(id)+" is not a namespaced path such as example.com/provider")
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
			command.SetArgs(append(append([]string{"install"}, test.args...), "--format=json"))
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
	// A space leaves the directory as written, unlike an argument.
	directory := filepath.Join(root, "with space")
	c.Assert(os.Mkdir(directory, 0o700), qt.IsNil)
	entry, err := json.Marshal(map[string]any{
		"provider_id": "example.org/custom", "executable": executable, "engines": []map[string]any{{"id": "custom"}},
		"args": []string{"--config", "prod config.yaml", "", `say="hi"`, "it's", `back\slash`, "zw\u200bsp"}, "working_directory": directory,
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
	c.Assert(json.Unmarshal(runProviders(c, "list", "--provider-config", manifest, "--format=json"), &report), qt.IsNil)
	c.Assert(report.Installations, qt.HasLen, 1)
	c.Assert(report.Installations[0].Args, qt.DeepEquals, []string{"--config", "prod config.yaml", "", `say="hi"`, "it's", `back\slash`, "zw\u200bsp"})
	c.Assert(report.Installations[0].WorkingDirectory, qt.Equals, directory)
	c.Assert(report.Installations[0].Status, qt.Equals, "unpinned")

	text := string(runProviders(c, "list", "--provider-config", manifest))
	c.Assert(text, qt.Contains, "example.org/custom\tunpinned\t"+executable+
		`	args: --config "prod config.yaml" "" "say=\"hi\"" "it's" "back\\slash" "zw\u200bsp"`+"\tworking directory: "+directory+"\n")
}

// A working directory holding a tab or a line break would add a column to the
// tab-separated row or split it, and one holding a quote would read as quoted,
// so each is printed quoted. The directory does not exist, which list reports
// as the row's status: Windows refuses these characters in a file name.
func TestProviderListQuotesAWorkingDirectoryThatWouldSplitTheRow(t *testing.T) {
	for _, test := range []struct{ name, directory string }{
		{"a tab", "tab\there"},
		{"a line break", "line\nbreak"},
		{"a quote", `quo"te`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			root := c.TempDir()
			executable := filepath.Join(root, "provider")
			c.Assert(os.WriteFile(executable, []byte("provider"), 0o600), qt.IsNil)
			directory := filepath.Join(root, test.directory)
			entry, err := json.Marshal(map[string]any{
				"provider_id": "example.org/custom", "executable": executable, "engines": []map[string]any{{"id": "custom"}},
				"working_directory": directory,
			})
			c.Assert(err, qt.IsNil)
			manifest := filepath.Join(root, "providers.json")
			c.Assert(os.WriteFile(manifest, []byte(`{"format_version":2,"providers":[`+string(entry)+`]}`), 0o600), qt.IsNil)

			text := string(runProviders(c, "list", "--provider-config", manifest))

			c.Assert(text, qt.Contains, "example.org/custom\tprovider_working_directory_missing (unpinned)\t"+executable+
				"\tworking directory: "+strconv.Quote(directory)+"\n")
		})
	}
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

	c.Assert(string(runProviders(c, "list", "--provider-config", manifest, "--format=json")), qt.Not(qt.Matches), `(?s).*"(args|working_directory)".*`)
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
