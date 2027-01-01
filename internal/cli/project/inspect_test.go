package project_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/project"
)

// projectFile writes an atlas.hcl and returns its path.
func projectFile(c *qt.C, document string) string {
	c.Helper()

	path := filepath.Join(c.TempDir(), "atlas.hcl")
	c.Assert(os.WriteFile(path, []byte(document), 0o600), qt.IsNil)
	return path
}

// runInspect executes the verb and returns stdout, stderr and the error.
func runInspect(c *qt.C, args ...string) (stdout, stderr string, err error) {
	c.Helper()

	cmd := project.NewProjectCommand()
	var out, errOut bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	cmd.SetArgs(args)
	err = cmd.Execute()
	return out.String(), errOut.String(), err
}

// A run that names no env applies none, so the report names the envs the file
// declares. Without the line, every setting reads "not set" and the report looks
// like a file Ptah does not read.
func TestProjectInspect_NamesTheEnvsARunWithoutEnvLeavesOut(t *testing.T) {
	c := qt.New(t)
	path := projectFile(c, `
env "local" {
  url = "postgres://localhost:5432/app?sslmode=disable"
}
`)

	stdout, _, err := runInspect(c, "inspect", "--atlas-config", path)

	c.Assert(err, qt.IsNil)
	c.Assert(stdout, qt.Contains, "Environment: none selected; "+path+` declares env "local". Pass --env to resolve one.`)
	c.Assert(stdout, qt.Contains, "database url     (not set)")
	c.Assert(stdout, qt.Not(qt.Contains), "postgres://localhost:5432/app")
}

// The JSON form names the same envs, with the file that declares each.
func TestProjectInspect_JSONNamesTheEnvsARunWithoutEnvLeavesOut(t *testing.T) {
	c := qt.New(t)
	path := projectFile(c, `
env "local" {
  url = "postgres://localhost:5432/app?sslmode=disable"
}
env "prod" {
  url = "postgres://db.example:5432/app?sslmode=disable"
}
`)

	stdout, _, err := runInspect(c, "inspect", "--atlas-config", path, "--format", "json")

	c.Assert(err, qt.IsNil)
	c.Assert(stdout, qt.Contains, `"unselected_envs": [`)
	var report project.Report
	c.Assert(json.Unmarshal([]byte(stdout), &report), qt.IsNil)
	c.Assert(report.Env, qt.Equals, "")
	c.Assert(report.UnselectedEnvs, qt.DeepEquals, []project.DeclaredEnv{
		{File: path, Name: "local"},
		{File: path, Name: "prod"},
	})
}

// The verb reports what Ptah acts on.
func TestProjectInspect_ReportsWhatIsCarried(t *testing.T) {
	c := qt.New(t)
	path := projectFile(c, `
env "local" {
  url     = "postgres://localhost:5432/app?sslmode=disable"
  dev     = "docker://postgres/17/dev"
  schemas = ["public", "app"]
}
`)

	stdout, _, err := runInspect(c, "inspect", "--atlas-config", path, "--env", "local")

	c.Assert(err, qt.IsNil)
	c.Assert(stdout, qt.Contains, "Environment: local")
	c.Assert(stdout, qt.Not(qt.Contains), "none selected")
	c.Assert(stdout, qt.Contains, "postgres://localhost:5432/app")
	c.Assert(stdout, qt.Contains, "docker://postgres/17/dev")
	c.Assert(stdout, qt.Contains, "public, app")
}

// The report says which database a project names and keeps its credentials out,
// in text and in JSON, whatever form the address is written in.
func TestProjectInspect_RepeatsNoPassword(t *testing.T) {
	tests := []struct {
		name    string
		address string
		want    string
	}{
		// #nosec G101 -- fixture URL with a made-up password, not a credential
		{name: "a URL", address: "postgres://app:Xk9Lm@db.internal/shop", want: "postgres://app:***@db.internal/shop"},
		{name: "a DSN", address: "mysql://app:Xk9Lm/q@tcp(db.internal:3306)/shop", want: "mysql://app:***@tcp(db.internal:3306)/shop"},
		{name: "a DSN with no scheme", address: "app:Xk9Lm@tcp(db.internal:3306)/shop", want: "app:***@tcp(db.internal:3306)/shop"},
		{name: "a secret parameter", address: "postgres://db.internal/shop?sslpassword=Xk9Lm", want: "postgres://db.internal/shop?sslpassword=redacted"},
	}

	for _, test := range tests {
		for _, format := range []string{"text", "json"} {
			t.Run(test.name+"/"+format, func(t *testing.T) {
				c := qt.New(t)
				path := projectFile(c, `
env "local" {
  url = "`+test.address+`"
  dev = "`+test.address+`"
  src = ["`+test.address+`"]
}
`)

				stdout, _, err := runInspect(c, "inspect", "--atlas-config", path, "--env", "local", "--format", format)

				c.Assert(err, qt.IsNil)
				c.Assert(stdout, qt.Not(qt.Contains), "Xk9Lm")
				c.Assert(stdout, qt.Contains, test.want)
			})
		}
	}
}

// A setting the file does not carry is named as absent rather than omitted.
//
// A list of only what happens to be present answers "what did I write". The
// operator's question is "what does Ptah do with this project", and an unset
// dev database is part of that answer.
func TestProjectInspect_NamesTheSettingsTheFileDoesNotSet(t *testing.T) {
	c := qt.New(t)
	path := projectFile(c, `
env "local" {
  url = "postgres://localhost:5432/app?sslmode=disable"
}
`)

	stdout, _, err := runInspect(c, "inspect", "--atlas-config", path, "--env", "local")

	c.Assert(err, qt.IsNil)
	c.Assert(stdout, qt.Contains, "dev url          (not set)")
	c.Assert(stdout, qt.Contains, "exclude          (not set)")
}

// A name the file declares and nothing acts on is reported with its position.
//
// This is the half that cannot be obtained any other way: Atlas CE reports
// nothing for a name it does not know, so a setting that silently does nothing
// is indistinguishable from one that works.
func TestProjectInspect_NamesWhatItReadAndIgnored(t *testing.T) {
	c := qt.New(t)
	path := projectFile(c, `
env "local" {
  url        = "postgres://localhost:5432/app?sslmode=disable"
  project = "this does nothing"
}
`)

	stdout, _, err := runInspect(c, "inspect", "--atlas-config", path, "--env", "local")

	c.Assert(err, qt.IsNil)
	c.Assert(stdout, qt.Contains, `attribute "project"`)
	c.Assert(stdout, qt.Contains, "atlas.hcl:4")
	c.Assert(stdout, qt.Contains, "Read and ignored (1)")
}

// A file with nothing ignored says so, rather than printing an empty heading.
//
// The control for the test above: a verb that always printed the section would
// pass it while saying nothing about whether the list is real.
func TestProjectInspect_SaysWhenNothingWasIgnored(t *testing.T) {
	c := qt.New(t)
	path := projectFile(c, `
env "local" {
  url = "postgres://localhost:5432/app?sslmode=disable"
}
`)

	stdout, _, err := runInspect(c, "inspect", "--atlas-config", path, "--env", "local")

	c.Assert(err, qt.IsNil)
	c.Assert(stdout, qt.Contains, "Read and ignored: nothing.")
	c.Assert(stdout, qt.Not(qt.Contains), "Read and ignored (")
}

// The JSON form carries the same answer, for a caller that is not a reader.
func TestProjectInspect_JSONCarriesTheSameAnswer(t *testing.T) {
	c := qt.New(t)
	path := projectFile(c, `
env "local" {
  url        = "postgres://localhost:5432/app?sslmode=disable"
  project = "nothing"
}
`)

	stdout, _, err := runInspect(c, "inspect", "--atlas-config", path, "--env", "local", "--format", "json")

	c.Assert(err, qt.IsNil)
	var report project.Report
	c.Assert(json.Unmarshal([]byte(stdout), &report), qt.IsNil)
	c.Assert(report.Env, qt.Equals, "local")
	c.Assert(report.UnselectedEnvs, qt.IsNil)
	c.Assert(report.Ignored, qt.HasLen, 1)
	c.Assert(report.Ignored[0].Name, qt.Equals, "project")
	c.Assert(report.Ignored[0].Line, qt.Equals, 4)

	carried := make(map[string]string, len(report.Carried))
	for _, setting := range report.Carried {
		carried[setting.Name] = setting.Value
	}
	c.Assert(carried["database url"], qt.Contains, "postgres://")
	c.Assert(carried["dev url"], qt.Equals, "")
}

// The ignored list is reported in ascending position.
//
// A reader follows a file top to bottom, and a list that jumped around would
// make them hunt. The parser happens to yield file order today, so the sort is
// a no-op on this input -- which is exactly why the property is asserted here
// rather than assumed: a reversal of the list passes every other test in this
// file, and would pass review as a refactor.
func TestProjectInspect_TheIgnoredListIsInAscendingPosition(t *testing.T) {
	c := qt.New(t)
	path := projectFile(c, `
env "local" {
  url   = "postgres://localhost:5432/app?sslmode=disable"
  migration {
    zulu  = "nothing"
    alpha = "nothing"
    mike  = "nothing"
    bravo = "nothing"
  }
}
`)

	stdout, _, err := runInspect(c, "inspect", "--atlas-config", path, "--env", "local", "--format", "json")
	c.Assert(err, qt.IsNil)

	var report project.Report
	c.Assert(json.Unmarshal([]byte(stdout), &report), qt.IsNil)
	c.Assert(len(report.Ignored) > 1, qt.IsTrue,
		qt.Commentf("one entry cannot be out of order, so this would pass vacuously"))

	lines := make([]int, 0, len(report.Ignored))
	for _, ignored := range report.Ignored {
		lines = append(lines, ignored.Line)
	}
	c.Assert(slices.IsSorted(lines), qt.IsTrue, qt.Commentf("lines were %v", lines))
	// The names in that order, so the assertion is about which entry is where
	// rather than only about the numbers being non-decreasing.
	names := make([]string, 0, len(report.Ignored))
	for _, ignored := range report.Ignored {
		names = append(names, ignored.Name)
	}
	c.Assert(names, qt.DeepEquals, []string{"zulu", "alpha", "mike", "bravo"})
}

// Two runs over one file produce the same report.
//
// The ignored list is sorted by position rather than left in read order, so a
// diff between two runs means the file changed rather than that a map was
// walked twice.
func TestProjectInspect_IsStableAcrossRuns(t *testing.T) {
	c := qt.New(t)
	path := projectFile(c, `
env "local" {
  url    = "postgres://localhost:5432/app?sslmode=disable"
  zulu   = "nothing"
  alpha  = "nothing"
  mike   = "nothing"
  bravo  = "nothing"
}
`)

	first, _, err := runInspect(c, "inspect", "--atlas-config", path, "--env", "local", "--format", "json")
	c.Assert(err, qt.IsNil)
	for range 8 {
		next, _, err := runInspect(c, "inspect", "--atlas-config", path, "--env", "local", "--format", "json")
		c.Assert(err, qt.IsNil)
		c.Assert(next, qt.Equals, first)
	}
}

// An unsupported format is refused rather than silently defaulting.
func TestProjectInspect_RefusesAnUnknownFormat(t *testing.T) {
	c := qt.New(t)
	path := projectFile(c, `
env "local" {
  url = "postgres://localhost:5432/app?sslmode=disable"
}
`)

	_, _, err := runInspect(c, "inspect", "--atlas-config", path, "--env", "local", "--format", "yaml")

	c.Assert(err, qt.ErrorMatches, `.*invalid --format value "yaml".*`)
}

// TestProjectInspect_ReportsTheMigrationDirectory expects the reference the
// file wrote. A registry reference is resolved into an internal address while
// the file is read, and that address would tell the reader nothing.
func TestProjectInspect_ReportsTheMigrationDirectory(t *testing.T) {
	tests := []struct {
		name string
		file string
		body string
		flag string
		want project.Setting
		text string
	}{
		{
			name: "atlas.hcl", file: "atlas.hcl", flag: "--atlas-config",
			body: "env \"local\" {\n  migration {\n    dir = \"file://migrations\"\n  }\n}\n",
			want: project.Setting{Name: "migration dir", Value: "file://migrations", Carried: true},
			text: "  migration dir    file://migrations\n",
		},
		{
			name: "a registry reference", file: "atlas.hcl", flag: "--atlas-config",
			body: "env \"local\" {\n  migration {\n    dir = \"atlas://acme-migrations\"\n  }\n}\n",
			want: project.Setting{Name: "migration dir", Value: "atlas://acme-migrations", Carried: true},
			text: "  migration dir    atlas://acme-migrations\n",
		},
		{
			name: "no migration block", file: "atlas.hcl", flag: "--atlas-config",
			body: "env \"local\" {\n  url = \"sqlite://app.db\"\n}\n",
			want: project.Setting{Name: "migration dir"},
			text: "  migration dir    (not set)\n",
		},
		{
			name: "ptah.yaml", file: "ptah.yaml", flag: "--config",
			body: "env:\n  local:\n    migration:\n      dir: ./migrations\n",
			want: project.Setting{Name: "migration dir", Value: "./migrations", Carried: true},
			text: "  migration dir    ./migrations\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			t.Chdir(t.TempDir())
			c.Assert(os.WriteFile(test.file, []byte(test.body), 0o600), qt.IsNil)

			text, _, err := runInspect(c, "inspect", test.flag, test.file, "--env", "local")
			c.Assert(err, qt.IsNil)
			c.Assert(text, qt.Contains, test.text)

			document, _, err := runInspect(c, "inspect", test.flag, test.file, "--env", "local", "--format", "json")
			c.Assert(err, qt.IsNil)
			var report project.Report
			c.Assert(json.Unmarshal([]byte(document), &report), qt.IsNil)
			c.Assert(report.Carried, qt.Contains, test.want)
		})
	}
}

// TestProjectInspect_ReportsTheMigrationDirectoryThatWins gives both project
// files a directory. atlas.hcl wins until --config names ptah.yaml, and the
// report names the directory Ptah opens, as its own file spells it.
func TestProjectInspect_ReportsTheMigrationDirectoryThatWins(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{name: "both files found", want: "  migration dir    file://from-atlas\n"},
		{name: "ptah.yaml named", args: []string{"--config", "ptah.yaml"}, want: "  migration dir    ./from-ptah\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			t.Chdir(t.TempDir())
			c.Assert(os.WriteFile("atlas.hcl", []byte("env \"local\" {\n  migration {\n    dir = \"file://from-atlas\"\n  }\n}\n"), 0o600), qt.IsNil)
			c.Assert(os.WriteFile("ptah.yaml", []byte("migration:\n  dir: ./from-ptah\n"), 0o600), qt.IsNil)

			text, _, err := runInspect(c, append([]string{"inspect", "--env", "local"}, test.args...)...)

			c.Assert(err, qt.IsNil)
			c.Assert(text, qt.Contains, test.want)
		})
	}
}

// TestProjectInspect_RepeatsNoPasswordOfTheMigrationDirectory names a directory
// in a registry, with a credential in the address.
func TestProjectInspect_RepeatsNoPasswordOfTheMigrationDirectory(t *testing.T) {
	const password = "pw123"
	for _, format := range []string{"text", "json"} {
		t.Run(format, func(t *testing.T) {
			c := qt.New(t)
			t.Chdir(t.TempDir())
			c.Assert(os.WriteFile("ptah.yaml",
				[]byte("migration:\n  dir: oci://user:"+password+"@registry.internal/shop/migrations:1\n"), 0o600), qt.IsNil)

			stdout, _, err := runInspect(c, "inspect", "--config", "ptah.yaml", "--format", format)

			c.Assert(err, qt.IsNil)
			c.Assert(stdout, qt.Not(qt.Contains), password)
			c.Assert(stdout, qt.Contains, "oci://user:***@registry.internal/shop/migrations:1")
		})
	}
}
