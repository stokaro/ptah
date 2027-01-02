package atlas_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/blobtest"
	"ptah.run/internal/cli/atlas"
	"ptah.run/internal/ociregistrytest"
)

const (
	reportScript = "script \"query\" \"answer\" {\n  query \"a\" {\n    sql = \"SELECT 42 AS answer\"\n  }\n}\n"
	purgeScript  = "script \"exec\" \"purge\" {\n  exec \"p\" {\n    sql = \"DELETE FROM old\"\n  }\n}\n"
)

// scriptRegistry serves an empty registry that holds acme/monitors over plain
// HTTP, and changes to a directory with two script files and a project whose
// env p names them.
func scriptRegistry(c *qt.C) *ociregistrytest.Registry {
	c.Helper()
	registry := ociregistrytest.Start(c, "acme/monitors")
	c.Setenv("DOCKER_CONFIG", c.TempDir())
	c.Setenv("PTAH_OCI_CONFIG", filepath.Join(c.TempDir(), "registries.json"))
	c.Setenv("PTAH_OCI_CREDENTIAL_STORE", "file")
	c.Setenv("PTAH_ATLAS_REGISTRY", "")
	c.Setenv("PTAH_ATLAS_REGISTRY_PLAIN_HTTP", "1")
	c.Chdir(c.TempDir())
	c.Assert(os.Mkdir("scripts", 0o700), qt.IsNil)
	for name, text := range map[string]string{"report.script.hcl": reportScript, "purge.script.hcl": purgeScript, "notes.md": "not a script"} {
		c.Assert(os.WriteFile(filepath.Join("scripts", name), []byte(text), 0o600), qt.IsNil)
	}
	c.Assert(os.WriteFile("atlas.hcl", []byte(`env "p" {
  url = "sqlite://m.db"
  script {
    src = "file://scripts"
    repo {
      name = "monitors"
      url  = "oci://`+registry.Host()+`/acme"
    }
  }
}
`), 0o600), qt.IsNil)
	return registry
}

// What one job publishes, another runs by name with no copy of the file.
func TestCompatScriptPush_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		push []string
		tag  string
		// args name the published scripts, and follow the verb.
		args func(host string) []string
	}{
		{
			name: "the env names everything", push: []string{"--env", "p"}, tag: "latest",
			args: func(string) []string { return []string{"--env", "p", "--file", "atlas://monitors"} },
		},
		{
			name: "a tag in the argument", push: []string{"--env", "p", "monitors:v2"}, tag: "v2",
			args: func(string) []string { return []string{"--env", "p", "--file", "atlas://monitors?tag=v2"} },
		},
		{
			name: "files on the command line", push: []string{"--env", "p", "--file", "file://scripts/report.script.hcl"}, tag: "latest",
			args: func(string) []string { return []string{"--env", "p", "--file", "atlas://monitors"} },
		},
		{
			name: "the location itself", push: []string{"--env", "p"}, tag: "latest",
			args: func(host string) []string {
				return []string{"--url", "sqlite://m.db", "--file", "oci://" + host + "/acme/monitors"}
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			registry := scriptRegistry(c)

			pushed := runTree(atlas.NewCompatCommand("atlas"), append([]string{"script", "push"}, test.push...)...)
			c.Assert(pushed.code, qt.Equals, 0, qt.Commentf("%s", pushed.stderr))
			digest, stored := registry.Written(test.tag)
			c.Assert(stored, qt.IsTrue)
			c.Assert(os.RemoveAll("scripts"), qt.IsNil)
			ran := runTree(atlas.NewCompatCommand("atlas"),
				append([]string{"script", "query", "--run", "^answer$", "--quiet"}, test.args(registry.Host())...)...)

			c.Assert(pushed.stdout, qt.Equals, "Pushed oci://"+registry.Host()+"/acme/monitors@"+digest.String()+"\n")
			c.Assert(ran.code, qt.Equals, 0, qt.Commentf("%s", ran.stderr))
			c.Assert(ran.stdout, qt.Equals, "answer\n42\n")
		})
	}
}

// A push writes the backups of the repo block too, and a job that cannot reach
// the repository reads the scripts from one.
func TestCompatScriptPush_WritesTheBackups(t *testing.T) {
	c := qt.New(t)
	registry := scriptRegistry(c)
	mirror := ociregistrytest.Start(c, "mirror/monitors")
	project := func(url string) string {
		return `env "p" {
  url = "sqlite://m.db"
  script {
    src = "file://scripts"
    repo {
      name   = "monitors"
      url    = "oci://` + url + `/acme"
      backup = ["oci://` + mirror.Host() + `/mirror"]
    }
  }
}
`
	}
	c.Assert(os.WriteFile("atlas.hcl", []byte(project(registry.Host())), 0o600), qt.IsNil)

	pushed := runTree(atlas.NewCompatCommand("atlas"), "script", "push", "--env", "p")
	c.Assert(os.WriteFile("atlas.hcl", []byte(project("127.0.0.1:1")), 0o600), qt.IsNil)
	ran := runTree(atlas.NewCompatCommand("atlas"), "script", "query", "--env", "p", "--file", "atlas://monitors", "--run", "^answer$", "--quiet")

	c.Assert(pushed.code, qt.Equals, 0, qt.Commentf("%s", pushed.stderr))
	digest, _ := registry.Written("latest")
	mirrored, stored := mirror.Written("latest")
	c.Assert(stored, qt.IsTrue)
	c.Assert(mirrored, qt.Equals, digest)
	c.Assert(ran.code, qt.Equals, 0, qt.Commentf("%s", ran.stderr))
	c.Assert(ran.stdout, qt.Equals, "answer\n42\n")
}

// script.src may name the published scripts, so that a job needs --env alone.
func TestCompatScriptSourceInTheRegistry_HappyPath(t *testing.T) {
	c := qt.New(t)
	registry := scriptRegistry(c)
	pushed := runTree(atlas.NewCompatCommand("atlas"), "script", "push", "--env", "p")
	c.Assert(pushed.code, qt.Equals, 0, qt.Commentf("%s", pushed.stderr))
	c.Assert(os.WriteFile("job.hcl", []byte(`env "job" {
  url = "sqlite://m.db"
  script {
    src = "atlas://monitors"
    repo { url = "oci://`+registry.Host()+`/acme" }
  }
}
`), 0o600), qt.IsNil)

	ran := runTree(atlas.NewCompatCommand("atlas"), "script", "query", "-c", "file://job.hcl", "--env", "job", "--quiet")

	c.Assert(ran.code, qt.Equals, 0, qt.Commentf("%s", ran.stderr))
	c.Assert(ran.stdout, qt.Equals, "answer\n42\n")
}

// The receipt has the fields the Atlas Go client reads.
func TestCompatScriptPush_JSONReceipt(t *testing.T) {
	c := qt.New(t)
	registry := scriptRegistry(c)

	pushed := runTree(atlas.NewCompatCommand("atlas"), "script", "push", "--format", "{{ json . }}", "--env", "p")

	c.Assert(pushed.code, qt.Equals, 0, qt.Commentf("%s", pushed.stderr))
	var receipt struct {
		Name   string
		Files  int
		Tag    string
		Digest string
	}
	c.Assert(json.Unmarshal([]byte(pushed.stdout), &receipt), qt.IsNil)
	digest, _ := registry.Written("latest")
	c.Assert(receipt.Name, qt.Equals, "monitors")
	c.Assert(receipt.Files, qt.Equals, 2)
	c.Assert(receipt.Tag, qt.Equals, "latest")
	c.Assert(receipt.Digest, qt.Equals, digest.String())
}

func TestCompatScriptPush_FailurePath(t *testing.T) {
	tests := []struct {
		name  string
		files map[string]string
		args  []string
		want  string
	}{
		{
			name: "no repository", args: []string{"--file", "file://scripts"},
			want: "name the repository as an argument, or with the name of the env's script.repo block",
		},
		{name: "no files", args: []string{"monitors"}, want: "atlas:// references require an OCI backing registry"},
		{
			name: "files that are published already", args: []string{"--env", "p", "--file", "atlas://monitors"},
			want: "script push reads files on disk, and atlas://monitors is already published",
		},
		{
			name: "one base name twice", files: map[string]string{"more/report.script.hcl": reportScript},
			args: []string{"--env", "p", "--file", "scripts", "--file", "more"}, want: "have one base name",
		},
		{
			name: "a file that is not HCL", files: map[string]string{"scripts/bad.script.hcl": "script {"},
			args: []string{"--env", "p"}, want: "bad.script.hcl",
		},
		{
			name: "files without a script", files: map[string]string{"vars.hcl": "variable \"x\" {\n  type = string\n}\n"},
			args: []string{"--env", "p", "--file", "vars.hcl"}, want: "the files declare no script",
		},
		{name: "two repositories", args: []string{"--env", "p", "a", "b"}, want: "accepts at most 1 arg(s), received 2"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			registry := scriptRegistry(c)
			for name, text := range test.files {
				c.Assert(os.MkdirAll(filepath.Dir(name), 0o700), qt.IsNil)
				c.Assert(os.WriteFile(name, []byte(text), 0o600), qt.IsNil)
			}

			got := runTree(atlas.NewCompatCommand("atlas"), append([]string{"script", "push"}, test.args...)...)

			c.Assert(got.code, qt.Equals, 1)
			c.Assert(got.stderr, qt.Contains, test.want)
			_, stored := registry.Written("latest")
			c.Assert(stored, qt.IsFalse)
		})
	}
}

// An artifact of another kind is refused by what it is, before the database is
// opened. Read as scripts, a migration directory would hold no script of the
// kind and the error would be about the scripts.
func TestCompatScriptFile_AnotherKindOfArtifact_FailurePath(t *testing.T) {
	c := qt.New(t)
	registry := scriptRegistry(c)
	c.Assert(os.Mkdir("migrations", 0o700), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join("migrations", blobMigration), []byte("CREATE TABLE users (id INTEGER);\n"), 0o600), qt.IsNil)
	hashed := runTree(atlas.NewCompatCommand("atlas"), "migrate", "hash", "--dir", "file://migrations")
	c.Assert(hashed.code, qt.Equals, 0, qt.Commentf("%s", hashed.stderr))
	c.Setenv("PTAH_ATLAS_REGISTRY", registry.Host()+"/acme")
	pushed := runTree(atlas.NewCompatCommand("atlas"), "migrate", "push", "--dir", "file://migrations", "monitors")
	c.Assert(pushed.code, qt.Equals, 0, qt.Commentf("%s", pushed.stderr))

	got := runTree(atlas.NewCompatCommand("atlas"), "script", "query", "--url", "sqlite://m.db", "--file", "atlas://monitors", "--run", "x")

	c.Assert(got.code, qt.Equals, 1)
	c.Assert(got.stderr, qt.Contains, "holds a migration directory, not data scripts")
	_, err := os.Stat("m.db")
	c.Assert(err, qt.ErrorIs, os.ErrNotExist)
}

// A bucket keeps the artifact as a registry does.
func TestCompatScriptFile_MissingInABucket_FailurePath(t *testing.T) {
	c := qt.New(t)
	server := blobtest.Start(c, blobtest.S3, map[string]string{"other": "x"})

	got := runTree(atlas.NewCompatCommand("atlas"), "script", "query", "--url", "sqlite://m.db", "--file", server.Reference("monitors:v1"))

	c.Assert(got.code, qt.Equals, 1)
	c.Assert(got.stderr, qt.Contains, "monitors:v1")
	c.Assert(got.stderr, qt.Contains, "not found")
}

func TestCompatScriptPush_StrictHasNoGroup(t *testing.T) {
	c := qt.New(t)
	got := runTree(atlas.NewCompatCommandWithPolicy("atlas", atlascompatpolicy.StrictCE()), "script", "push")
	c.Assert(got, qt.Equals, compatRun{stderr: "Error: unknown command \"script\" for \"atlas\"\nRun 'atlas --help' for usage.\n", code: 1})
}
