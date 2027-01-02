package atlas_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/cli/atlas"
)

func runToolDocker(policy atlascompatpolicy.Policy, args ...string) (stdout, stderr string, err error) {
	cmd := atlas.NewCompatCommandWithPolicy("atlas", policy)
	var out, errOut bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	cmd.SetArgs(append([]string{"tool", "docker"}, args...))
	err = cmd.Execute()
	return out.String(), errOut.String(), err
}

// No row needs a container runtime: each one is refused from what it says.
func TestToolDocker_FailurePath(t *testing.T) {
	c := qt.New(t)
	path := filepath.Join(c.TempDir(), "atlas.hcl")
	c.Assert(os.WriteFile(path, []byte(`
docker "postgres" "dev" {
  image = "postgres:17"
}
env "block" {
  dev = docker.postgres.dev.url
}
env "server" {
  dev = "postgres://localhost:5432/app"
}
env "none" {
  url = "postgres://localhost:5432/app"
}
`), 0o600), qt.IsNil)
	project := "file://" + filepath.ToSlash(path)
	tests := []struct {
		name string
		args []string
		want string
	}{
		{name: "nothing", want: `required flag\(s\) "url" not set`},
		{name: "no container name", args: []string{"--url", "docker://postgres/17/app"}, want: "--name is required.*"},
		{name: "a server", args: []string{"--url", "postgres://localhost/app", "--name", "my-db"}, want: ".*docker.*"},
		{name: "the block of an env without a name", args: []string{"-c", project, "--env", "block"}, want: "--name is required.*"},
		{name: "an env on a server", args: []string{"-c", project, "--env", "server", "--name", "my-db"}, want: ".*docker.*"},
		{name: "an env without a dev database", args: []string{"-c", project, "--env", "none", "--name", "my-db"}, want: `required flag\(s\) "url" not set`},
		{name: "kill without a name", args: []string{"kill"}, want: "--name is required.*"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			stdout, _, err := runToolDocker(atlascompatpolicy.Full(), test.args...)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(stdout, qt.Equals, "")
		})
	}
}

func TestToolDocker_StrictModeDoesNotKnowIt(t *testing.T) {
	c := qt.New(t)
	_, _, err := runToolDocker(atlascompatpolicy.StrictCE(), "--url", "docker://postgres/17/app", "--name", "my-db")
	c.Assert(err, qt.ErrorMatches, `(?s)unknown command "tool" for "atlas".*`)
}
